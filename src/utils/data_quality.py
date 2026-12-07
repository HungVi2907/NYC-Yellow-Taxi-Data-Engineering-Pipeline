"""
Data Quality & Validation Module for NYC Taxi Medallion Pipeline.

Provides:
- DataQualityValidationError: Custom exception raised when data quality thresholds are violated.
- evaluate_quality_rules(): Splits a DataFrame into valid and quarantine branches based on domain rules.
- assert_quality_metrics(): Checks retention rate and row count thresholds; raises on violation.
- write_quarantine(): Persists quarantine records to Delta Lake with violation reasons.
"""

import os
import logging
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import TimestampType

logger = logging.getLogger("DataQuality")


# ---------------------------------------------------------------------------
# Custom Exception
# ---------------------------------------------------------------------------
class DataQualityValidationError(Exception):
    """Raised when data quality metrics violate configured thresholds."""
    pass


# ---------------------------------------------------------------------------
# Quality Rule Definitions
# ---------------------------------------------------------------------------

# Columns that must not contain NULL values
REQUIRED_NON_NULL_COLUMNS = [
    "vendorid",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "pulocationid",
    "dolocationid",
]

# Domain value constraints: column -> set of allowed values
DOMAIN_VALUE_RULES = {
    "ratecodeid": [1, 2, 3, 4, 5, 6, 99], # Added 99 as occasionally present in raw data
    "payment_type": [0, 1, 2, 3, 4, 5, 6], # Added 0 for new parquet data standard
}

# Numeric columns that must be strictly positive
POSITIVE_VALUE_COLUMNS = [
    "trip_distance",
    "total_amount",
]

# Datetime sanity range (guards against corrupted records with year 2001 or 2088)
DATETIME_RANGE_MIN = "2023-01-01"
DATETIME_RANGE_END_EXCLUSIVE = "2027-01-01"


# ---------------------------------------------------------------------------
# Core Functions
# ---------------------------------------------------------------------------

def _build_quality_condition():
    """
    Builds a composite PySpark Column expression representing ALL quality rules.
    A record is considered **valid** only if this expression evaluates to True.
    """
    condition = F.lit(True)

    # Rule 1: Required non-null columns
    for col_name in REQUIRED_NON_NULL_COLUMNS:
        condition = condition & F.col(col_name).isNotNull()

    # Rule 2: Domain value constraints
    for col_name, allowed_values in DOMAIN_VALUE_RULES.items():
        condition = condition & (
            F.col(col_name).isin(allowed_values) | F.col(col_name).isNull()
        )

    # Rule 3: Positive value constraints
    for col_name in POSITIVE_VALUE_COLUMNS:
        condition = condition & (F.col(col_name) > 0.0)

    # Rule 4: Temporal logic — dropoff must be after pickup
    condition = condition & (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))

    # Rule 5: Datetime sanity range for pickup
    condition = condition & (
        (F.col("tpep_pickup_datetime") >= F.lit(DATETIME_RANGE_MIN).cast(TimestampType())) &
        (F.col("tpep_pickup_datetime") < F.lit(DATETIME_RANGE_END_EXCLUSIVE).cast(TimestampType()))
    )

    return condition


def _build_quarantine_reason():
    """
    Builds a PySpark Column that produces a comma-separated string describing
    every quality rule that a record violates.  Used to populate the
    ``quarantine_reason`` column so Data Engineers can trace root causes.
    """
    reasons = []

    # Null violations
    for col_name in REQUIRED_NON_NULL_COLUMNS:
        reasons.append(
            F.when(F.col(col_name).isNull(), F.lit(f"{col_name}_is_null"))
        )

    # Domain violations
    for col_name, allowed_values in DOMAIN_VALUE_RULES.items():
        reasons.append(
            F.when(
                F.col(col_name).isNotNull() & ~F.col(col_name).isin(allowed_values),
                F.lit(f"{col_name}_invalid_value"),
            )
        )

    # Positive value violations
    for col_name in POSITIVE_VALUE_COLUMNS:
        reasons.append(
            F.when(
                F.col(col_name).isNull() | (F.col(col_name) <= 0.0),
                F.lit(f"{col_name}_not_positive"),
            )
        )

    # Temporal logic violation
    reasons.append(
        F.when(
            F.col("tpep_pickup_datetime").isNull()
            | F.col("tpep_dropoff_datetime").isNull()
            | (F.col("tpep_dropoff_datetime") <= F.col("tpep_pickup_datetime")),
            F.lit("dropoff_not_after_pickup"),
        )
    )

    # Datetime range violation
    reasons.append(
        F.when(
            F.col("tpep_pickup_datetime").isNull()
            | (F.col("tpep_pickup_datetime") < F.lit(DATETIME_RANGE_MIN).cast(TimestampType()))
            | (F.col("tpep_pickup_datetime") >= F.lit(DATETIME_RANGE_END_EXCLUSIVE).cast(TimestampType())),
            F.lit("pickup_datetime_out_of_range"),
        )
    )

    # Combine all non-null reason fragments with commas
    return F.concat_ws(", ", *reasons).alias("quarantine_reason")


def evaluate_quality_rules(df_casted: DataFrame):
    """
    Splits *df_casted* into two DataFrames:

    1. **df_valid** — records that pass ALL quality rules.
    2. **df_quarantine** — records that violate at least one rule, annotated with
       a ``quarantine_reason`` column listing every violated rule.

    Parameters
    ----------
    df_casted : DataFrame
        The DataFrame **after** column renaming and type casting (step 2 of
        bronze_to_silver), but **before** the old ``.filter()`` step.

    Returns
    -------
    tuple[DataFrame, DataFrame]
        ``(df_valid, df_quarantine)``
    """
    # SQL NULL fails validation and must go to quarantine, not disappear.
    valid_condition = F.coalesce(_build_quality_condition(), F.lit(False))

    df_valid = df_casted.filter(valid_condition)
    df_quarantine = df_casted.filter(~valid_condition).withColumn(
        "quarantine_reason", _build_quarantine_reason()
    )

    return df_valid, df_quarantine


def assert_quality_metrics(
    total_raw_count: int,
    valid_count: int,
    quarantine_count: int,
    min_retention_rate: float = 0.90,
    source_file: str = "unknown",
):
    """
    Validates aggregate quality metrics and raises ``DataQualityValidationError``
    if the data does not meet minimum standards.

    Checks performed (in order):
    1. ``valid_count > 0`` — Silver must never be empty.
    2. ``valid_count / total_raw_count >= min_retention_rate`` — the proportion
       of clean records must exceed the configured threshold.

    Parameters
    ----------
    total_raw_count : int
        Number of rows in the raw Bronze DataFrame (before filtering).
    valid_count : int
        Number of rows that passed all quality rules.
    quarantine_count : int
        Number of rows sent to the quarantine branch.
    min_retention_rate : float
        Minimum acceptable ratio of ``valid_count / total_raw_count`` (default 0.90).
    source_file : str
        Name of the source file being processed (for logging clarity).

    Raises
    ------
    DataQualityValidationError
        If any quality metric is violated.
    """
    # Avoid division by zero
    if total_raw_count == 0:
        raise DataQualityValidationError(
            f"[DATA QUALITY FAILED] Source '{source_file}': "
            f"Raw input contains 0 records. Possible empty/corrupt source file."
        )

    retention_rate = valid_count / total_raw_count
    drop_rate = 1.0 - retention_rate

    # Log the quality report regardless of pass/fail
    logger.info("=" * 70)
    logger.info(f"  DATA QUALITY REPORT — {source_file}")
    logger.info(f"  Total Raw Records   : {total_raw_count:>12,}")
    logger.info(f"  Valid Records       : {valid_count:>12,}")
    logger.info(f"  Quarantine Records  : {quarantine_count:>12,}")
    logger.info(f"  Retention Rate      : {retention_rate:>11.2%}")
    logger.info(f"  Drop Rate           : {drop_rate:>11.2%}")
    logger.info(f"  Threshold (min)     : {min_retention_rate:>11.2%}")
    logger.info("=" * 70)

    # Check 1: Empty output
    if valid_count == 0:
        raise DataQualityValidationError(
            f"[DATA QUALITY FAILED] Source '{source_file}': "
            f"0 valid records after quality rules. "
            f"All {total_raw_count:,} raw records were quarantined. "
            f"PIPELINE HALTED to prevent writing empty data to Silver."
        )

    # Check 2: Retention rate below threshold
    if retention_rate < min_retention_rate:
        raise DataQualityValidationError(
            f"[DATA QUALITY FAILED] Source '{source_file}': "
            f"Retention rate {retention_rate:.2%} is below minimum threshold "
            f"{min_retention_rate:.2%}. "
            f"({quarantine_count:,} / {total_raw_count:,} records quarantined). "
            f"PIPELINE HALTED — please inspect quarantine data."
        )

    logger.info(f"[DATA QUALITY PASSED] Source '{source_file}' meets all thresholds.")


def write_quarantine(df_quarantine: DataFrame, quarantine_path: str, source_file: str = "unknown") -> int:
    """
    Persists quarantine records to a Delta table at ``quarantine_path``,
    partitioned by ``year_month`` derived from pickup datetime.

    Each record is additionally stamped with:
    - ``quarantine_source_file``: the original Bronze file name.
    - ``quarantine_timestamp``: UTC timestamp of when the record was quarantined.

    Returns the number of rows written for this batch.

    Parameters
    ----------
    df_quarantine : DataFrame
        The quarantine branch from ``evaluate_quality_rules()``.
    quarantine_path : str
        Absolute path to the quarantine Delta table directory.
    source_file : str
        Name of the source file (for traceability).
    """
    count = df_quarantine.count()
    if count == 0:
        logger.info(f"No quarantine records to write for '{source_file}'. Skipping.")
        return 0

    logger.info(f"Writing {count:,} quarantine records to: {quarantine_path}")

    df_out = df_quarantine \
        .withColumn("quarantine_source_file", F.lit(source_file)) \
        .withColumn("quarantine_timestamp", F.current_timestamp())

    # Derive year_month for partitioning if pickup datetime is available
    if "tpep_pickup_datetime" in df_out.columns:
        df_out = df_out.withColumn(
            "quarantine_year_month",
            F.coalesce(
                F.date_format("tpep_pickup_datetime", "yyyy-MM"),
                F.lit("unknown"),
            ),
        )
        partition_col = "quarantine_year_month"
    else:
        partition_col = None

    # Existing tables may predate optional fields added by newer source years.
    writer = df_out.write.format("delta").mode("append").option("mergeSchema", "true")
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.save(quarantine_path)

    logger.info(f"Quarantine write complete for '{source_file}'.")
    return count
