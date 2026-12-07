import os
import sys
import argparse
import logging
import re
import tempfile
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType, TimestampType

# Add src to python path if run directly
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.ingestion.download_nyc_taxi import resolve_download_years
from src.utils.spark_helpers import get_spark_session, get_lakehouse_path, load_config
from src.utils.data_quality import (
    evaluate_quality_rules,
    assert_quality_metrics,
    write_quarantine,
    DataQualityValidationError,
)

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("BronzeToSilver")

# ---------------------------------------------------------------------------
# Data Quality Configuration
# ---------------------------------------------------------------------------
# Minimum proportion of records that must pass quality rules.
# If fewer than this fraction survive filtering, the pipeline halts.
MIN_RETENTION_RATE = 0.90

# Optional source fields introduced in newer NYC TLC files. Older files use NULL.
OPTIONAL_SOURCE_COLUMNS = {
    "cbd_congestion_fee": "double",
    "request_source": "string",
}
SOURCE_FILENAME = re.compile(r"yellow_tripdata_(\d{4})-(0[1-9]|1[0-2])\.parquet")


def is_valid_parquet(file_path):
    """Kiểm tra xem tệp có đúng định dạng Parquet hợp lệ hay không."""
    if not os.path.exists(file_path) or os.path.getsize(file_path) < 12:
        return False
    try:
        with open(file_path, "rb") as f:
            header = f.read(4)
            f.seek(-4, os.SEEK_END)
            footer = f.read(4)
        return header == b"PAR1" and footer == b"PAR1"
    except Exception:
        return False

def _source_name(input_path):
    return os.path.basename(os.path.normpath(input_path))


def _discover_raw_files(raw_dir, years):
    paths = []
    for name in sorted(os.listdir(raw_dir)):
        match = SOURCE_FILENAME.fullmatch(name)
        if match and int(match[1]) in years:
            paths.append(os.path.join(raw_dir, name))
    return paths


def _report_pickup_months(df_casted, source_file):
    """Audit pickup months against the filename without rejecting spillover."""
    match = SOURCE_FILENAME.fullmatch(source_file)
    if match is None:
        logger.warning("Source month unavailable for %s; skipping filename month comparison.", source_file)
        return df_casted.count()

    year, month = map(int, match.groups())
    source_month = year * 12 + month
    rows = df_casted.groupBy(F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("month")).count().collect()
    same = adjacent = other = missing = 0
    for row in rows:
        if row.month is None:
            missing += row["count"]
            continue
        pickup_year, pickup_month = map(int, row.month.rsplit("-", 1))
        distance = abs(pickup_year * 12 + pickup_month - source_month)
        if distance == 0:
            same += row["count"]
        elif distance == 1:
            adjacent += row["count"]
        else:
            other += row["count"]
    logger.info(
        "Pickup months for %s (source=%04d-%02d): same=%d adjacent=%d other=%d missing_pickup=%d",
        source_file, year, month, same, adjacent, other, missing,
    )
    return same + adjacent + other + missing


def _prepare_file(spark, input_path, quarantine_path, pickup_years=None):
    """Normalize a source file, write its rejects, and return its valid rows."""
    source_file = _source_name(input_path)
    logger.info(f"Reading raw data from: {input_path}")
    
    # Read raw parquet data
    df_raw = spark.read.parquet(input_path)
    
    # 1. Clean column names (strip, lowercase, replace spaces/dots with underscores)
    # NOTE: .lower() is critical — raw NYC Parquet files use mixed case (e.g. VendorID, PULocationID)
    cleaned_cols = [col.strip().lower().replace(".", "_").replace(" ", "_") for col in df_raw.columns]
    df_cleaned = df_raw.toDF(*cleaned_cols)
    
    # 2. Cast data types to ensure schema consistency
    df_casted = df_cleaned \
        .withColumn("vendorid", F.col("vendorid").cast(IntegerType())) \
        .withColumn("tpep_pickup_datetime", F.col("tpep_pickup_datetime").cast(TimestampType())) \
        .withColumn("tpep_dropoff_datetime", F.col("tpep_dropoff_datetime").cast(TimestampType())) \
        .withColumn("passenger_count", F.col("passenger_count").cast(IntegerType())) \
        .withColumn("trip_distance", F.col("trip_distance").cast(DoubleType())) \
        .withColumn("ratecodeid", F.col("ratecodeid").cast(IntegerType())) \
        .withColumn("pulocationid", F.col("pulocationid").cast(IntegerType())) \
        .withColumn("dolocationid", F.col("dolocationid").cast(IntegerType())) \
        .withColumn("payment_type", F.col("payment_type").cast(IntegerType())) \
        .withColumn("fare_amount", F.col("fare_amount").cast(DoubleType())) \
        .withColumn("extra", F.col("extra").cast(DoubleType())) \
        .withColumn("mta_tax", F.col("mta_tax").cast(DoubleType())) \
        .withColumn("tip_amount", F.col("tip_amount").cast(DoubleType())) \
        .withColumn("tolls_amount", F.col("tolls_amount").cast(DoubleType())) \
        .withColumn("improvement_surcharge", F.col("improvement_surcharge").cast(DoubleType())) \
        .withColumn("total_amount", F.col("total_amount").cast(DoubleType())) \
        .withColumn("congestion_surcharge", F.col("congestion_surcharge").cast(DoubleType())) \
        .withColumn("airport_fee", F.col("airport_fee").cast(DoubleType()))

    # Normalize optional fields before branching so Silver and quarantine agree.
    # Required columns above remain mandatory and retain their quality checks.
    for column_name, data_type in OPTIONAL_SOURCE_COLUMNS.items():
        value = F.col(column_name) if column_name in df_casted.columns else F.lit(None)
        df_casted = df_casted.withColumn(column_name, value.cast(data_type))

    total_raw_count = _report_pickup_months(df_casted, source_file)
    df_valid, df_quarantine = evaluate_quality_rules(df_casted)
    if pickup_years is None:
        valid_count = silver_count = df_valid.count()
        silver_rows = df_valid
    else:
        in_scope = F.year("tpep_pickup_datetime").isin(pickup_years)
        valid_count, silver_count = df_valid.agg(
            F.count("*"), F.count(F.when(in_scope, 1))
        ).first()
        silver_rows = df_valid.filter(in_scope)
        logger.info("%s: %s valid rows outside the configured pickup years.",
                    source_file, f"{valid_count - silver_count:,}")
    quarantine_count = write_quarantine(df_quarantine, quarantine_path, source_file=source_file)
    if valid_count + quarantine_count != total_raw_count:
        raise DataQualityValidationError(
            f"{source_file}: raw={total_raw_count}, valid={valid_count}, quarantine={quarantine_count}"
        )
    assert_quality_metrics(
        total_raw_count=total_raw_count,
        valid_count=valid_count,
        quarantine_count=quarantine_count,
        min_retention_rate=MIN_RETENTION_RATE,
        source_file=source_file,
    )
    
    df_transformed = silver_rows \
        .withColumn("trip_duration_seconds",
                    (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")).cast(IntegerType())) \
        .withColumn("hour_of_day", F.hour("tpep_pickup_datetime")) \
        .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime")) \
        .withColumn("year_month", F.date_format("tpep_pickup_datetime", "yyyy-MM")) \
        .withColumn("source_file", F.lit(source_file))
    return df_transformed, silver_count


def _silver_writer(rows):
    return (rows.write.format("delta").mode("overwrite")
            .option("partitionOverwriteMode", "static").option("mergeSchema", "true")
            .partitionBy("year_month"))


def clean_and_transform_bronze(spark, input_path, silver_path, quarantine_path, pickup_years=None):
    """Load or replace only one source file in a Silver table with provenance."""
    has_silver = os.path.isdir(os.path.join(silver_path, "_delta_log"))
    if has_silver and "source_file" not in spark.read.format("delta").load(silver_path).columns:
        raise DataQualityValidationError("Run a full Silver rebuild before updating an individual file.")

    rows, expected_count = _prepare_file(spark, input_path, quarantine_path, pickup_years)
    source_file = _source_name(input_path)
    writer = _silver_writer(rows)
    if has_silver:
        # Encode the filename as a SQL literal regardless of quotes or backslashes.
        source_hex = source_file.encode("utf-8").hex()
        writer = writer.option("replaceWhere", f"source_file = decode(X'{source_hex}', 'UTF-8')")
    else:
        # A concurrent first writer must not replace a table it did not read.
        writer = writer.mode("errorifexists")
    writer.save(silver_path)
    saved_rows = spark.read.format("delta").load(silver_path).where(F.col("source_file") == source_file)
    _check_count(saved_rows, expected_count, source_file)


def _check_count(rows, expected_count, label):
    actual_count = rows.count()
    if actual_count != expected_count:
        raise DataQualityValidationError(f"{label}: expected {expected_count:,} rows, found {actual_count:,}.")
    logger.info("%s: verified %s rows.", label, f"{actual_count:,}")


def rebuild_silver(spark, input_paths, silver_path, quarantine_path, pickup_years=None):
    """Validate all inputs and publish one complete Silver snapshot."""
    input_paths = list(input_paths)
    source_names = [_source_name(path) for path in input_paths]
    if not source_names or len(source_names) != len(set(source_names)):
        raise DataQualityValidationError("Silver rebuild requires at least one input and unique source filenames.")

    if os.path.isdir(os.path.join(silver_path, "_delta_log")):
        previous = spark.read.format("delta").load(silver_path)
        if "source_file" in previous.columns:
            missing = (previous.select("source_file")
                       .where(~F.col("source_file").isin(source_names)).distinct().collect())
            if missing:
                filenames = ", ".join(sorted(row.source_file for row in missing))
                raise DataQualityValidationError(f"Raw files missing from Silver rebuild: {filenames}")

    silver_parent = os.path.dirname(os.path.abspath(silver_path))
    os.makedirs(silver_parent, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="silver-stage-", dir=silver_parent) as stage:
        staged_path = os.path.join(stage, "valid")
        total_valid = 0
        for index, path in enumerate(input_paths, 1):
            logger.info("[%d/%d] Processing %s", index, len(source_names), _source_name(path))
            rows, count = _prepare_file(spark, path, quarantine_path, pickup_years)
            rows.write.mode("append").parquet(staged_path)
            total_valid += count

        staged_rows = spark.read.option("mergeSchema", "true").parquet(staged_path)
        _check_count(staged_rows, total_valid, "Staged Silver")
        _silver_writer(staged_rows).save(silver_path)
        _check_count(spark.read.format("delta").load(silver_path), total_valid, "Published Silver")

def main():
    parser = argparse.ArgumentParser(description="NYC Yellow Taxi Bronze to Silver Job")
    parser.add_argument("--input-file", type=str, help="Path to specific raw parquet file to process")
    args = parser.parse_args()
    years = resolve_download_years(load_config())
    
    spark = get_spark_session("NYC_Taxi_Bronze_to_Silver")
    
    silver_path = get_lakehouse_path("silver")
    
    # Resolve quarantine path (sibling of silver in the lakehouse)
    base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    quarantine_path = os.path.join(base_dir, "data", "lakehouse", "quarantine")
    os.makedirs(quarantine_path, exist_ok=True)
    
    try:
        if args.input_file:
            source = SOURCE_FILENAME.fullmatch(_source_name(args.input_file))
            if source and int(source[1]) not in years:
                raise DataQualityValidationError(f"Input file is outside the configured source years: {args.input_file}")
            if not os.path.isdir(args.input_file) and not is_valid_parquet(args.input_file):
                raise DataQualityValidationError(f"Invalid input Parquet file: {args.input_file}")
            clean_and_transform_bronze(spark, args.input_file, silver_path, quarantine_path, pickup_years=years)
        else:
            raw_dir = os.path.join(base_dir, "data", "raw")
            parquet_files = _discover_raw_files(raw_dir, years)
            if not parquet_files:
                raise DataQualityValidationError(f"No NYC Yellow Taxi Parquet files found for {years[0]}–{years[-1]}.")
            logger.info("Found %d raw files for configured years %d–%d.", len(parquet_files), years[0], years[-1])
            for path in parquet_files:
                if not is_valid_parquet(path):
                    raise DataQualityValidationError(f"Invalid input Parquet file: {path}")
            rebuild_silver(spark, parquet_files, silver_path, quarantine_path, pickup_years=years)
    finally:
        spark.stop()

    logger.info("Bronze to Silver pipeline completed successfully.")

if __name__ == "__main__":
    main()
