"""Regression tests for cross-year Bronze inputs and existing Delta tables."""
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from src.jobs.bronze_to_silver import clean_and_transform_bronze, rebuild_silver
from src.jobs import bronze_to_silver, silver_to_gold
from src.utils.data_quality import (
    DataQualityValidationError,
    evaluate_quality_rules,
    write_quarantine,
)
from src.utils.spark_helpers import get_spark_session


class RawSelectionTests(unittest.TestCase):
    def test_only_selects_monthly_files_in_configured_year(self):
        with tempfile.TemporaryDirectory() as root:
            raw = Path(root)
            wanted = raw / "yellow_tripdata_2026-01.parquet"
            for path in (wanted, raw / "yellow_tripdata_2025-12.parquet", raw / "unrelated.parquet"):
                path.touch()

            self.assertEqual(bronze_to_silver._discover_raw_files(root, [2026]), [str(wanted)])


class SchemaEvolutionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark_session("SchemaEvolutionTests")
        cls.spark.conf.set("spark.sql.shuffle.partitions", "2")
        cls.spark.conf.set("spark.databricks.delta.snapshotPartitions", "2")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def trips(self, year):
        # 19 valid trips and one zero-distance trip: retention is 95%.
        df = self.spark.range(20).selectExpr(
            "cast(1 as int) as vendorid",
            f"timestamp'{year}-01-15 10:00:00' as tpep_pickup_datetime",
            f"timestamp'{year}-01-15 10:10:00' as tpep_dropoff_datetime",
            "cast(1 as int) as passenger_count",
            "cast(case when id = 0 then 0 else 2 end as double) as trip_distance",
            "cast(1 as int) as ratecodeid",
            "'N' as store_and_fwd_flag",
            "cast(1 as int) as pulocationid",
            "cast(2 as int) as dolocationid",
            "cast(1 as int) as payment_type",
            "cast(10 as double) as fare_amount",
            "cast(0 as double) as extra",
            "cast(0.5 as double) as mta_tax",
            "cast(2 as double) as tip_amount",
            "cast(0 as double) as tolls_amount",
            "cast(1 as double) as improvement_surcharge",
            "cast(13.5 as double) as total_amount",
            "cast(0 as double) as congestion_surcharge",
            "cast(0 as double) as airport_fee",
        )
        if year >= 2025:
            df = df.withColumn("cbd_congestion_fee", F.lit("0.75"))
        if year >= 2026:
            df = df.withColumn("request_source", F.lit("app"))
        return df

    def test_existing_tables_accept_new_years_and_preserve_old_values(self):
        with tempfile.TemporaryDirectory(prefix="taxi-schema-") as root:
            silver = os.path.join(root, "silver")
            quarantine = os.path.join(root, "quarantine")

            # Reproduce deployed tables that predate both optional columns.
            valid, invalid = evaluate_quality_rules(self.trips(2024))
            legacy_silver = (
                valid.withColumn("trip_duration_seconds", F.lit(600))
                .withColumn("hour_of_day", F.lit(10))
                .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime"))
                .withColumn("year_month", F.lit("2024-01"))
            )
            legacy_silver.write.format("delta").partitionBy("year_month").save(silver)
            write_quarantine(invalid, quarantine, "legacy.parquet")

            # Rebuild a legacy snapshot from files with three different schemas.
            raw_paths = []
            for year in (2025, 2026, 2024):
                raw = os.path.join(root, f"raw-{year}")
                self.trips(year).write.parquet(raw)
                raw_paths.append(raw)
            rebuild_silver(self.spark, raw_paths, silver, quarantine)

            output = self.spark.read.format("delta").load(silver)
            counts = {r.year_month: r["count"] for r in output.groupBy("year_month").count().collect()}
            self.assertEqual(counts, {"2024-01": 19, "2025-01": 19, "2026-01": 19})
            self.assertEqual(output.schema["cbd_congestion_fee"].dataType.simpleString(), "double")
            self.assertEqual(output.schema["request_source"].dataType.simpleString(), "string")
            for year, fee, source in ((2024, None, None), (2025, 0.75, None), (2026, 0.75, "app")):
                row = output.filter(F.col("year_month") == f"{year}-01").first()
                self.assertEqual(row.cbd_congestion_fee, fee)
                self.assertEqual(row.request_source, source)

            rejected = self.spark.read.format("delta").load(quarantine)
            self.assertEqual(rejected.count(), 4)  # Legacy + one per processed year.
            self.assertTrue(all("trip_distance_not_positive" in r.quarantine_reason for r in rejected.collect()))
            self.assertEqual(rejected.filter(F.col("cbd_congestion_fee").isNull()).count(), 2)
            self.assertEqual(rejected.filter(F.col("request_source") == "app").count(), 1)

    def test_missing_required_column_still_fails(self):
        with tempfile.TemporaryDirectory(prefix="taxi-schema-required-") as root:
            raw = os.path.join(root, "raw")
            self.trips(2024).drop("vendorid").write.parquet(raw)
            with self.assertRaises(AnalysisException):
                clean_and_transform_bronze(self.spark, raw, os.path.join(root, "silver"), os.path.join(root, "quarantine"))

    def test_configured_year_gold_calendar_contains_only_observed_pickup_dates(self):
        with tempfile.TemporaryDirectory(prefix="taxi-year-scope-") as root:
            raw = os.path.join(root, "yellow_tripdata_2026-01.parquet")
            silver = os.path.join(root, "silver")
            spillover = self.trips(2025).filter(F.col("trip_distance") > 0).limit(1)
            year_end = self.trips(2026).filter(F.col("trip_distance") > 0).limit(1).withColumns({
                "tpep_pickup_datetime": F.expr("timestamp'2026-12-31 23:50:00'"),
                "tpep_dropoff_datetime": F.expr("timestamp'2027-01-01 00:10:00'"),
            })
            self.trips(2026).unionByName(year_end).unionByName(spillover, allowMissingColumns=True).write.parquet(raw)

            rebuild_silver(self.spark, [raw], silver, os.path.join(root, "quarantine"), pickup_years=[2026])

            rows = self.spark.read.format("delta").load(silver)
            counts = {r.year_month: r["count"] for r in rows.groupBy("year_month").count().collect()}
            self.assertEqual(counts, {"2026-01": 19, "2026-12": 1})

            gold = os.path.join(root, "gold")
            with patch.object(silver_to_gold, "write_to_postgres"):
                silver_to_gold.create_date_and_time_dimensions(self.spark, gold, rows)
                silver_to_gold.process_fact_table(self.spark, rows, gold)

            calendar = self.spark.read.format("delta").load(os.path.join(gold, "dim_date"))
            fact = self.spark.read.format("delta").load(os.path.join(gold, "fact_taxi_trips"))
            self.assertEqual(sorted(row.date_key for row in calendar.collect()), [20260115, 20261231])
            self.assertEqual({row.pickup_date_key for row in fact.select("pickup_date_key").distinct().collect()},
                             {20260115, 20261231})

    def write_overlapping_files(self, root):
        january = os.path.join(root, "yellow_tripdata_2025-01.parquet")
        february = os.path.join(root, "yellow_tripdata_2025-02.parquet")
        self.trips(2025).write.parquet(january)
        february_trips = self.trips(2025).withColumn(
            "tpep_pickup_datetime",
            F.expr("tpep_pickup_datetime + interval 1 month"),
        ).withColumn(
            "tpep_dropoff_datetime",
            F.expr("tpep_dropoff_datetime + interval 1 month"),
        )
        spillover = self.trips(2025).filter(F.col("trip_distance") > 0).limit(1)
        february_trips.unionByName(spillover).write.parquet(february)
        return january, february

    def test_single_file_rerun_keeps_other_files_in_the_same_month(self):
        with tempfile.TemporaryDirectory(prefix="taxi-cross-month-") as root:
            silver = os.path.join(root, "silver")
            quarantine = os.path.join(root, "quarantine")
            january, february = self.write_overlapping_files(root)
            for raw in (january, february, february):
                clean_and_transform_bronze(self.spark, raw, silver, quarantine)

            rows = self.spark.read.format("delta").load(silver)
            counts = {r[0]: r[1] for r in rows.groupBy("year_month").count().collect()}
            self.assertEqual(counts, {"2025-01": 20, "2025-02": 19})

    def test_full_rebuild_publishes_all_valid_files_in_one_commit(self):
        with tempfile.TemporaryDirectory(prefix="taxi-rebuild-") as root:
            silver = os.path.join(root, "silver")
            quarantine = os.path.join(root, "quarantine")
            raw_paths = self.write_overlapping_files(root)
            commits = Path(silver, "_delta_log")
            self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
            with self.assertLogs("BronzeToSilver", level="INFO") as log:
                rebuild_silver(self.spark, raw_paths, silver, quarantine)
            self.assertTrue(any("adjacent=1" in line for line in log.output))
            rows = self.spark.read.format("delta").load(silver)
            counts = {r[0]: r[1] for r in rows.groupBy("year_month").count().collect()}
            self.assertEqual(counts, {"2025-01": 20, "2025-02": 19})
            self.assertEqual(len(list(commits.glob("*.json"))), 1)

            with self.assertRaisesRegex(DataQualityValidationError, "yellow_tripdata_2025-02.parquet"):
                rebuild_silver(self.spark, [raw_paths[0]], silver, quarantine)
            self.assertEqual(len(list(commits.glob("*.json"))), 1)

            invalid = os.path.join(root, "yellow_tripdata_2025-03.parquet")
            self.trips(2025).withColumn("trip_distance", F.lit(None).cast("double")).write.parquet(invalid)
            with self.assertRaises(DataQualityValidationError):
                rebuild_silver(self.spark, [raw_paths[0], invalid, raw_paths[1]], silver, quarantine)
            self.assertEqual(len(list(commits.glob("*.json"))), 1)
            rejected = self.spark.read.format("delta").load(quarantine)
            self.assertEqual(rejected.where(F.col("quarantine_source_file") == os.path.basename(invalid)).count(), 20)

    def test_optional_columns_do_not_bypass_quality_gate(self):
        with tempfile.TemporaryDirectory(prefix="taxi-schema-quality-") as root:
            raw = os.path.join(root, "raw")
            self.trips(2024).withColumn("trip_distance", F.lit(0.0)).write.parquet(raw)
            with self.assertRaises(DataQualityValidationError):
                clean_and_transform_bronze(self.spark, raw, os.path.join(root, "silver"), os.path.join(root, "quarantine"))
            self.assertFalse(os.path.exists(os.path.join(root, "silver", "_delta_log")))
            self.assertEqual(self.spark.read.format("delta").load(os.path.join(root, "quarantine")).count(), 20)


if __name__ == "__main__":
    unittest.main(verbosity=2)
