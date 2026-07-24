import os
import sys
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, DoubleType, TimestampType

# Ensure the correct path so src modules can be imported
sys.path.append("/opt/airflow")
from src.utils.data_quality import evaluate_quality_rules

spark = SparkSession.builder.appName("TestDQ").master("local[*]").getOrCreate()

raw_file = "/opt/airflow/data/raw/yellow_tripdata_2025-01.parquet"
if not os.path.exists(raw_file):
    print("Raw file not found")
    sys.exit(1)

df_raw = spark.read.parquet(raw_file)
cleaned_cols = [col.strip().lower().replace(".", "_").replace(" ", "_") for col in df_raw.columns]
df_cleaned = df_raw.toDF(*cleaned_cols)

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
    .withColumn("total_amount", F.col("total_amount").cast(DoubleType()))

df_valid, df_quarantine = evaluate_quality_rules(df_casted)

print("Valid count:", df_valid.count())
print("Quarantine count:", df_quarantine.count())

reasons_df = df_quarantine.groupBy("quarantine_reason").count().orderBy(F.desc("count"))
reasons_df.show(50, truncate=False)

spark.stop()
