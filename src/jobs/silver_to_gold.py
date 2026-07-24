import os
import sys
import logging
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructType, StructField
from pyspark.sql.window import Window

# Add src to python path if run directly
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.utils.spark_helpers import get_spark_session, get_lakehouse_path
from src.utils.db_helpers import write_to_postgres
from src.utils.data_quality import DataQualityValidationError

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("SilverToGold")

def create_static_dimensions(spark, gold_path):
    """
    Creates and saves static dimension tables (vendors, payment_types, rate_codes, flags).
    """
    # 1. Dim Vendors
    schema_vendors = StructType([
        StructField("vendor_id", IntegerType(), False),
        StructField("vendor_name", StringType(), False)
    ])
    df_vendors = spark.createDataFrame([
        (1, "Creative Mobile Technologies"),
        (2, "VeriFone")
    ], schema=schema_vendors)
    
    # 2. Dim Payment Types
    schema_payment = StructType([
        StructField("payment_type_id", IntegerType(), False),
        StructField("payment_type_name", StringType(), False)
    ])
    df_payment = spark.createDataFrame([
        (1, "Credit card"),
        (2, "Cash"),
        (3, "No charge"),
        (4, "Dispute"),
        (5, "Unknown"),
        (6, "Voided trip")
    ], schema=schema_payment)
    
    # 3. Dim Rate Codes
    schema_rates = StructType([
        StructField("rate_code_id", IntegerType(), False),
        StructField("rate_code_name", StringType(), False)
    ])
    df_rates = spark.createDataFrame([
        (1, "Standard rate"),
        (2, "JFK"),
        (3, "Newark"),
        (4, "Nassau or Westchester"),
        (5, "Negotiated fare"),
        (6, "Group ride")
    ], schema=schema_rates)
    
    # 4. Dim Flags (Store and forward flag)
    schema_flags = StructType([
        StructField("flag_key", StringType(), False),
        StructField("flag_name", StringType(), False)
    ])
    df_flags = spark.createDataFrame([
        ("Y", "Store and forward"),
        ("N", "Not store and forward")
    ], schema=schema_flags)
    
    # Save to local Delta Lake
    logger.info("Saving static dimensions to Gold Layer...")
    df_vendors.write.format("delta").mode("overwrite").save(os.path.join(gold_path, "dim_vendors"))
    df_payment.write.format("delta").mode("overwrite").save(os.path.join(gold_path, "dim_payment_types"))
    df_rates.write.format("delta").mode("overwrite").save(os.path.join(gold_path, "dim_rate_codes"))
    df_flags.write.format("delta").mode("overwrite").save(os.path.join(gold_path, "dim_flags"))
    
    # Write to Postgres (falls back gracefully if not configured)
    write_to_postgres(df_vendors, "dim_vendors")
    write_to_postgres(df_payment, "dim_payment_types")
    write_to_postgres(df_rates, "dim_rate_codes")
    write_to_postgres(df_flags, "dim_flags")
    
    return df_vendors, df_payment, df_rates, df_flags

def create_geospatial_dimensions(spark, lookup_csv_path, gold_path):
    """
    Creates and saves dim_boroughs and dim_locations based on taxi_zone_lookup.csv.
    """
    logger.info(f"Loading taxi zone lookup from: {lookup_csv_path}")
    
    # Read raw lookup csv
    df_lookup = spark.read.option("header", "true").csv(lookup_csv_path)
    
    # Clean lookup columns
    # NOTE: Normalize column names to lowercase first to handle potential CSV header casing variations
    lowercase_cols = [col.lower() for col in df_lookup.columns]
    df_lookup_normalized = df_lookup.toDF(*lowercase_cols)

    df_lookup_cleaned = df_lookup_normalized \
        .withColumnRenamed("locationid", "location_id") \
        .withColumnRenamed("borough", "borough") \
        .withColumnRenamed("zone", "zone") \
        .withColumnRenamed("service_zone", "service_zone") \
        .withColumn("location_id", F.col("location_id").cast(IntegerType())) \
        .filter(F.col("location_id").isNotNull())
        
    # 1. Create dim_boroughs (unique Borough list sorted alphabetically with auto ID)
    df_boroughs_raw = df_lookup_cleaned.select("borough").distinct().filter(F.col("borough").isNotNull())
    
    windowSpec = Window.orderBy("borough")
    df_boroughs = df_boroughs_raw \
        .withColumn("borough_id", F.row_number().over(windowSpec).cast(IntegerType())) \
        .withColumnRenamed("borough", "borough_name") \
        .select("borough_id", "borough_name")
        
    # Save dim_boroughs
    logger.info("Saving dim_boroughs to Gold Layer...")
    df_boroughs.write.format("delta").mode("overwrite").save(os.path.join(gold_path, "dim_boroughs"))
    write_to_postgres(df_boroughs, "dim_boroughs")
    
    # 2. Create dim_locations by joining lookup with dim_boroughs to resolve borough_id
    df_locations = df_lookup_cleaned.join(
        df_boroughs.withColumnRenamed("borough_name", "borough"),
        on="borough",
        how="left"
    ).select(
        F.col("location_id"),
        F.col("zone").alias("zone_name"),
        F.col("service_zone"),
        F.col("borough_id")
    ).na.fill({"borough_id": -1}) # Fallback if borough not found
    
    # Save dim_locations
    logger.info("Saving dim_locations to Gold Layer...")
    df_locations.write.format("delta").mode("overwrite").save(os.path.join(gold_path, "dim_locations"))
    write_to_postgres(df_locations, "dim_locations")
    
    return df_boroughs, df_locations

def create_date_and_time_dimensions(spark, gold_path):
    """
    Creates calendar and hourly lookup tables.
    """
    # 1. Dim Date (2024 to 2025)
    start_date = "2024-01-01"
    end_date = "2025-12-31"
    logger.info(f"Generating dim_date dimension from {start_date} to {end_date}...")
    
    df_date = spark.sql(f"SELECT sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day) as date_array") \
        .withColumn("date", F.explode("date_array")) \
        .select(
            F.date_format("date", "yyyyMMdd").cast(IntegerType()).alias("date_key"),
            F.col("date"),
            F.year("date").alias("year"),
            F.month("date").alias("month"),
            F.quarter("date").alias("quarter"),
            F.dayofweek("date").alias("day_of_week"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.when(F.dayofweek("date").isin(1, 7), True).otherwise(False).alias("is_weekend")
        )
        
    df_date.write.format("delta").mode("overwrite").save(os.path.join(gold_path, "dim_date"))
    write_to_postgres(df_date, "dim_date")
    
    # 2. Dim Time (0-23 hours)
    logger.info("Generating dim_time dimension...")
    df_time = spark.range(0, 24).select(
        F.col("id").alias("hour_key"),
        F.col("id").alias("hour"),
        F.when((F.col("id") >= 6) & (F.col("id") < 12), "Morning")
         .when((F.col("id") >= 12) & (F.col("id") < 17), "Afternoon")
         .when((F.col("id") >= 17) & (F.col("id") < 21), "Evening")
         .otherwise("Night").alias("time_of_day")
    )
    
    df_time.write.format("delta").mode("overwrite").save(os.path.join(gold_path, "dim_time"))
    write_to_postgres(df_time, "dim_time")
    
    return df_date, df_time

def process_fact_table(spark, silver_path, gold_path):
    """
    Reads Silver cleaned trips and maps keys to create fact_taxi_trips.
    """
    logger.info(f"Loading cleaned data from Silver Layer: {silver_path}")
    df_silver = spark.read.format("delta").load(silver_path)
    
    # PRE-CONDITION CHECK: Silver must not be empty
    silver_count = df_silver.count()
    if silver_count == 0:
        raise DataQualityValidationError(
            f"[DATA QUALITY FAILED] Silver Delta table at '{silver_path}' contains 0 records. "
            f"Refusing to create an empty Gold Fact table. "
            f"PIPELINE HALTED — please check upstream Bronze-to-Silver quality."
        )
    logger.info(f"Silver layer contains {silver_count:,} records. Proceeding to Gold.")
    
    logger.info("Creating fact_taxi_trips...")
    
    # Generate keys and format schema for Fact table
    # - trip_id: sha2 hash to uniquely identify each journey
    # - pickup_date_key: yyyyMMdd integer format matching dim_date
    # - pickup_hour_key: hour of pickup matching dim_time
    df_fact = df_silver.select(
        F.sha2(
            F.concat_ws("||", 
                        F.coalesce("vendorid", F.lit("")), 
                        F.coalesce("tpep_pickup_datetime", F.lit("")), 
                        F.coalesce("tpep_dropoff_datetime", F.lit("")), 
                        F.coalesce("pulocationid", F.lit(""))), 256
        ).alias("trip_id"),
        F.col("vendorid").alias("vendor_id"),
        F.date_format("tpep_pickup_datetime", "yyyyMMdd").cast(IntegerType()).alias("pickup_date_key"),
        F.col("hour_of_day").alias("pickup_hour_key"),
        F.col("pulocationid").alias("pickup_location_id"),
        F.col("dolocationid").alias("dropoff_location_id"),
        F.col("ratecodeid").alias("rate_code_id"),
        F.col("payment_type").alias("payment_type_id"),
        F.col("passenger_count"),
        F.col("trip_distance"),
        F.col("fare_amount"),
        F.col("extra"),
        F.col("mta_tax"),
        F.col("tip_amount"),
        F.col("tolls_amount"),
        F.col("improvement_surcharge"),
        F.col("total_amount"),
        F.col("congestion_surcharge"),
        F.col("airport_fee"),
        F.col("trip_duration_seconds"),
        F.col("store_and_fwd_flag"),
        F.col("year_month") # kept for partitioning
    )
    
    # Write to Gold Fact Delta Table (local)
    logger.info("Saving fact_taxi_trips to Gold Layer...")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    
    fact_gold_path = os.path.join(gold_path, "fact_taxi_trips")
    df_fact.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("year_month") \
        .save(fact_gold_path)
        
    # Write to Postgres (JDBC)
    write_to_postgres(df_fact, "fact_taxi_trips")
    
    # Print statistics
    df_fact_read = spark.read.format("delta").load(fact_gold_path)
    logger.info(f"Successfully loaded. Total records in Gold Fact Table: {df_fact_read.count()}")

def main():
    spark = get_spark_session("NYC_Taxi_Silver_to_Gold")
    
    # Resolve Paths
    silver_path = get_lakehouse_path("silver")
    gold_path = get_lakehouse_path("gold")
    script_dir = os.path.dirname(os.path.abspath(__file__))
    workspace_dir = os.path.dirname(os.path.dirname(script_dir))
    lookup_csv_path = os.path.join(workspace_dir, "data", "raw", "taxi_zone_lookup.csv")
    
    # Ensure Gold folder exists
    os.makedirs(gold_path, exist_ok=True)
    
    # 1. Create and write static dimensions
    create_static_dimensions(spark, gold_path)
    
    # 2. Create and write geospatial dimensions from lookup CSV
    if os.path.exists(lookup_csv_path):
        create_geospatial_dimensions(spark, lookup_csv_path, gold_path)
    else:
        logger.warning(f"Lookup CSV not found at {lookup_csv_path}. Geospatial dimensions were NOT created.")
        
    # 3. Create date & time dimensions
    create_date_and_time_dimensions(spark, gold_path)
    
    # 4. Create and write Fact table
    # Only run if Silver Delta table exists and has data
    if os.path.exists(silver_path):
        try:
            process_fact_table(spark, silver_path, gold_path)
        except DataQualityValidationError as dqe:
            logger.error(str(dqe))
            spark.stop()
            sys.exit(1)
    else:
        logger.error(f"Silver Delta table directory not found at {silver_path}. Fact table was NOT created.")
        spark.stop()
        sys.exit(1)
        
    spark.stop()
    logger.info("Silver to Gold pipeline completed successfully.")

if __name__ == "__main__":
    main()
