import os
import sys
import argparse
import logging
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType, TimestampType

# Add src to python path if run directly
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.utils.spark_helpers import get_spark_session, get_lakehouse_path

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("BronzeToSilver")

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

def clean_and_transform_bronze(spark, input_path, silver_path):
    """
    Reads raw parquet file from input_path, performs data cleaning, 
    calculates derived columns, and writes to Delta format in silver_path.
    """
    logger.info(f"Reading raw data from: {input_path}")
    
    # Read raw parquet data
    df_raw = spark.read.parquet(input_path)
    
    logger.info(f"Total raw records read: {df_raw.count()}")
    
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
        
    # 3. Filter invalid/erroneous records
    # - trip_distance must be greater than 0
    # - total_amount must be greater than 0
    # - pickup and dropoff datetimes must not be null
    # - dropoff datetime must be strictly after pickup datetime
    # - pickup datetime must be within a sane range (guards against corrupted records with year 2001 or 2088)
    df_filtered = df_casted.filter(
        (F.col("trip_distance") > 0.0) &
        (F.col("total_amount") > 0.0) &
        (F.col("tpep_pickup_datetime").isNotNull()) &
        (F.col("tpep_dropoff_datetime").isNotNull()) &
        (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime")) &
        (F.col("tpep_pickup_datetime") >= F.lit("2023-01-01").cast(TimestampType())) &
        (F.col("tpep_pickup_datetime") <= F.lit("2026-12-31").cast(TimestampType()))
    )
    
    # 4. Calculate derived columns
    # - trip_duration_seconds: difference in seconds between dropoff and pickup
    # - hour_of_day: hour of pickup (0-23)
    # - day_of_week: day of week of pickup (1=Sunday, 7=Saturday)
    # - year_month: string format YYYY-MM based on pickup datetime for partitioning
    df_transformed = df_filtered \
        .withColumn("trip_duration_seconds", 
                    (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")).cast(IntegerType())) \
        .withColumn("hour_of_day", F.hour("tpep_pickup_datetime")) \
        .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime")) \
        .withColumn("year_month", F.date_format("tpep_pickup_datetime", "yyyy-MM"))
        
    logger.info(f"Writing cleaned and transformed data to: {silver_path}")
    
    # Enable dynamic partition overwrite to safely replace only the partitions present in df
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    
    # Write to Delta table partitioned by year_month
    df_transformed.write \
        .format("delta") \
        .mode("overwrite") \
        .partitionBy("year_month") \
        .save(silver_path)
        
    # Log current processed records count
    logger.info(f"Successfully processed and saved partition. Records in current batch: {df_transformed.count()}")
    
    # Clear Spark internal catalog cache to release JVM heap memory across loop iterations
    spark.catalog.clearCache()
    
    # Optional: Vacuum table to clean up old files if necessary
    # from delta.tables import DeltaTable
    # deltaTable = DeltaTable.forPath(spark, silver_path)
    # deltaTable.vacuum(168.0) # retain 7 days

def main():
    parser = argparse.ArgumentParser(description="NYC Yellow Taxi Bronze to Silver Job")
    parser.add_argument("--input-file", type=str, help="Path to specific raw parquet file to process")
    args = parser.parse_args()
    
    spark = get_spark_session("NYC_Taxi_Bronze_to_Silver")
    
    silver_path = get_lakehouse_path("silver")
    
    if args.input_file:
        if not os.path.exists(args.input_file):
            logger.error(f"Provided input file does not exist: {args.input_file}")
            sys.exit(1)
        clean_and_transform_bronze(spark, args.input_file, silver_path)
    else:
        # If no file is specified, process all files in data/raw
        script_dir = os.path.dirname(os.path.abspath(__file__))
        workspace_dir = os.path.dirname(os.path.dirname(script_dir))
        raw_dir = os.path.join(workspace_dir, "data", "raw")
        if not os.path.exists(raw_dir):
            logger.error(f"Raw data directory not found: {raw_dir}")
            sys.exit(1)
            
        parquet_files = [os.path.join(raw_dir, f) for f in os.listdir(raw_dir) if f.endswith(".parquet")]
        if not parquet_files:
            logger.warning("No raw parquet files found in data/raw.")
            sys.exit(0)
            
        logger.info(f"Found {len(parquet_files)} raw files to process.")
        
        # Sort files to process them chronologically
        parquet_files.sort()
        
        # Process each file
        for idx, file_path in enumerate(parquet_files):
            file_name = os.path.basename(file_path)
            logger.info(f"[{idx+1}/{len(parquet_files)}] Processing file: {file_name}")
            
            if not is_valid_parquet(file_path):
                logger.warning(f"[BỎ QUA] Tệp {file_name} không hợp lệ hoặc bị hỏng (thiếu Parquet Magic Bytes). Tệp này sẽ bị bỏ qua!")
                continue

            try:
                clean_and_transform_bronze(spark, file_path, silver_path)
            except Exception as e:
                logger.error(f"Lỗi khi xử lý file {file_name}: {e}")
                continue
            
        # Log total records in Silver layer once after all files are processed
        if os.path.exists(silver_path):
            df_silver_total = spark.read.format("delta").load(silver_path)
            logger.info(f"All files processed. Total records in Silver Lakehouse: {df_silver_total.count()}")

    spark.stop()
    logger.info("Bronze to Silver pipeline completed successfully.")

if __name__ == "__main__":
    main()
