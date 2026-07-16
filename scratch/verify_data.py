import os
import sys

# Ensure project root is in the path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.utils.spark_helpers import get_spark_session

def verify():
    print("=== STARTING WORKSPACE DATA VERIFICATION ===")
    spark = get_spark_session("NYC_Taxi_Verify")
    
    try:
        silver_path = "data/silver/nyc_taxi"
        gold_fact_path = "data/gold/nyc_taxi_metrics/fact_taxi_trips"
        gold_loc_path = "data/gold/nyc_taxi_metrics/dim_locations"
        
        # 1. Verify Silver Table
        if os.path.exists(silver_path):
            df_silver = spark.read.format("delta").load(silver_path)
            silver_count = df_silver.count()
            print(f"[SUCCESS] Silver Table row count: {silver_count}")
            print("Silver Schema:")
            df_silver.printSchema()
        else:
            print(f"[ERROR] Silver Table path not found: {silver_path}")
            
        # 2. Verify Gold Locations Dimension
        if os.path.exists(gold_loc_path):
            df_locations = spark.read.format("delta").load(gold_loc_path)
            print(f"[SUCCESS] Gold dim_locations count: {df_locations.count()}")
            df_locations.show(5)
        else:
            print(f"[ERROR] Gold dim_locations path not found: {gold_loc_path}")
            
        # 3. Verify Gold Fact Table
        if os.path.exists(gold_fact_path):
            df_fact = spark.read.format("delta").load(gold_fact_path)
            fact_count = df_fact.count()
            print(f"[SUCCESS] Gold fact_taxi_trips count: {fact_count}")
            print("Fact Table Schema:")
            df_fact.printSchema()
            
            print("Sample records from fact_taxi_trips:")
            df_fact.select("trip_id", "pickup_date_key", "pickup_hour_key", "trip_distance", "total_amount").show(10, truncate=False)
        else:
            print(f"[ERROR] Gold fact_taxi_trips path not found: {gold_fact_path}")
            
    except Exception as e:
        print(f"[CRITICAL ERROR] Verification failed: {e}")
    finally:
        spark.stop()
        print("=== VERIFICATION COMPLETED ===")

if __name__ == "__main__":
    verify()
