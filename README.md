# NYC Yellow Taxi Data Engineering Pipeline

## 🚀 Project Overview
This project is an end-to-end Data Engineering pipeline designed to process and analyze the **NYC TLC Yellow Taxi** dataset. Adopting the **Medallion Architecture** (Bronze, Silver, Gold), the system efficiently handles large-scale batch data (approx. 80 million rows for 2024-2025) to extract valuable insights regarding customer behavior, geospatial hotspots, and revenue optimization. 

This repository serves as a showcase of building robust, scalable ETLT pipelines using industry-standard tools and practices, tailored for a Data Engineer portfolio.

## 🛠️ Technology Stack
- **Language:** Python
- **Data Processing:** Apache Spark (PySpark)
- **Data Lake / Storage Format:** Delta Lake, Parquet
- **Orchestration:** Apache Airflow
- **Serving Layer (Data Warehouse):** PostgreSQL
- **Architecture:** Medallion Architecture (ETLT), Snowflake Schema

## 🎯 Business Requirements
The pipeline is built to answer key business questions for stakeholders:
1. **Pricing & Revenue Analysis:** Determine revenue per mile, evaluate the impact of congestion surcharges on tips, and identify "golden" hours for high profit margins.
2. **Demand Forecasting & Dispatch Optimization:** Identify hotspot zones with taxi shortages during rush hours and analyze deadhead times for out-of-town drop-offs.
3. **Service Quality & Vendor Evaluation:** Analyze average moving speeds, connection errors (`store_and_fwd_flag`), and zero-tip trips to evaluate vendor performance.

## 🏗️ System Architecture

### ETLT Medallion Architecture
Unlike traditional ETL which transforms data before loading, this project utilizes an **ETLT approach** coupled with the Medallion architecture:
* **🥉 Bronze Layer (Raw Zone):** Stores the raw `.parquet` and `.csv` files downloaded directly from the NYC TLC CDN. This acts as an immutable single source of truth, ensuring original data is never lost.
* **🥈 Silver Layer (Cleaned Zone):** Data is cleaned (filtering invalid distances or negative amounts), cast to proper data types, and enriched (joining with geographic lookup tables). Data is stored in Delta Lake format allowing for ACID transactions and upserts.
* **🥇 Gold Layer (Serving Zone):** Data is aggregated and modeled into a **Snowflake Schema** optimized for OLAP queries and BI Dashboards.

### Data Modeling (Snowflake Schema)
The Gold Layer is structured for efficient, multi-dimensional querying:
- **Fact Table:** `fact_taxi_trips` (Core trip transactional metrics)
- **Dimension Tables:** `dim_locations`, `dim_boroughs`, `dim_vendors`, `dim_payment_types`, `dim_rate_codes`, `dim_date`, `dim_time`.

## ⚙️ Pipeline Workflow (DAG)
The automated workflow is orchestrated by Apache Airflow (`dags/nyc_taxi_dag.py`) and consists of three main tasks:
1. **Data Ingestion:** Downloads raw taxi data (monthly Parquet files) and the `taxi_zone_lookup.csv` directly from the public CDN via automated Python scripts.
2. **Bronze to Silver:** PySpark jobs read from the Bronze layer, perform data cleansing and transformations, and write to the Silver layer as Delta tables.
3. **Silver to Gold:** Further transforms data into the defined Snowflake schema and loads it into the Gold layer for downstream serving.

## 🚦 Getting Started (Local Setup)

### Prerequisites
- Python 3.8+
- Apache Spark (configured locally or via container)
- PostgreSQL (for serving layer)

### Installation
1. Clone the repository:
   ```bash
   git clone https://github.com/HungVi2907/Project_Dataengineer_01.git
   cd Project_Dataengineer_01
   ```
2. Set up the virtual environment and install dependencies:
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # On Windows use: .venv\Scripts\activate
   pip install -r requirements.txt
   ```

### Running the Pipeline
You can run the entire pipeline locally using the provided orchestrator script:

```bash
# Run the complete pipeline
python run_pipeline.py

# Run in test mode (processes only a sample month like 2025-01)
python run_pipeline.py --test

# Run the pipeline but skip downloading raw data
python run_pipeline.py --skip-download
```

## 📈 Key Learnings & Optimizations
- **Out-of-core Compute:** Leveraged PySpark to handle large historical data backfills (~80M rows) on a local machine without Out-Of-Memory (OOM) errors.
- **Broadcast Hash Joins:** Optimized PySpark join operations by broadcasting the small `taxi_zone_lookup` table to all executor nodes, preventing massive network data shuffling.
- **Idempotency & Checkpointing:** Designed the pipeline to be idempotent using Delta Lake's `MERGE` and `OVERWRITE` capabilities, allowing safe re-runs and partial failure recoveries.
- **Graceful Source Latency Handling:** Implemented checks for delayed source data publications to prevent critical pipeline failures during incremental loads.

---
*This repository is maintained by HungVi2907 as a personal project for a Data Engineering portfolio.*
