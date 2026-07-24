# NYC Yellow Taxi Data Engineering Pipeline

[![Python](https://img.shields.io/badge/Python-3.8%2B-blue.svg)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.1-blue.svg)](https://delta.io/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8-teal.svg)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-13-blue.svg)](https://www.postgresql.org/)
[![Metabase](https://img.shields.io/badge/Metabase-Latest-svg)](https://www.metabase.com/)
[![Docker](https://img.shields.io/badge/Docker-Compose-blue.svg)](https://www.docker.com/)

---

## 🚀 Project Overview

An end-to-end Data Engineering pipeline designed to ingest, clean, transform, and serve the **NYC TLC Yellow Taxi** dataset. Built upon the **Medallion Lakehouse Architecture** (Bronze 🥉, Silver 🥈, Gold 🥇), this project processes large-scale batch trip data, models it into a **Snowflake Schema**, and loads the analytics layer into both **Delta Lake** and **PostgreSQL** for BI reporting via **Metabase**.

---

## 🛠️ Technology Stack

| Layer / Component | Technology | Description |
| :--- | :--- | :--- |
| **Language** | Python 3.8+ | Core scripting, pipeline control, and PySpark API |
| **Batch Processing** | Apache Spark (PySpark 3.5) | Out-of-core distributed data transformations |
| **Storage & Lakehouse** | Delta Lake (v3.1) | ACID transactions, time-travel, dynamic partition overwrite |
| **Orchestration** | Apache Airflow 2.8 | DAG scheduling, task retries, BashOperators |
| **Serving Database** | PostgreSQL 13 | OLAP Data Warehouse for BI consumption |
| **Visualization** | Metabase | Interactive dashboards & business metrics |
| **Containerization** | Docker & Docker Compose | Containerized Airflow + Postgres + Metabase environment |

---

## 📁 Repository Structure

```text
Project_01/
├── config/
│   └── pipeline_config.yaml     # Central YAML config (Spark RAM limits, DB credentials, paths)
├── dags/
│   └── nyc_taxi_dag.py          # Airflow DAG defining Orchestration tasks
├── data/                        # Local Lakehouse storage (Ignored by Git)
│   ├── raw/                     # Bronze: Raw Parquet files & taxi_zone_lookup.csv
│   ├── silver/                  # Silver: Delta Lake cleaned table
│   └── gold/                    # Gold: Delta Lake dimension & fact tables
├── docs/                        # Documentation files
├── images/                      # Diagrams and screenshots
├── logs/                        # Application logs (Ignored by Git)
├── notebooks/
│   └── 01_data_exploration.ipynb# Exploratory Data Analysis (EDA) notebook
├── src/
│   ├── ingestion/
│   │   └── download_nyc_taxi.py # Raw data ingestion with validation & chunked progress
│   ├── jobs/
│   │   ├── bronze_to_silver.py  # PySpark cleaning, schema casting & filtering
│   │   └── silver_to_gold.py    # Snowflake schema modelling & Postgres JDBC load
│   └── utils/
│       ├── db_helpers.py        # JDBC connection & Postgres writer utilities
│       └── spark_helpers.py     # SparkSession builder & path resolver
├── Dockerfile                   # Custom Airflow image with Java JRE & PySpark
├── docker-compose.yaml          # Multi-container orchestration (Airflow + Postgres + Metabase)
├── run_pipeline.py              # CLI entry point to run pipeline locally
├── requirements.txt             # Python dependencies
└── .gitignore                   # Excludes logs/, data/, .venv/, .env
```

---

## 🏗️ System Architecture & Medallion Design

### Overall Architecture
![Architecture Diagram](./images/Architecture%20Diagram.png)

### Data Flow & Component Diagrams
![Data Flow Diagram](./images/Data%20Flow%20Diagram.png)
![Component Diagrams](./images/Component%20Diagrams.png)

### ETLT - Medallion Workflow
![ETLT - Medallion BPMN Diagram](./images/ETLT%20-%20Medallion%20BPMN%20Diagram.png)

### Logical Architecture Summary
```
+-----------------------------------------------------------------------------------+
|                                 DATA SOURCE                                       |
|                  NYC TLC Public CDN (Parquet & Lookup CSV)                        |
+-----------------------------------------------------------------------------------+
                                          |
                                          v  [src/ingestion/download_nyc_taxi.py]
+-----------------------------------------------------------------------------------+
| 🥉 BRONZE LAYER (Raw Zone)                                                       |
| Stores original Parquet files & lookup tables. Validates file integrity (PAR1).   |
+-----------------------------------------------------------------------------------+
                                          |
                                          v  [src/jobs/bronze_to_silver.py]
+-----------------------------------------------------------------------------------+
| 🥈 SILVER LAYER (Cleaned Zone)                                                     |
| PySpark cleaning: standardizes schema, casts types, filters invalid trips,        |
| adds derived columns (duration, hour, year_month). Saved as Delta Lake.            |
+-----------------------------------------------------------------------------------+
                                          |
                                          v  [src/jobs/silver_to_gold.py]
+-----------------------------------------------------------------------------------+
| 🥇 GOLD LAYER (Serving Zone)                                                      |
| Models data into Snowflake Schema. Creates Dim & Fact tables.                      |
| Dual Sink: Writes to Delta Lake files AND PostgreSQL via JDBC.                    |
+-----------------------------------------------------------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                                  BI & SERVING                                     |
|                            Metabase Analytics Dashboards                          |
+-----------------------------------------------------------------------------------+
```

### 1. 🥉 Bronze Layer (Raw Zone)
* **Format:** Raw `.parquet` and `.csv` files stored in `data/raw/`.
* **Features:** 
  * Chunked HTTP streaming download (128 KB blocks) with explicit milestone logging (`25%`, `50%`, `75%`, `100%`) for Airflow log streaming.
  * Strict validation checking **Parquet Magic Bytes** (`PAR1` header & footer) to automatically detect corrupted downloads or HTML error pages.

### 2. 🥈 Silver Layer (Cleaned Zone)
* **Format:** Delta Lake table stored in `data/silver/nyc_taxi/`, partitioned by `year_month`.
* **Transformations:**
  * Standardized column casing and naming (`VendorID` ➔ `vendorid`).
  * Type enforcement (`IntegerType`, `DoubleType`, `TimestampType`).
  * Data hygiene filters: `trip_distance > 0`, `total_amount > 0`, non-null timestamps, `dropoff > pickup`, and pickup dates constrained between `2023-01-01` and `2026-12-31`.
  * Derived metrics: `trip_duration_seconds`, `hour_of_day`, `day_of_week`, `year_month`.
  * Spark memory management: explicit `spark.catalog.clearCache()` execution across batch iterations.

### 3. 🥇 Gold Layer (Serving Zone)
* **Data Model:** **Snowflake Schema** optimized for OLAP analytical queries.
* **Storage:** Dual load into Delta Lake (`data/gold/nyc_taxi_metrics/`) and **PostgreSQL** via JDBC.
* **Tables:**
  * **Fact Table:** `fact_taxi_trips` (partitioned by `year_month`, with deterministic `SHA-256` generated `trip_id`).
  * **Geospatial Dimensions:** `dim_locations`, `dim_boroughs`.
  * **Static Dimensions:** `dim_vendors`, `dim_payment_types`, `dim_rate_codes`, `dim_flags`.
  * **Calendar & Time Dimensions:** `dim_date` (2024–2025 lookup table), `dim_time` (0–23 hours with `Morning`, `Afternoon`, `Evening`, `Night` brackets).

---

## ⚡ Key Engineering Highlights & Performance Tuning

1. **Low-Memory Resource Management for Docker/Local Workstations:**
   - Configured PySpark driver memory ceiling to `2GB` (`spark.driver.memory: 2048m`) to prevent OS/Docker OOM crashes.
   - Reduced shuffle partitions from PySpark's default 200 down to `8` (`spark.sql.shuffle.partitions: 8`), reducing JVM overhead.
2. **Idempotency & Dynamic Partition Overwrites:**
   - Configured `spark.sql.sources.partitionOverwriteMode: dynamic` to ensure pipeline re-runs safely overwrite only target month partitions without wiping historical data.
3. **Resilient Data Ingestion:**
   - Handles missing or unreleased monthly files gracefully (e.g. HTTP 404 response handling without breaking orchestrator runs).
4. **Environment Portability:**
   - Automatic JDK (`JAVA_HOME`) and Hadoop WinUtils (`HADOOP_HOME`) environment initialization for seamless execution across Windows, Linux, and Docker environments.

---

## 🚦 Getting Started

### Option A: Running Locally with Python CLI

#### 1. Prerequisites & Virtual Environment
- Python 3.8+
- Java 8 or Java 11 (JRE/JDK)

```bash
# Clone repository
git clone https://github.com/HungVi2907/Project_Dataengineer_01.git
cd Project_Dataengineer_01

# Create and activate virtual environment
python -m venv .venv
# On Windows:
.venv\Scripts\activate
# On Linux/macOS:
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

#### 2. Execute Pipeline Commands
```bash
# Run complete end-to-end pipeline
python run_pipeline.py

# Run in test mode (processes single sample month 2025-01)
python run_pipeline.py --test

# Run pipeline skipping download phase (uses existing raw data)
python run_pipeline.py --skip-download
```

---

### Option B: Running with Docker Compose (Airflow + PostgreSQL + Metabase)

#### 1. Start Services
```bash
docker compose up -d --build
```

#### 2. Access Web Services
- **Apache Airflow Webserver:** [http://localhost:8080](http://localhost:8080) *(Username: `airflow` | Password: `airflow`)*
  - Unpause and trigger the `nyc_taxi_medallion_pipeline` DAG.
- **Metabase BI Dashboard:** [http://localhost:3000](http://localhost:3000)
  - Connect to PostgreSQL (`Host: postgres`, `Port: 5432`, `Database: airflow`, `User: airflow`, `Password: airflow`) to explore Gold Layer tables.
- **PostgreSQL Serving DB:** `localhost:5432`

#### 3. Stop Services
```bash
docker compose down
```

---

## 📸 Screenshots & Pipeline Execution

### Airflow DAG Tasks
![Task 1](./images/task1.png)
![Task 2](./images/task2.png)
![Task 3](./images/task3.png)

### Metabase Analytics Dashboard
This dashboard was built using the Gold Layer PostgreSQL database to answer key business requirements:
- **Pricing & Revenue Analysis**: Revenue per mile by Rate Code.
- **Financial Structure**: Impact of Congestion Surcharge on Tipping.
- **Demand Forecasting**: Golden Hours for Revenue.
- **Service Quality**: Correlation Between Traffic Jams and Zero Tips.

![Metabase Dashboard](./images/sample%20dashboard.png)

---

## 🔒 Security & Git Hygiene

This repository enforces strict clean-repository guidelines via [.gitignore](file:///.gitignore):
- `logs/` and `*.log` files are excluded from Git tracking.
- Raw, Silver, and Gold datasets under `data/` are kept local to keep repo size lightweight.
- Sensitive environment files (`.env`, credentials) are ignored.

---

*Maintained by [HungVi2907](https://github.com/HungVi2907).*
