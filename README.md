# NYC Yellow Taxi Data Engineering Pipeline

This project loads monthly NYC Taxi & Limousine Commission (TLC) Yellow Taxi trip files into a Medallion pipeline. Python downloads the source files, PySpark validates and transforms trips, and Delta Lake stores the Silver and Gold tables. The Gold job also attempts to load PostgreSQL for Metabase.

## Tech Stack

| Area | Tools |
| --- | --- |
| Ingestion and configuration | Python 3.10 locally, `urllib`, PyYAML |
| Batch processing | PySpark 3.5.3 |
| Data storage | Parquet, Delta Lake 3.1.0 |
| Orchestration | Apache Airflow 2.8.1 with `LocalExecutor` or the local Python runner |
| Serving database | PostgreSQL 13 via PostgreSQL JDBC 42.6.0 |
| BI | Metabase |
| Local deployment | Docker Compose |

Spark defaults to `local[2]` with `2048m` driver memory, 8 shuffle partitions and 8 default parallelism.

## Pipeline overview

![Pipeline overview showing Airflow, the Medallion layers, data quality, PostgreSQL and Metabase](images/Component%20Diagrams.png)

## Orchestration

The [Airflow DAG](dags/nyc_taxi_dag.py) runs monthly or on demand. It allows one active run, disables catchup, and runs the following tasks in order. Bronze → Silver has zero automatic retries. A failed Silver task blocks the downstream Gold task.

```text
download_nyc_taxi_data → bronze_to_silver_transform → silver_to_gold_load
```

## Bronze · Download the source files

The [downloader](src/ingestion/download_nyc_taxi.py) uses the NYC TLC CDN. It looks for all twelve months in each year of the inclusive range in [pipeline_config.yaml](config/pipeline_config.yaml), currently **2026 only**. Use `--start-year` and `--end-year` to override the download range when calling the downloader directly.

Bronze is `data/raw/`. It contains the original `yellow_tripdata_YYYY-MM.parquet` files and `taxi_zone_lookup.csv`. The download job fetches the lookup CSV if absent. It reuses local Parquet files whose header and footer contain `PAR1`, downloads through a temporary file in 128 KiB chunks, and logs failures before moving to the next month. The year range controls which files are requested, so available data depends on which monthly downloads succeeded.

![Ingestion workflow for the taxi zone lookup and monthly trip files](images/task1.png)

## Silver · Validate and reconcile trips

The [Silver job](src/jobs/bronze_to_silver.py) normalizes column names and types, and adds typed nulls for missing optional fields (`cbd_congestion_fee` and `request_source`). It compares the filename month with the pickup month and reports rows in the same month, an adjacent month, another month, or with no pickup timestamp. A trip with a different pickup month can enter Silver if it passes the quality rules and its pickup year is in scope.

The [quality rules](src/utils/data_quality.py) require vendor, pickup and drop-off timestamps, and pickup and drop-off location IDs. Trip distance and total amount must be positive, and drop-off must follow pickup. When present, rate codes must be in `1–6, 99` and payment types in `0–6`. Pickup timestamps must be on or after `2023-01-01 00:00:00` and before `2027-01-01 00:00:00`.

Rejected rows are appended to `data/lakehouse/quarantine/` with their reasons, source filename and timestamp. The job checks that **raw = valid + quarantined** and that each file has at least one valid row and a retention rate of at least **90%**. The quarantine table stores rejection history, so a rerun may append the same rejects again.

- **Full run.** Select monthly Parquet files from the configured source years, apply the quality rules, and retain valid trips whose pickup year falls in that range. Trips can cross source months within the range. Verify the staged count, replace the configured Silver table (`data/silver/nyc_taxi_2026/`) in one Delta commit, and verify the published count. After Silver has source provenance, a rebuild also fails if an already recorded source file is missing. Use a separate Silver path when narrowing the year range on an existing table.
- **Single file.** Use the filename as `source_file` and replace that source's rows with Delta `replaceWhere`. For an older Silver table without `source_file`, first rebuild with all historical raw files. Rows from different source files can share a pickup-month partition.
- **Output.** Silver is partitioned by `year_month` derived from pickup time. It also stores `trip_duration_seconds`, `hour_of_day`, `day_of_week` and `source_file`. A full rebuild needs temporary disk space next to the Silver directory.

![Earlier Silver workflow illustrating normalization, quality checks and quarantine](images/task2.png)

*The current Silver job stops at the first failed quality gate. A full run stages the validated rows before publishing the table.*

### Regression check with real TLC files

An isolated rebuild using the November and December 2025 Parquet files produced **7,944,565 valid trips**. The November pickup partition retained **3,893,786 trips**, including 9 that arrived in the December file. These counts are for that two-file check.

## Gold · Prepare tables for analytics

The [Gold job](src/jobs/silver_to_gold.py) checks that Silver has rows before building dimensions and the fact table. The geospatial dimensions use `data/raw/taxi_zone_lookup.csv` directly and are skipped if the file is absent. The fact step projects Silver rows into `fact_taxi_trips` without joining dimensions or dropping duplicates. It derives a SHA-256 `trip_id` from vendor, pickup time, drop-off time, and pickup location.

| Tables | Purpose |
| --- | --- |
| `fact_taxi_trips` | Trip measures and lookup keys. The Delta table is partitioned by pickup `year_month`. |
| `dim_locations`, `dim_boroughs` | Taxi zones and their boroughs, from the lookup CSV |
| `dim_vendors`, `dim_payment_types`, `dim_rate_codes`, `dim_flags` | Static labels for codes |
| `dim_date`, `dim_time` | Calendar and hour-of-day attributes |

Gold Delta tables live under `data/gold/nyc_taxi_metrics/`. The fact write replaces the full table with the current Silver input. PostgreSQL is loaded separately via JDBC in overwrite mode. A JDBC error is logged and the Delta workflow can still succeed, so check the PostgreSQL load logs before relying on a Metabase refresh. [JDBC writer](src/utils/db_helpers.py)

**Date coverage.** `dim_date` has one row per distinct pickup date present in Silver. Dates with no trips in the current data have no row. Each full Gold run replaces the date dimension and fact table from the same Silver snapshot.

![Earlier Gold workflow illustrating dimension and fact tables and both storage destinations](images/task3.png)

*The current Gold job checks Silver before writing any dimensions.*

## Run locally

Use Python 3.10 and a Java installation compatible with Spark 3.5. Create a virtual environment from the repository root.

```bash
python -m venv .venv
```

Activate it in Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

On macOS or Linux:

```bash
source .venv/bin/activate
```

Install the dependencies with the active interpreter.

```bash
python -m pip install -r requirements.txt
```

On Windows, the Spark helper looks for Java through `JAVA_HOME`, a local JDK fallback, or `PATH`. If Hadoop reports missing native tools, check the Windows binaries in `data/hadoop/bin/`. Spark resolves the Delta and PostgreSQL JDBC JARs when it starts. [Spark configuration and path resolution](src/utils/spark_helpers.py)

| Command | What it runs |
| --- | --- |
| `python run_pipeline.py` | Download, full Silver rebuild, then Gold |
| `python run_pipeline.py --skip-download` | Full Silver rebuild and Gold using the existing raw files |
| `python src/jobs/bronze_to_silver.py` | Full Silver rebuild only |
| `python run_pipeline.py --test` | Run the usual download step, process the January source of the configured start year in Silver, then run Gold against the resulting Silver table. The runner attempts a download if the sample is missing. |
| `python src/ingestion/download_nyc_taxi.py --start-year 2025 --end-year 2025` | Download only the 2025 source files and the lookup if needed |

The local runner uses `.venv/Scripts/python.exe` when available and otherwise uses its current interpreter. `--test` uses the configured Lakehouse and PostgreSQL destinations. For checks with temporary tables, use the regression suite:

```bash
python -m unittest discover -s tests -v
```

## Run with Docker Compose

From the repository root, build the Airflow image, initialize its database and demo account, and start the services:

```bash
docker compose build
docker compose run --rm airflow-init
docker compose up -d airflow-webserver airflow-scheduler metabase
```

| Service | Where to connect |
| --- | --- |
| Airflow | [localhost:8080](http://localhost:8080). Sign in with the Compose demo account (`airflow` / `airflow`), then unpause or trigger `nyc_taxi_medallion_pipeline`. |
| Metabase | [localhost:3000](http://localhost:3000). In Metabase, connect to PostgreSQL at `postgres:5432` with database `airflow` and the Compose demo database credentials (`airflow` / `airflow`). |
| PostgreSQL | Use `localhost:5432` from the host. Inside Compose, services use `postgres:5432`. |

When running the Python jobs from the host and targeting the Compose database, set `database.host` to the host-accessible address in [pipeline_config.yaml](config/pipeline_config.yaml). The default `postgres` hostname is for Compose. Use `docker compose down` to stop the services. The bundled accounts are intended for local development.

## Metabase example

This dashboard screenshot is from an earlier run. It illustrates trip volumes by hour and weekday, revenue per mile by rate code, tipping by surcharge group, and zero-tip rates by trip duration. The values in the screenshot reflect that run's data.

![Historical Metabase screenshot with hourly trip volume, tipping and revenue charts](images/sample%20dashboard.png)

## Repository map

| Path | Contents |
| --- | --- |
| [config/](config/) | Source range, Lakehouse paths, Spark and database settings |
| [dags/](dags/) | Airflow orchestration |
| [src/ingestion/](src/ingestion/), [src/jobs/](src/jobs/), [src/utils/](src/utils/) | Downloader, transformations, quality checks and helpers |
| [notebooks/](notebooks/), [tests/](tests/) | Exploratory notebook and regression suite |
| [images/](images/) | Editable diagrams and the dashboard screenshot |
| `data/`, `logs/` | Local datasets and logs, excluded by [.gitignore](.gitignore) |

Maintained by [HungVi2907](https://github.com/HungVi2907).
