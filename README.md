# NYC Yellow Taxi Data Engineering Pipeline

This project loads monthly NYC Taxi & Limousine Commission (TLC) Yellow Taxi trip files into a Medallion pipeline. Python downloads the source files, PySpark validates and transforms trips, and Delta Lake stores the Silver and Gold tables. The Gold job also attempts to load PostgreSQL for Metabase.

```mermaid
%%{init: {"flowchart": {"curve": "linear", "rankSpacing": 30, "nodeSpacing": 25, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TB
    TLC(["NYC TLC CDN"])
    subgraph Bronze["1. Bronze · data/raw/"]
        Download["Python · Download source files"]
        Raw[("Trip Parquet")]
        Zones[("Taxi zone CSV")]
        Download --> Raw & Zones
    end
    subgraph SilverLayer["2. Silver · Clean and validate"]
        Clean["PySpark · Normalize and validate"]
        Silver[("Silver Delta")]
        Clean -->|"Valid and in scope"| Silver
    end
    Reject[("Quarantine Delta")]
    subgraph GoldLayer["3. Gold · Model for analytics"]
        Model["PySpark · Build fact and dimensions"]
        Gold[("Gold Delta")]
        Model --> Gold
    end
    subgraph Serving["4. BI serving"]
        PG[("PostgreSQL")]
        BI["Metabase"]
        PG -->|"SQL queries"| BI
    end

    TLC --> Download
    Raw --> Clean
    Clean -->|"Rejected rows"| Reject
    Silver --> Model
    Zones -.->|"Geographic lookup"| Model
    Model -->|"JDBC"| PG

    classDef default fill:#ffffff,stroke:#64748b,color:#1e293b
    classDef source fill:#eceff1,stroke:#607d8b,color:#263238,stroke-width:2px
    classDef quality fill:#ffebee,stroke:#c62828,color:#651b1b
    classDef quarantine fill:#fff3e0,stroke:#e65100,color:#733000
    classDef database fill:#efe5fd,stroke:#7c4dff,color:#3f2677
    classDef dashboard fill:#fce4ec,stroke:#c2185b,color:#72133a
    class TLC source
    class Clean quality
    class Reject quarantine
    class PG database
    class BI dashboard
    style Bronze fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#0a4164
    style SilverLayer fill:#e8f5e9,stroke:#388e3c,stroke-width:2px,color:#1e5024
    style GoldLayer fill:#fff8e1,stroke:#d49a00,stroke-width:2px,color:#624600
    style Serving fill:#faf5ff,stroke:#7c4dff,stroke-width:2px,color:#3f2677
```

## Stack and orchestration

| Component | Repository configuration |
| --- | --- |
| Batch processing | PySpark 3.5.3, Delta Lake 3.1.0 |
| Spark defaults | `local[2]`, `2048m` driver memory, 8 shuffle partitions, 8 default parallelism |
| Orchestration | Local Python runner or Apache Airflow 2.8.1 with `LocalExecutor` |
| Database and BI | PostgreSQL 13, PostgreSQL JDBC 42.6.0, Metabase (`metabase/metabase:latest`) |

The [Airflow DAG](dags/nyc_taxi_dag.py) runs monthly or on demand. It allows one active run, disables catchup, and runs the following tasks in order. Bronze → Silver has zero automatic retries. A failed Silver task blocks the downstream Gold task.

```text
download_nyc_taxi_data → bronze_to_silver_transform → silver_to_gold_load
```

## Bronze · Download the source files

The [downloader](src/ingestion/download_nyc_taxi.py) uses the NYC TLC CDN. It looks for all twelve months in each year of the inclusive range in [pipeline_config.yaml](config/pipeline_config.yaml), currently **2026 only**. Use `--start-year` and `--end-year` to override the download range when calling the downloader directly.

Bronze is `data/raw/`. It contains the original `yellow_tripdata_YYYY-MM.parquet` files and `taxi_zone_lookup.csv`. The download job fetches the lookup CSV if absent. It reuses local Parquet files whose header and footer contain `PAR1`, downloads through a temporary file in 128 KiB chunks, and logs failures before moving to the next month. The year range controls which files are requested, so available data depends on which monthly downloads succeeded.

```mermaid
%%{init: {"flowchart": {"curve": "linear", "rankSpacing": 28, "nodeSpacing": 24, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TB
    Start(["Start download job"])
    subgraph Lookup["Taxi zone lookup"]
        CSV{"CSV exists?"}
        FetchCSV["Try to fetch CSV"]
        CSV -->|"No"| FetchCSV
    end
    subgraph Months["Monthly trip files"]
        Scan["For each month in the year range"]
        Local{"Local Parquet passes<br/>the PAR1 check?"}
        Download["Stream to .tmp and rename<br/>after successful download"]
        Verify{"Download succeeded<br/>and PAR1 matches?"}
        Skip["Log failure and continue"]
        Raw[("Trip Parquet · data/raw/")]

        Scan --> Local
        Local -->|"Yes · reuse"| Raw
        Local -->|"No"| Download --> Verify
        Verify -->|"Yes · keep"| Raw
        Verify -->|"No · clean up"| Skip
    end

    Start --> CSV
    CSV -->|"Yes"| Scan
    FetchCSV --> Scan

    classDef default fill:#ffffff,stroke:#64748b,color:#1e293b
    classDef bronze fill:#e1f5fe,stroke:#0288d1,color:#0a4164,stroke-width:2px
    classDef decision fill:#ffebee,stroke:#c62828,color:#651b1b
    classDef warning fill:#fff3e0,stroke:#e65100,color:#733000
    class Start,Raw bronze
    class CSV,Local,Verify decision
    class Skip warning
    style Lookup fill:#f5f7f8,stroke:#607d8b,color:#263238
    style Months fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#0a4164
```

## Silver · Validate and reconcile trips

The [Silver job](src/jobs/bronze_to_silver.py) normalizes column names and types, and adds typed nulls for missing optional fields (`cbd_congestion_fee` and `request_source`). It compares the filename month with the pickup month and reports rows in the same month, an adjacent month, another month, or with no pickup timestamp. A trip with a different pickup month can enter Silver if it passes the quality rules and its pickup year is in scope.

The [quality rules](src/utils/data_quality.py) require vendor, pickup and drop-off timestamps, and pickup and drop-off location IDs. Trip distance and total amount must be positive, and drop-off must follow pickup. When present, rate codes must be in `1–6, 99` and payment types in `0–6`. Pickup timestamps must be on or after `2023-01-01 00:00:00` and before `2027-01-01 00:00:00`.

Rejected rows are appended to `data/lakehouse/quarantine/` with their reasons, source filename and timestamp. The job checks that **raw = valid + quarantined** and that each file has at least one valid row and a retention rate of at least **90%**. The quarantine table stores rejection history, so a rerun may append the same rejects again.

- **Full run.** Select monthly Parquet files from the configured source years, apply the quality rules, and retain valid trips whose pickup year falls in that range. Trips can cross source months within the range. Verify the staged count, replace the configured Silver table (`data/silver/nyc_taxi_2026/`) in one Delta commit, and verify the published count. After Silver has source provenance, a rebuild also fails if an already recorded source file is missing. Use a separate Silver path when narrowing the year range on an existing table.
- **Single file.** Use the filename as `source_file` and replace that source's rows with Delta `replaceWhere`. For an older Silver table without `source_file`, first rebuild with all historical raw files. Rows from different source files can share a pickup-month partition.
- **Output.** Silver is partitioned by `year_month` derived from pickup time. It also stores `trip_duration_seconds`, `hour_of_day`, `day_of_week` and `source_file`. A full rebuild needs temporary disk space next to the Silver directory.

```mermaid
%%{init: {"flowchart": {"curve": "linear", "rankSpacing": 28, "nodeSpacing": 24, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TB
    Input[("Selected raw Parquet")]
    Normalize["Normalize names and types<br/>Add missing optional columns"]
    subgraph Quality["Per-file quality gate"]
        Split{"Row passes rules?"}
        Valid["Count valid rows"]
        Quarantine[("Quarantine Delta<br/>Rejected rows and reasons")]
        Gate{"Counts reconcile<br/>and retention ≥ 90%?"}
        Split -->|"Yes"| Valid --> Gate
        Split -->|"No"| Quarantine --> Gate
    end
    Fail(["Fail Silver task"])
    subgraph Publish["Silver publication"]
        Scope["Keep configured pickup years"]
        Mode{"Write mode?"}
        Full["Stage, verify and overwrite"]
        Single["Replace rows for source_file"]
        Silver[("Silver Delta<br/>Partitioned by pickup month")]
        Scope --> Mode
        Mode -->|"Full run"| Full
        Mode -->|"Single file"| Single
        Full --> Silver
        Single --> Silver
    end

    Input --> Normalize --> Split
    Gate -->|"Pass"| Scope
    Gate -->|"Fail"| Fail

    classDef default fill:#ffffff,stroke:#64748b,color:#1e293b
    classDef bronze fill:#e1f5fe,stroke:#0288d1,color:#0a4164
    classDef quality fill:#ffebee,stroke:#c62828,color:#651b1b,stroke-width:2px
    classDef quarantine fill:#fff3e0,stroke:#e65100,color:#733000
    classDef silver fill:#e8f5e9,stroke:#388e3c,color:#1e5024,stroke-width:2px
    class Input bronze
    class Split,Gate,Fail quality
    class Quarantine quarantine
    class Mode,Silver silver
    style Quality fill:#fff5f5,stroke:#c62828,stroke-width:2px,color:#651b1b
    style Publish fill:#f0faf1,stroke:#388e3c,stroke-width:2px,color:#1e5024
```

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

```mermaid
%%{init: {"flowchart": {"curve": "linear", "rankSpacing": 28, "nodeSpacing": 24, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TB
    Silver[("Silver Delta")]
    Gate{"Silver has rows?"}
    Fail(["Fail Gold task"])
    Lookup[("Taxi zone CSV")]
    subgraph Model["Gold table construction"]
        Dimensions["Build dimensions for codes, dates and hours<br/>Add zone and borough if CSV exists"]
        Fact["Build fact_taxi_trips<br/>Hash trip ID and derive lookup keys"]
        Dimensions --> Fact
    end
    Write["Per-table outputs"]
    Delta[("Gold Delta")]
    Postgres[("PostgreSQL")]
    Metabase["Metabase"]

    Silver --> Gate
    Gate -->|"Yes"| Dimensions
    Gate -->|"No"| Fail
    Lookup -.-> Dimensions
    Dimensions & Fact --> Write
    Write -->|"Delta overwrite"| Delta
    Write -->|"JDBC attempt"| Postgres -->|"SQL queries"| Metabase

    classDef default fill:#ffffff,stroke:#64748b,color:#1e293b
    classDef bronze fill:#e1f5fe,stroke:#0288d1,color:#0a4164
    classDef silver fill:#e8f5e9,stroke:#388e3c,color:#1e5024
    classDef quality fill:#ffebee,stroke:#c62828,color:#651b1b,stroke-width:2px
    classDef gold fill:#fff8e1,stroke:#d49a00,color:#624600,stroke-width:2px
    classDef database fill:#efe5fd,stroke:#7c4dff,color:#3f2677
    classDef dashboard fill:#fce4ec,stroke:#c2185b,color:#72133a
    class Lookup bronze
    class Silver silver
    class Gate,Fail quality
    class Write,Delta gold
    class Postgres database
    class Metabase dashboard
    style Model fill:#fff8e1,stroke:#d49a00,stroke-width:2px,color:#624600
```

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
