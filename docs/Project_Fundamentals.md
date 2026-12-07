# NYC Yellow Taxi Pipeline — Tài liệu nền tảng

Pipeline xử lý dữ liệu chuyến đi Yellow Taxi theo lô. Mỗi lần chạy, hệ thống lấy các tệp tháng từ NYC Taxi & Limousine Commission (TLC), chuẩn hóa và kiểm định dữ liệu bằng PySpark, rồi tạo các bảng phân tích trên Delta Lake. Metabase đọc bản sao các bảng Gold mà pipeline nạp qua PostgreSQL.

Tài liệu mô tả mã nguồn tại commit `3e51e48` và cấu hình được rà soát ngày 07/12/2026. [README](../README.md) có hướng dẫn nhanh và ảnh dashboard. [Documentation.md](Documentation.md) ghi lại bối cảnh nghiệp vụ và thiết kế ban đầu.

## Mục lục

- [1. Kiến trúc tổng thể](#1-kiến-trúc-tổng-thể)
- [2. Điều phối pipeline](#2-điều-phối-pipeline)
- [3. Bronze — Dữ liệu nguồn](#3-bronze--dữ-liệu-nguồn)
- [4. Silver — Chuẩn hóa và kiểm định](#4-silver--chuẩn-hóa-và-kiểm-định)
- [5. Gold — Mô hình phân tích](#5-gold--mô-hình-phân-tích)
- [6. Cấu hình và cách chạy](#6-cấu-hình-và-cách-chạy)
- [7. Kiểm chứng và xử lý sự cố](#7-kiểm-chứng-và-xử-lý-sự-cố)
- [8. Bản đồ mã nguồn](#8-bản-đồ-mã-nguồn)

## 1. Kiến trúc tổng thể

```mermaid
%%{init: {"flowchart": {"curve": "linear", "rankSpacing": 30, "nodeSpacing": 25, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TB
    TLC(["NYC TLC CDN"])
    subgraph Bronze["1. Bronze · data/raw/"]
        Download["Python · Tải tệp"]
        Raw[("Parquet chuyến đi")]
        Zones[("CSV taxi zone")]
        Download --> Raw & Zones
    end
    subgraph SilverLayer["2. Silver · Chuẩn hóa và kiểm định"]
        Clean["PySpark · Chuẩn hóa và kiểm tra"]
        Silver[("Silver Delta")]
        Clean -->|"Qua kiểm định và đúng năm"| Silver
    end
    Reject[("Quarantine Delta")]
    subgraph GoldLayer["3. Gold · Mô hình phân tích"]
        Model["PySpark · Tạo fact và dimension"]
        Gold[("Gold Delta")]
        Model --> Gold
    end
    subgraph Serving["4. Phục vụ BI"]
        PG[("PostgreSQL")]
        BI["Metabase"]
        PG -->|"Truy vấn SQL"| BI
    end

    TLC --> Download
    Raw --> Clean
    Clean -->|"Dòng vi phạm quy tắc"| Reject
    Silver --> Model
    Zones -.->|"Danh mục địa lý"| Model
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

**Medallion** là cách tổ chức dữ liệu theo mức độ xử lý. Bronze giữ tệp gốc để có thể chạy lại. Silver giữ các chuyến đã chuẩn hóa, có thông tin tệp nguồn để truy vết. Gold tổ chức dữ liệu thành bảng chuyến đi và bảng danh mục để truy vấn theo ngày, giờ, địa điểm, đơn vị cung cấp dữ liệu, loại thanh toán hoặc mã cước. Quarantine giữ những dòng vi phạm quy tắc để điều tra.

Các job Spark đọc và ghi theo đường dẫn. Silver, Gold và quarantine dùng Delta Lake, với dữ liệu Parquet và nhật ký giao dịch `_delta_log`. PostgreSQL nhận dữ liệu từ cùng các DataFrame Gold qua JDBC. [Cấu hình pipeline](../config/pipeline_config.yaml) · [Khởi tạo Spark](../src/utils/spark_helpers.py) · [Ghi PostgreSQL](../src/utils/db_helpers.py)

## 2. Điều phối pipeline

```mermaid
%%{init: {"flowchart": {"curve": "linear", "rankSpacing": 30, "nodeSpacing": 24, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TB
    subgraph Trigger["Điểm khởi chạy"]
        Airflow(["Airflow · Lịch tháng hoặc chạy thủ công"])
        Local(["Python · run_pipeline.py"])
    end
    Download["Task 1 · Tải hoặc dùng lại raw"]
    Silver["Task 2 · Chuẩn hóa và ghi Silver"]
    Gate{"Silver thành công?"}
    Gold["Task 3 · Tạo các bảng Gold"]
    Failed(["Lượt chạy lỗi · Chặn task Gold"])

    Airflow --> Download
    Local --> Download
    Local -.->|"--skip-download"| Silver
    Download -->|"Tiến trình tải thành công"| Silver --> Gate
    Gate -->|"Có"| Gold
    Gate -->|"Không"| Failed

    classDef default fill:#ffffff,stroke:#64748b,color:#1e293b
    classDef bronze fill:#e1f5fe,stroke:#0288d1,color:#0a4164,stroke-width:2px
    classDef silver fill:#e8f5e9,stroke:#388e3c,color:#1e5024,stroke-width:2px
    classDef gold fill:#fff8e1,stroke:#d49a00,color:#624600,stroke-width:2px
    classDef quality fill:#ffebee,stroke:#c62828,color:#651b1b,stroke-width:2px
    class Download bronze
    class Silver silver
    class Gold gold
    class Gate,Failed quality
    style Trigger fill:#f5f7f8,stroke:#607d8b,stroke-dasharray:5 4,color:#263238
```

Airflow chạy DAG `nyc_taxi_medallion_pipeline` theo `@monthly` hoặc khi kích hoạt thủ công. `catchup=False` tắt việc tự bù các kỳ lịch cũ và `max_active_runs=1` giới hạn một lượt DAG đang chạy. Mỗi lượt mặc định vẫn quét và dựng lại Silver từ các tệp có sẵn trong dải năm cấu hình. Tháng của lịch Airflow và dải tháng của dữ liệu là hai thông tin độc lập.

| Task Airflow | Script | Số lần thử lại sau lần đầu |
| --- | --- | --- |
| `download_nyc_taxi_data` | `src/ingestion/download_nyc_taxi.py` | 2, chờ 5 phút |
| `bronze_to_silver_transform` | `src/jobs/bronze_to_silver.py` | 0 |
| `silver_to_gold_load` | `src/jobs/silver_to_gold.py` | 2, chờ 5 phút |

`run_pipeline.py` chạy cùng các script theo thứ tự và dừng nếu tiến trình con trả mã lỗi. Cờ `--skip-download` bỏ qua bước tải mặc định. `--test` chỉ chọn tệp tháng 1 cho bước Silver và vẫn chạy Gold trên toàn bộ bảng Silver hiện có sau cập nhật. Khi thiếu tệp mẫu, runner thử tải lại kể cả khi đã truyền `--skip-download`. [DAG Airflow](../dags/nyc_taxi_dag.py) · [Runner local](../run_pipeline.py)

## 3. Bronze — Dữ liệu nguồn

| Đầu vào | Nội dung | Đích thực tế |
| --- | --- | --- |
| `yellow_tripdata_YYYY-MM.parquet` | Một dòng ghi nhận một chuyến đi, gồm thời điểm và khu vực đón/trả, khoảng cách, giá cước, tiền tip, phụ phí và mã thanh toán | `data/raw/` |
| `taxi_zone_lookup.csv` | Danh mục ánh xạ `LocationID` sang borough, zone và service zone | `data/raw/taxi_zone_lookup.csv` |

Downloader dùng CDN TLC được khai báo trong script. Cấu hình hiện chọn **2026** và downloader thử cả 12 tháng của mỗi năm trong dải, tính cả hai đầu. Có thể truyền `--start-year` và `--end-year` khi gọi downloader trực tiếp. Hai tham số đó chỉ điều khiển lượt tải. Silver vẫn lấy dải năm từ YAML.

Downloader dùng lại tệp Parquet local có dấu `PAR1` ở đầu và cuối. Khi cần tải mới, nó đọc theo khối 128 KiB vào tệp `.tmp`, đổi tên và kiểm tra lại. Dấu `PAR1` giúp phát hiện tệp tải hỏng rõ ràng, còn Spark thực hiện việc đọc cấu trúc và nội dung khi chuyển sang Silver. Lỗi tải từng tháng được ghi log và downloader tiếp tục sang tháng khác. Vì vậy, task tải xanh vẫn cần đối chiếu với danh sách tệp đã có. Với CSV danh mục, downloader kiểm tra sự tồn tại của tệp và ghi trực tiếp vào đích khi tải. [Downloader](../src/ingestion/download_nyc_taxi.py) · [Cấu hình nguồn](../config/pipeline_config.yaml)

## 4. Silver — Chuẩn hóa và kiểm định

```mermaid
%%{init: {"flowchart": {"curve": "linear", "rankSpacing": 30, "nodeSpacing": 24, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TB
    Input[("Một tệp Parquet đã chọn")]
    Normalize["Chuẩn hóa tên và kiểu cột<br/>Thêm cột tùy chọn bị thiếu"]
    subgraph Quality["Kiểm định từng tệp"]
        Split{"Dòng đạt quy tắc?"}
        Valid["Đếm dòng hợp lệ<br/>trước bộ lọc năm"]
        Quarantine[("Quarantine Delta<br/>Dòng lỗi và lý do")]
        Gate{"Số dòng khớp<br/>và giữ lại ≥ 90%?"}
        Split -->|"Đạt"| Valid --> Gate
        Split -->|"Vi phạm"| Quarantine --> Gate
    end
    Stop(["Dừng job Silver"])
    subgraph Publish["Xuất bản Silver"]
        Scope["Lấy chuyến đúng năm đón<br/>và tính cột dẫn xuất"]
        Silver[("Silver Delta<br/>Phân vùng theo tháng đón")]
        Scope --> Silver
    end

    Input --> Normalize --> Split
    Gate -->|"Không"| Stop
    Gate -->|"Có"| Scope

    classDef default fill:#ffffff,stroke:#64748b,color:#1e293b
    classDef bronze fill:#e1f5fe,stroke:#0288d1,color:#0a4164,stroke-width:2px
    classDef quality fill:#ffebee,stroke:#c62828,color:#651b1b,stroke-width:2px
    classDef quarantine fill:#fff3e0,stroke:#e65100,color:#733000,stroke-width:2px
    class Input bronze
    class Split,Gate,Stop quality
    class Quarantine quarantine
    style Quality fill:#fff5f5,stroke:#c62828,stroke-width:2px,color:#651b1b
    style Publish fill:#e8f5e9,stroke:#388e3c,stroke-width:2px,color:#1e5024
```

Sơ đồ mô tả thứ tự ra quyết định. Khi thực thi, Spark tính số dòng hợp lệ và số dòng hợp lệ đúng năm trong cùng bước tổng hợp trước khi ghi quarantine và kiểm tra ngưỡng.

### 4.1 Hợp đồng dữ liệu

Spark chuẩn hóa các tên như `VendorID` → `vendorid` và `PULocationID` → `pulocationid`, rồi ép kiểu mã, thời điểm, số lượng và các khoản tiền. Nếu nguồn thiếu `cbd_congestion_fee` hoặc `request_source`, Spark bổ sung lần lượt `NULL` kiểu `double` và `NULL` kiểu `string`. Các cột mà bước ép kiểu tham chiếu vẫn cần tồn tại trong schema đầu vào.

| Nhóm quy tắc | Điều kiện để dòng được giữ |
| --- | --- |
| Trường bắt buộc | `vendorid`, hai thời điểm đón/trả và hai mã địa điểm đón/trả đều có giá trị |
| Khoảng cách và tổng tiền | `trip_distance > 0` và `total_amount > 0` |
| Mã cước | `ratecodeid` thuộc `1–6, 99` hoặc là `NULL` |
| Mã thanh toán | `payment_type` thuộc `0–6` hoặc là `NULL` |
| Thứ tự thời gian | Thời điểm trả sau thời điểm đón |
| Khoảng thời gian đón | Từ `2023-01-01 00:00:00` đến trước `2027-01-01 00:00:00` |

Mỗi tệp phải có ít nhất một dòng hợp lệ và tỷ lệ `valid / raw ≥ 90%`. Job đối soát `raw = valid + quarantine` theo tệp. Tỷ lệ này tính trước bộ lọc năm đón, nên một dòng qua kiểm định nhưng nằm ngoài dải năm cấu hình được đếm là hợp lệ và bị loại khỏi Silver. Quarantine ghi thêm từng lượt với `quarantine_reason`, `quarantine_source_file`, `quarantine_timestamp` và phân vùng `quarantine_year_month` (`unknown` nếu thiếu ngày đón). Chạy lại có thể ghi thêm các lỗi đã xuất hiện ở lượt trước. [Job Bronze → Silver](../src/jobs/bronze_to_silver.py) · [Quy tắc chất lượng](../src/utils/data_quality.py)

### 4.2 Tháng nguồn, tháng đón và cách cập nhật

**Tên tệp cho biết lô nguồn.** `source_file` lưu tên tệp đó. **Tháng đón cho biết phân vùng dữ liệu.** `year_month` lấy từ `tpep_pickup_datetime`. Job báo cáo số chuyến đón cùng tháng, tháng liền kề, tháng khác hoặc thiếu thời điểm đón. Một chuyến lệch tháng vẫn có thể vào Silver nếu qua kiểm định và có năm đón trong phạm vi.

Ví dụ trong workspace khi rà soát, thống kê tệp ghi trong `_delta_log` cho thấy phân vùng Silver `2026-10` có 19 dòng, tất cả đến từ `yellow_tripdata_2026-09.parquet`. Vì vậy, thấy phân vùng tháng 10 chỉ xác nhận đã có chuyến được ghi nhận với thời điểm đón trong tháng đó.

| Chế độ | Hành vi khi ghi Silver |
| --- | --- |
| Dựng lại toàn bộ | Chọn các tệp `yellow_tripdata_YYYY-MM.parquet` thuộc dải năm. Kiểm tra danh sách tệp đã ghi nhận trong Silver cũ nếu có cột `source_file`. Ghi dữ liệu đạt chuẩn vào Parquet tạm, kiểm số dòng, ghi đè toàn bộ bảng Silver bằng một commit Delta rồi đọc lại để đối soát. Thư mục tạm nằm cạnh Silver. |
| `--input-file` | Thay các dòng thuộc đúng `source_file` bằng Delta `replaceWhere`, kể cả khi dữ liệu của tệp trải qua nhiều tháng. Các dòng từ tệp khác trong cùng partition được giữ lại. Nếu bảng cũ chưa có `source_file`, job yêu cầu dựng lại toàn bộ trước. |

Silver bổ sung `trip_duration_seconds` (chênh lệch thời điểm trả và đón tính theo giây), `hour_of_day` (0–23), `day_of_week` theo Spark (1 là Chủ nhật, 7 là Thứ bảy), `year_month` và `source_file`. [Chuẩn hóa và cập nhật Silver](../src/jobs/bronze_to_silver.py)

## 5. Gold — Mô hình phân tích

Job Gold kiểm tra Silver tồn tại và có dòng, sau đó lần lượt tạo danh mục mã, danh mục địa lý nếu có CSV, danh mục ngày/giờ và bảng fact. Grain của `fact_taxi_trips` là **một dòng trên mỗi dòng Silver**. Job tạo `trip_id` bằng SHA-256 từ mã nhà cung cấp, thời điểm đón, thời điểm trả và mã địa điểm đón. Các dòng trùng bộ giá trị đầu vào có cùng `trip_id` và vẫn xuất hiện trong fact.

```mermaid
%%{init: {"flowchart": {"curve": "linear", "rankSpacing": 40, "nodeSpacing": 24, "subGraphTitleMargin": {"top": 6, "bottom": 16}}}}%%
flowchart TB
    subgraph Time["Thời gian đón"]
        Date["dim_date"]
        Hour["dim_time"]
    end
    subgraph Geography["Địa lý"]
        Boroughs["dim_boroughs"]
        Locations["dim_locations"]
        Boroughs -.-|"borough_id"| Locations
    end
    Fact[("fact_taxi_trips<br/>Một dòng trên mỗi dòng Silver")]
    subgraph Codes["Danh mục mã"]
        Vendor["dim_vendors"]
        Payment["dim_payment_types"]
        Rate["dim_rate_codes"]
        Flags["dim_flags"]
    end

    Date -.-|"pickup_date_key"| Fact
    Hour -.-|"pickup_hour_key"| Fact
    Locations -.-|"pickup_location_id<br/>dropoff_location_id"| Fact
    Fact -.-|"vendor_id"| Vendor
    Fact -.-|"payment_type_id"| Payment
    Fact -.-|"rate_code_id"| Rate
    Fact -.-|"store_and_fwd_flag"| Flags

    classDef dimension fill:#fffdf6,stroke:#c68f08,color:#624600
    classDef fact fill:#fff0b3,stroke:#a87200,color:#543a00,stroke-width:2px
    class Date,Hour,Boroughs,Locations,Vendor,Payment,Rate,Flags dimension
    class Fact fact
    style Time fill:#fff8e1,stroke:#d49a00,color:#624600
    style Geography fill:#fff8e1,stroke:#d49a00,color:#624600
    style Codes fill:#fff8e1,stroke:#d49a00,color:#624600
```

Sơ đồ thể hiện các khóa dùng khi truy vấn. Fact được tạo trực tiếp từ Silver. Pipeline chưa khai báo ràng buộc khóa ngoại ở các đích ghi.

| Bảng Gold | Grain và cách dùng |
| --- | --- |
| `fact_taxi_trips` | Một dòng Silver, gồm các mã tra cứu, số hành khách, số dặm, số giây, cước, tip, phí và tổng tiền. Delta phân vùng theo tháng đón `year_month`. |
| `dim_locations` | Danh mục zone từ CSV. `location_id` đi với cả `pickup_location_id` và `dropoff_location_id` qua hai vai trò đón/trả. |
| `dim_boroughs` | Một dòng mỗi tên borough có trong CSV. Nối với `dim_locations.borough_id`. Job dùng `-1` khi zone thiếu mã borough. |
| `dim_date` | Một dòng mỗi ngày đón thực sự có trong Silver, khóa `date_key` dạng số `yyyyMMdd`. Có thuộc tính ngày, tháng, quý, thứ và cuối tuần. |
| `dim_time` | 24 dòng, khóa `hour_key` từ 0 đến 23. Nhóm Morning (06–11), Afternoon (12–16), Evening (17–20) và Night (21–05). |
| `dim_vendors`, `dim_payment_types`, `dim_rate_codes`, `dim_flags` | Danh mục tĩnh. Fact nối cờ chuyển tiếp qua `dim_flags.flag_key`. Các bảng mã còn lại nối qua cột cùng tên với fact. |

Khi đếm chuyến theo danh mục, dùng `LEFT JOIN` để giữ chuyến thiếu nhãn. Ví dụ, Silver chấp nhận `payment_type = 0` và `ratecodeid = 99`, trong khi hai danh mục Gold tương ứng có nhãn cho mã 1–6. `cbd_congestion_fee`, `request_source` và `source_file` chỉ có ở Silver trong hai tầng phân tích này. Truy vấn Silver khi cần riêng phí CBD, kênh yêu cầu hoặc tệp nguồn. [Job Silver → Gold](../src/jobs/silver_to_gold.py)

Mỗi lượt Gold ghi đè từng bảng Delta. Fact dùng `partitionOverwriteMode=static` để ghi đè toàn bộ bảng từ Silver. JDBC cũng ghi đè theo từng bảng và lỗi JDBC được log. Do các lần ghi độc lập, một lượt Gold có thể báo thành công dù PostgreSQL thiếu bảng hoặc các bảng BI phản ánh những lượt khác nhau. Nếu CSV danh mục vắng mặt, nhánh địa lý được bỏ qua và các bảng địa lý từ lượt trước, nếu có, vẫn có thể xuất hiện khi truy vấn. [Ghi Gold](../src/jobs/silver_to_gold.py) · [Ghi JDBC](../src/utils/db_helpers.py)

Ví dụ câu hỏi mà Gold hỗ trợ là số chuyến theo giờ hoặc zone, mức cước ghi nhận trên mỗi dặm theo rate code và tỷ lệ dòng có `tip_amount = 0`. Khi diễn giải, dùng **số chuyến ghi nhận** cho nhu cầu quan sát được và **tổng tiền ghi nhận** cho `total_amount`. Dữ liệu hiện có thiếu định danh xe, chi phí vận hành, yêu cầu đặt xe chưa phục vụ và cờ ngày lễ để trả lời trực tiếp các câu hỏi về xe rỗng, biên lợi nhuận, thiếu xe hoặc hiệu ứng ngày lễ. [Ảnh dashboard minh họa](../images/sample%20dashboard.png)

## 6. Cấu hình và cách chạy

| Thiết lập | Giá trị hoặc hành vi hiện tại |
| --- | --- |
| Năm nguồn và năm đón | `source.default_start_year` và `source.default_end_year` đều là `2026`. Khoảng thời gian kiểm định Silver được đặt riêng trong `data_quality.py`. |
| Vị trí bảng | Silver `data/silver/nyc_taxi_2026/`, Gold `data/gold/nyc_taxi_metrics/`, quarantine `data/lakehouse/quarantine/`. Helper ưu tiên `lakehouse.local_fallback` cho Silver và Gold. Ingestion và Silver đọc raw ở `data/raw/`. |
| Cấu hình nguồn khác | YAML có `source.azure_blob_url` và `lakehouse.bronze_path`. Đường chạy mặc định lấy raw từ CDN TLC và ghi vào `data/raw/`. |
| Spark | PySpark 3.5.3, Delta Lake 3.1.0, `local[2]`, driver memory `2048m`, 8 shuffle partitions và default parallelism 8. Spark lấy JAR Delta và JDBC PostgreSQL 42.6.0 khi khởi tạo nếu cache chưa có. YAML để Spark dùng múi giờ phiên mặc định cho việc tính ngày và giờ. |
| PostgreSQL | Database mẫu `airflow`. Compose dùng `postgres:5432`. Python chạy trên host có thể dùng `localhost:5432` sau khi chỉnh `database.host`. |

[YAML pipeline](../config/pipeline_config.yaml) · [Dependency Python](../requirements.txt) · [Helper Java, Spark và đường dẫn](../src/utils/spark_helpers.py)

### 6.1 Chạy trực tiếp trên Windows

Chạy từ thư mục gốc với Python 3.10 và Java tương thích với Spark. Nếu đã có `.venv`, có thể dùng lại môi trường đó.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe run_pipeline.py
```

| Lệnh sau khi kích hoạt môi trường Python | Khi nào dùng |
| --- | --- |
| `python run_pipeline.py --skip-download` | Dựng lại Silver và Gold từ raw đã có |
| `python src/ingestion/download_nyc_taxi.py --start-year 2026 --end-year 2026` | Chỉ chạy bước tải |
| `python src/jobs/bronze_to_silver.py` | Chỉ dựng lại Silver |
| `python src/jobs/bronze_to_silver.py --input-file data/raw/yellow_tripdata_2026-01.parquet` | Cập nhật các dòng Silver của tệp tháng 1 |
| `python src/jobs/silver_to_gold.py` | Làm mới các bảng Gold từ Silver hiện có |
| `python -m unittest discover -s tests -v` | Chạy bộ kiểm thử với dữ liệu mẫu và bảng Delta tạm |

Khi đổi năm xử lý sang phạm vi hẹp hơn, đặt đường dẫn Silver riêng nếu bảng hiện có ghi nhận tệp nằm ngoài phạm vi mới. Nếu muốn giữ các bộ bảng phân tích độc lập theo phạm vi, cấu hình thêm đích Gold và database riêng. [Runner local](../run_pipeline.py) · [Cấu hình đường dẫn](../config/pipeline_config.yaml)

### 6.2 Chạy với Docker Compose và Airflow

```powershell
docker compose build
docker compose run --rm airflow-init
docker compose up -d airflow-webserver airflow-scheduler metabase
```

Compose dùng Airflow 2.8.1 với `LocalExecutor`, PostgreSQL 13 và image `metabase/metabase:latest`. Các thư mục `dags/`, `src/`, `config/`, `data/` và `logs/` được mount dưới `/opt/airflow`. PostgreSQL dùng volume `postgres-db-volume` và cùng database mẫu `airflow` cho metadata Airflow và bảng phục vụ BI.

Mở Airflow tại `http://localhost:8080`, đăng nhập bằng tài khoản demo trong Compose, rồi bật hoặc trigger DAG. Mở Metabase tại `http://localhost:3000` và thêm nguồn dữ liệu PostgreSQL với host `postgres`, port `5432`, database `airflow` và tài khoản demo trong Compose. [Dockerfile](../Dockerfile) · [Compose và tài khoản demo](../docker-compose.yaml)

## 7. Kiểm chứng và xử lý sự cố

| Dấu hiệu | Kiểm tra |
| --- | --- |
| Task tải thành công nhưng thiếu tháng | Đối chiếu log HTTP với các tệp `yellow_tripdata_YYYY-MM.parquet` trong `data/raw/`. Kiểm tra riêng dữ liệu theo tháng đón bằng `year_month` trong Silver. |
| Silver không tìm thấy đầu vào | Đối chiếu tên tệp, dải năm YAML và đường mount `data/raw` khi chạy trong Compose. |
| Silver báo `DATA QUALITY FAILED` | Đọc số raw, valid, quarantine và retention theo từng tệp. Lọc quarantine bằng `quarantine_source_file` rồi nhóm theo `quarantine_reason`. |
| Silver báo `Raw files missing from Silver rebuild` | So danh sách tệp trong log với raw hiện có. Khôi phục tệp thiếu hoặc dùng bảng đích riêng nếu chủ đích đổi phạm vi. |
| Gold báo Silver trống | Kiểm đường dẫn Silver và số dòng hợp lệ còn trong dải năm đón sau lọc. Một tệp có thể qua ngưỡng chất lượng nhưng có 0 dòng đúng năm. |
| Delta đã mới nhưng Metabase còn dữ liệu cũ | Tìm log `Successfully wrote table` hoặc `Failed to write table` theo bảng. Kiểm kết nối PostgreSQL, sự tồn tại của bảng và đối chiếu số dòng fact với Gold Delta. |
| Spark lỗi lúc khởi tạo trên Windows | Kiểm `JAVA_HOME`, `java` trong PATH, cache JAR và công cụ Hadoop ở `data/hadoop/bin/`. Kiểm dung lượng đĩa trống cạnh bảng Silver khi dựng lại toàn bộ. |

**Đối chiếu workspace ngày 07/12/2026.** Có CSV danh mục và 33 tệp tháng qua kiểm tra `PAR1` (12 tệp của 2024, 12 tệp của 2025 và 9 tệp từ tháng 1 đến tháng 9/2026). Commit Delta local được đọc tại thời điểm rà soát ghi nhận **31.910.103** dòng đầu ra cho cả Silver và fact Gold, cùng **279** dòng `dim_date`. Các số này lấy từ metadata bảng local. Khi kiểm tra độ phủ thực tế, dùng `source_file` cho tệp đã nạp và `year_month` cho tháng đón đã quan sát.

**Phạm vi kiểm thử.** Suite hiện có kiểm tra dải năm và tham số tải, phát hiện Java, chọn tệp đúng năm, schema cũ/mới, kiểm định dữ liệu, giao tháng, cập nhật theo tệp, dựng lại Silver bằng một commit và lịch Gold theo ngày đón. Test Gold mock phần JDBC. Kiểm chứng PostgreSQL và Metabase thực tế dựa vào log tải và truy vấn các bảng đích. [Các bài kiểm tra dải năm](../tests/test_download_nyc_taxi.py) · [Spark helper](../tests/test_spark_helpers.py) · [Hồi quy Silver và Gold](../tests/test_schema_evolution.py)

## 8. Bản đồ mã nguồn

| Tệp hoặc thư mục | Đọc để hiểu |
| --- | --- |
| [`run_pipeline.py`](../run_pipeline.py), [`dags/nyc_taxi_dag.py`](../dags/nyc_taxi_dag.py) | Hai điểm vào pipeline và cách truyền trạng thái lỗi |
| [`src/ingestion/download_nyc_taxi.py`](../src/ingestion/download_nyc_taxi.py) | Nguồn, dải năm, kiểm tra Parquet và vòng lặp tải |
| [`src/jobs/bronze_to_silver.py`](../src/jobs/bronze_to_silver.py), [`src/utils/data_quality.py`](../src/utils/data_quality.py) | Chuẩn hóa, kiểm định, quarantine, ghi lại theo nguồn hoặc dựng lại toàn bảng |
| [`src/jobs/silver_to_gold.py`](../src/jobs/silver_to_gold.py), [`src/utils/db_helpers.py`](../src/utils/db_helpers.py) | Mô hình phân tích và việc nạp từng bảng sang PostgreSQL |
| [`src/utils/spark_helpers.py`](../src/utils/spark_helpers.py), [`config/pipeline_config.yaml`](../config/pipeline_config.yaml) | Khởi tạo Spark, Java, tham số chạy và đường dẫn bảng |
| [`notebooks/01_data_exploration.ipynb`](../notebooks/01_data_exploration.ipynb), [`src/check_data.py`](../src/check_data.py) | Công cụ khám phá và chẩn đoán ad hoc. Notebook có đường dẫn Windows cố định với pandas. Script chẩn đoán tham chiếu tệp tháng 1/2025 trong môi trường Airflow. |
| [`tests/`](../tests/), [`images/`](../images/) | Kiểm thử hồi quy, sơ đồ và ảnh dashboard tham khảo |
| `data/`, `logs/`, `scratch/` | Dữ liệu và kết quả chạy trên máy, log, script thử nghiệm. Git bỏ qua các thư mục này theo [`.gitignore`](../.gitignore). |
