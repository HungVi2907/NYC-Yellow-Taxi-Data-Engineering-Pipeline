# CHƯƠNG 1: DATASET
## 1. Dataset là gì và Nguồn từ đâu?
### A. Khái niệm và Định nghĩa Dataset
Bộ dữ liệu được lựa chọn cho dự án là **NYC TLC Trip Record Data** (Dữ liệu ghi chép các chuyến đi của Ủy ban Taxi và Limousine Thành phố New York). Trong phạm vi dự án này, hệ thống tập trung khai thác chuyên sâu vào phân khúc **Yellow Taxi** (Taxi màu vàng truyền thống).
Về mặt bản chất, đây là tập dữ liệu tích hợp giữa **Telematics Data** (Dữ liệu viễn thông/định vị) và **Transaction Data** (Dữ liệu giao dịch tài chính). Mỗi bản ghi (mỗi dòng) trong tập dữ liệu đại diện cho hành trình chi tiết của một chuyến đi hoàn chỉnh được hệ thống định vị và đồng hồ tính tiền trên xe tự động ghi lại.
### B. Nguồn gốc dữ liệu (Data Origin)
- **Cơ quan chủ quản:** Toàn bộ dữ liệu được thu thập và quản lý chính thức bởi Ủy ban Taxi và Limousine Thành phố New York (TLC) — một cơ quan thuộc chính phủ Hoa Kỳ.
- **Môi trường lưu trữ gốc:** Dữ liệu gốc được TLC công khai trên cổng thông tin của chính phủ New York dưới dạng các tệp tin lưu trữ theo từng tháng.
- **Môi trường lưu trữ phân phối (Cloud Mirror):** Để phục vụ các bài toán phân tích dữ liệu lớn trên nền tảng đám mây, **Microsoft Azure** đã đồng bộ toàn bộ kho dữ liệu này về hệ thống lưu trữ tập trung của họ, đặt tên là **Azure Open Datasets**.
### C. Cách thức tiếp cận (Phương pháp Tải trực tiếp qua Cloudfront CDN chính thức của NYC TLC)
- **Cơ chế:** Tải trực tiếp các tệp tin dạng Parquet thô từ máy chủ phân phối Cloudfront CDN chính thức của Ủy ban TLC NYC thông qua script Python tự động hóa ([download_nyc_taxi.py](file:///d:/Data%20engineer/Project_01/src/ingestion/download_nyc_taxi.py)).
- **Địa chỉ CDN gốc:**
  ```plaintext
  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet
  ```
- **Quy trình thực hiện:**
  - Khởi chạy script [download_nyc_taxi.py](file:///d:/Data%20engineer/Project_01/src/ingestion/download_nyc_taxi.py) để quét và tải các tệp Parquet của từng tháng trong các năm đích (2024, 2025).
  - Lưu trữ trực tiếp các tệp Parquet nguyên bản vào thư mục dự án cục bộ (`data/raw/`) làm tầng dữ liệu Staging thô trước khi nạp vào Lakehouse (Tầng Bronze).
  - Cơ chế script tích hợp tính năng tự động kiểm tra Parquet Magic Bytes (`b"PAR1"`), phát hiện file trùng lặp và khôi phục tiến trình khi mất kết nối, giúp tiết kiệm tối đa thời gian và dung lượng đường truyền.
---
## 2. Business requirements
3 nhóm Insight cốt lõi chi phối toàn bộ hoạt động vận hành của hãng taxi:
- **Insight về Khách hàng và Hành vi (Customer Behavior):** Thông qua `passenger_count`, `payment_type` và khoản tiền `tip_amount`, hệ thống phân tích chân dung khách hàng đi cá nhân hay nhóm, xu hướng tip theo hình thức thanh toán, và khoảng cách chuyến đi (`trip_distance`) trung bình.
- **Insight về Không gian và Điểm nóng (Geospatial Hotspots):** Sự kết hợp giữa `PULocationID` (Điểm đón) và `DOLocationID` (Điểm trả) tạo ra bức tranh luân chuyển dòng người, xác định các điểm nóng hút khách theo khung giờ và các luồng di chuyển trọng điểm (như sân bay JFK/LaGuardia về các quận nội/ngoại thành).
- **Insight về Cấu trúc Chi phí & Biên lợi nhuận (Financial & Cost Structure):** Phân rã `total_amount` thành `fare_amount` (cước gốc) và hàng loạt các khoản phụ phí (`tolls_amount`, `congestion_surcharge`, `mta_tax`, `airport_fee`) để đánh giá chi phí vận hành và biên lợi nhuận thực tế.
### 1. Các Business Requirements (Yêu cầu nghiệp vụ)
#### Requirement 1: Tối ưu hóa Chiến lược Giá và Phân tích Doanh thu (Pricing & Revenue Analysis)
- _Câu hỏi 1.1:_ Doanh thu trung bình trên mỗi dặm chạy (Revenue per mile) là bao nhiêu? Có sự chênh lệch giữa các `RatecodeID` (Mã cước: nội đô vs sân bay) không?
- _Câu hỏi 1.2:_ Phí kẹt xe (`congestion_surcharge`) tác động thế nào đến quyết định Tip của khách hàng? Khi bị tính phí kẹt xe, tỷ lệ tiền Tip trên tổng hóa đơn có giảm đi không?
- _Câu hỏi 1.3:_ Đâu là khung giờ "vàng" mang lại biên lợi nhuận cao nhất trong tuần dựa trên `tpep_pickup_datetime` và `fare_amount`?
#### Requirement 2: Dự báo và Điều phối Vận hành (Demand Forecasting & Dispatch Optimization)
- _Câu hỏi 2.1:_ Top 5 khu vực (`PULocationID`) nào luôn xảy ra tình trạng thiếu xe vào khung giờ 7:00 - 9:00 sáng Thứ Hai?
- _Câu hỏi 2.2:_ Với các điểm trả khách (`DOLocationID`) nằm ở vùng ven, tỷ lệ xe chạy rỗng quay về trung tâm mất bao lâu (dựa vào thời gian giữa các chuyến đi tiếp theo của cùng một `VendorID`)?
- _Câu hỏi 2.3:_ Yếu tố thời gian (Lễ/Tết/Cuối tuần) làm thay đổi nhu cầu di chuyển tại các khu vực giải trí/thương mại như thế nào?
#### Requirement 3: Đánh giá Chất lượng Dịch vụ và Đối tác (Service Quality & Vendor Evaluation)
- _Câu hỏi 3.1:_ `VendorID` nào có vận tốc di chuyển trung bình nhanh hơn (tính bằng `trip_distance` / (`tpep_dropoff_datetime` - `tpep_pickup_datetime`))?
- _Câu hỏi 3.2:_ Tỷ lệ chuyến đi bị ghi nhận lỗi kết nối (thể hiện qua cờ `store_and_fwd_flag` = 'Y') tập trung ở Vendor nào và ở khu vực nào (vùng phủ sóng yếu)?
- _Câu hỏi 3.3:_ Tỷ lệ các chuyến đi có `tip_amount` = 0 là bao nhiêu? Nó có tương quan với các chuyến đi có thời gian kéo dài bất thường do kẹt xe không?
---
## 3. Phân tích Dữ liệu (Data Characteristics)
### 1. Đặc điểm Dữ liệu (Data Profile & Characteristics)
- **Dữ liệu sự kiện biến động (Fact/Transaction Data):** Các tệp `yellow_tripdata_YYYY-MM.parquet` định dạng lưu trữ dạng cột (columnar storage), nén Snappy, nạp theo mẻ (**Batch Ingestion**) theo từng tháng.
- **Dữ liệu danh mục cố định (Lookup/Dimension Data):** Tệp `taxi_zone_lookup.csv` chứa thông tin mã hóa 265 vùng Taxi Zone tại New York, nạp làm giàu dữ liệu (**Data Enrichment**).
### 2. Quy mô và Khối lượng Dữ liệu (Data Volume Assessment)
- **Dữ liệu hành trình (Yellow Taxi):** 24 tệp Parquet (2024–2025), quy mô ước tính từ **65,000,000 đến 80,000,000 dòng**.
- **Dữ liệu phân vùng (Taxi Zone Lookup):** 1 tệp CSV (265 dòng). Sử dụng cơ chế **Broadcast Hash Join** trong PySpark để tối ưu hiệu năng loại bỏ Data Shuffling trên mạng phân tán.
### 3. Bản đồ Ánh xạ Dữ liệu với Yêu cầu Nghiệp vụ & Data Quality Rules
|**Mã Yêu Cầu**|**Câu hỏi DA**|**Các trường dữ liệu cốt lõi từ Parquet**|**Trường dữ liệu bổ sung từ taxi_zone_lookup.csv**|**Lưu ý kỹ thuật & Data Quality Rules**|
|---|---|---|---|---|
|**REQ 1: Doanh thu & Giá**|**CH 1.1:** Doanh thu/dặm & RatecodeID|`fare_amount`, `total_amount`, `trip_distance`, `ratecodeid`|_Không cần_|Kiểm tra Data Quality: `trip_distance > 0`, `total_amount > 0`. `ratecodeid` ∈ [1, 2, 3, 4, 5, 6]. Bản ghi vi phạm đẩy vào Quarantine.|
||**CH 1.2:** Phí kẹt xe & Tiền Tip|`congestion_surcharge`, `tip_amount`, `total_amount`|_Không cần_|Chỉ phân tích tiền Tip khi `payment_type = 1` (Thẻ tín dụng). Null check cho `payment_type`.|
||**CH 1.3:** Khung giờ vàng kiếm tiền|`tpep_pickup_datetime`, `fare_amount`|_Không cần_|Trích xuất các trường phái sinh: `hour_of_day`, `day_of_week`, `year_month`. Kiểm tra ngày đón ∈ [2023, 2026].|
|**REQ 2: Dự báo & Vận hành**|**CH 2.1:** Điểm nóng thiếu xe sáng T2|`pulocationid`, `tpep_pickup_datetime`|`borough_name`, `zone_name` tại điểm đón.|Sử dụng `pulocationid` JOIN với `dim_locations` / `dim_boroughs`. Null check cho `pulocationid`.|
||**CH 2.2:** Xe rỗng quay đầu ở ngoại ô|`vendorid`, `dolocationid`, `pulocationid`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`|`borough_name`, `zone_name` tại điểm đón và trả.|Kiểm tra temporal logic: `tpep_dropoff_datetime > tpep_pickup_datetime`. Bản ghi lỗi đẩy vào Quarantine.|
||**CH 2.3:** Biến động ngày Lễ/Tết|`tpep_pickup_datetime`, `pulocationid`|`zone_name`, `service_zone`|Ánh xạ với bảng lịch `dim_date` để xác định ngày Lễ/Tết/Cuối tuần.|
|**REQ 3: Đánh giá Đối tác**|**CH 3.1:** Tốc độ di chuyển của các Vendor|`vendorid`, `trip_distance`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`|_Không cần_|Tính toán trường phái sinh `trip_duration_seconds`. Ngưỡng retention rate toàn batch $\ge 90\%$.|
||**CH 3.2:** Lỗi kết nối thiết bị|`vendorid`, `pulocationid`, `store_and_fwd_flag`|`borough_name`, `zone_name` tại điểm đón.|Khoanh vùng khu vực có tỷ lệ cờ `store_and_fwd_flag = 'Y'` cao.|
||**CH 3.3:** Cuốc xe không có Tip|`tip_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`|_Không cần_|Xử lý dữ liệu mất cân bằng (Imbalanced data) khi phân tích.|
### 4. Mô hình hóa Dữ liệu (Snowflake Schema)
- **Bảng Sự Kiện (`fact_taxi_trips`):** Lưu trữ các chỉ số đo lường (`fare_amount`, `tip_amount`, `trip_distance`, `trip_duration_seconds`,...) kèm các khóa ngoại Role-Playing (`pickup_location_id`, `dropoff_location_id`, `pickup_date_key`, `pickup_hour_key`, `vendor_id`, `rate_code_id`, `payment_type_id`).
- **Các Bảng Chiều:**
  - `dim_locations`: Mã vùng, tên vùng, service zone, `borough_id` (FK).
  - `dim_boroughs`: Mã quận, tên quận (Manhattan, Brooklyn, Queens, Bronx, Staten Island, EWR).
  - `dim_vendors`: Nhà cung cấp thiết bị (1 = Creative Mobile Technologies, 2 = VeriFone).
  - `dim_payment_types`: Hình thức thanh toán (1 = Credit card, 2 = Cash, 3 = No charge,...).
  - `dim_rate_codes`: Mã giá cước (1 = Standard, 2 = JFK, 3 = Newark,...).
  - `dim_flags`: Trạng thái cờ lưu/chuyển tiếp (`Y`, `N`).
  - `dim_date`: Bảng lịch (date_key, date, year, month, quarter, day_of_week, day_name, is_weekend).
  - `dim_time`: Bảng giờ (hour_key, hour, time_of_day).
---
# CHƯƠNG 2: THIẾT KẾ HỆ THỐNG
## 1. Kiến trúc Xử lý Dữ liệu: EtLT (Medallion) & Data Quality Gate
Dự án NYC Taxi lựa chọn kiến trúc **EtLT (Medallion Architecture — Bronze/Silver/Gold)** làm kiến trúc xương sống, kết hợp với bộ kiểm định **Data Quality & Validation Gate** nâng cao để ngăn chặn sự cố **Silent Failure (Lỗi tàng hình)**:
- **Tầng Bronze (Raw Zone):** Lưu trữ nguyên bản các file Parquet tải từ CDN và file CSV zone lookup tại `data/raw/` (hoặc `data/bronze/`). Đóng vai trò "Single Source of Truth", đảm bảo tính tự khôi phục (Self-healing) và khả năng Re-run/Backfill mọi lúc.
- **Data Quality Gate & Quarantine Pattern ([data_quality.py](file:///d:/Data%20engineer/Project_01/src/utils/data_quality.py)):**
  - **Rule Engine:** Đánh giá từng bản ghi theo các luật: Null Check trên các cột khóa, Domain Check (`ratecodeid`, `payment_type`), Positive Check (`trip_distance > 0`, `total_amount > 0`), Temporal Logic (`dropoff > pickup`), và Datetime Range Check (`2023-01-01` đến `2026-12-31`).
  - **Quarantine Branch:** Các dòng không đạt chuẩn **không bị xóa bỏ âm thầm** mà được tự động phân tách, đánh dấu cột `quarantine_reason` (ghi rõ các luật bị vi phạm) và lưu trữ vào Delta table tại `data/lakehouse/quarantine/` để phục vụ audit/truy vết.
  - **Circuit Breaker:** Đánh giá chỉ số toàn mẻ (`total_raw_count`, `valid_count`, `retention_rate`). Nếu tỷ lệ bản ghi sạch **< 90%** hoặc số bản ghi hợp lệ **= 0**, engine sẽ quăng ra `DataQualityValidationError` ngắt job ngay lập tức với exit code `1`, buộc Airflow báo Đỏ (Task Failure) để gửi alert cho DE.
- **Tầng Silver (Cleaned & Standardized Zone):** Lưu trữ các bản ghi đã qua kiểm định chất lượng, được chuẩn hóa kiểu dữ liệu, tính toán các cột phá sinh (`trip_duration_seconds`, `hour_of_day`, `day_of_week`, `year_month`) và lưu dưới dạng Delta Lake phân vùng theo `year_month`.
- **Pre-condition Check & Tầng Gold (Serving/Curated Zone):**
  - Trước khi mô hình hóa tầng Gold, script kiểm tra tiền điều kiện `count(Silver) > 0`. Nếu Silver rỗng, ngắt pipeline lập tức.
  - Tổ chức dữ liệu theo mô hình **Snowflake Schema** (`fact_taxi_trips` + các bảng Dims), đồng bộ song song ra Delta Lake cục bộ và cơ sở dữ liệu **PostgreSQL** phục vụ BI Dashboard.
### A. Sơ đồ Kiến trúc Dữ liệu Chi tiết (Architecture Diagram)
```mermaid
graph TD
    %% Source
    subgraph Source_Layer ["1. Source Layer (Nguồn Dữ liệu)"]
        SrcParquet["NYC TLC CDN (Parquet)"]
        SrcCSV["NYC TLC Website (CSV)"]
    end
    %% Bronze
    subgraph Bronze_Layer ["2. Bronze Layer (Raw Zone)"]
        RawParquet["Raw Parquet Files"]
        RawCSV["Raw Lookup CSV"]
    end
    %% Quality Gate & Quarantine
    subgraph Quality_Gate ["3. Data Quality Gate"]
        RulesEval{"Chạy evaluate_quality_rules"}
        BadBranch["Quarantine Branch"]
        ValidBranch["Valid Branch (Clean Data)"]
        AssertMetrics{"Retention Rate >= 90%?"}
        QuarantineStore[("Quarantine Delta Lake")]
        CircuitBreaker["RAISE Error (Airflow RED)"]
    end
    %% Silver
    subgraph Silver_Layer ["4. Silver Layer (Cleaned)"]
        SilverDelta[("Silver Delta Lake")]
        SilverGeo["Cleaned Geo Reference"]
    end
    %% Gold & Serving
    subgraph Gold_Layer ["5. Gold Layer (Snowflake Schema)"]
        FactTrips[("fact_taxi_trips")]
        DimLoc[("dim_locations")]
        DimBorough[("dim_boroughs")]
        DimDate[("dim_date")]
        DimTime[("dim_time")]
        DimOthers[("Các Static Dims khác")]
    end
    %% Flow connections
    SrcParquet -->|download_nyc_taxi.py| RawParquet
    SrcCSV -->|download_nyc_taxi.py| RawCSV
    RawParquet -->|Read và Cast Types| RulesEval
    RulesEval -->|Failed Rules| BadBranch
    RulesEval -->|Passed Rules| ValidBranch
    BadBranch -->|write_quarantine| QuarantineStore
    ValidBranch --> AssertMetrics
    AssertMetrics -- "VIOLATED (< 90%)" --> CircuitBreaker
    AssertMetrics -- "PASSED (>= 90%)" --> SilverDelta
    RawCSV -->|Clean và Normalize| SilverGeo
    SilverDelta -->|Pre-condition Check| FactTrips
    SilverGeo --> DimLoc
    SilverGeo --> DimBorough
    SilverDelta --> DimDate
    SilverDelta --> DimTime
    DimLoc -.->|FK| FactTrips
    DimBorough -.->|FK| DimLoc
    DimDate -.->|FK| FactTrips
    DimTime -.->|FK| FactTrips
    DimOthers -.->|FK| FactTrips
    style Source_Layer fill:#f9f9f9,stroke:#333,stroke-width:2px
    style Bronze_Layer fill:#e1f5fe,stroke:#0288d1,stroke-width:2px
    style Quality_Gate fill:#ffebee,stroke:#c62828,stroke-width:2px
    style Silver_Layer fill:#e8f5e9,stroke:#388e3c,stroke-width:2px
    style Gold_Layer fill:#fff8e1,stroke:#fbc02d,stroke-width:2px
```
---
## 2. Thiết kế Task Flow Diagram (Sơ đồ luồng công việc thực tế)
Dựa trên cấu trúc mã nguồn thực tế và luồng thực thi trong DAG (`nyc_taxi_dag.py`), hệ thống được chia thành 3 Task cốt lõi. Dưới đây là phân tích logic mã nguồn và sơ đồ luồng công việc (Task Flow).
### Task 1: Tải & Khởi tạo Dữ liệu (Ingestion — `download_nyc_taxi.py`)
* **Mục đích:** Tải tệp tham chiếu `taxi_zone_lookup.csv` và dữ liệu hành trình dạng Parquet từ máy chủ Cloudfront CDN của NYC TLC.
* **Logic cốt lõi dựa trên Source Code:**
  - Script sử dụng `urllib` thiết lập timeout 60s, đọc dữ liệu theo dạng Chunked (128 KB) qua hàm `download_with_progress` để tránh lỗi tràn RAM.
  - Vòng lặp cố định lấy dữ liệu: Năm 2025, Tháng 1 đến 12.
  - **Cơ chế tự phục hồi & Kiểm tra Magic Bytes (`PAR1`):** Trước khi tải, hàm `is_valid_parquet()` đọc 4 bytes đầu/cuối của file ở local. Nếu có file nhưng mất "Magic Bytes", file tự bị xóa để tải lại.
  - **Xử lý Graceful lỗi CDN (404 Not Found):** Nếu tháng chưa có dữ liệu, CDN có thể trả về lỗi 404 hoặc trả về mã XML. Hàm `is_valid_parquet()` sẽ nhận diện file rác, xóa file tạm `*.tmp`, in log cảnh báo và tiếp tục lặp sang tháng tiếp theo thay vì sập (crash) script.
```mermaid
%%{init: {"flowchart": {"curve": "linear"}}}%%
flowchart TD
    Start(["Khởi chạy Task 1: Ingestion"]) --> CheckCSV{"Kiểm tra taxi_zone_lookup.csv"}
    CheckCSV -- "Chưa có" --> DownloadCSV["Tải file CSV từ CDN bằng urllib"]
    DownloadCSV --> LoopMonths
    CheckCSV -- "Đã có" --> LoopMonths["Bắt đầu vòng lặp Năm/Tháng"]
    LoopMonths --> CheckNextMonth{"Còn tháng cần tải?"}
    CheckNextMonth -- "Còn" --> SetFile["Tên tệp yellow_tripdata_YYYY-MM.parquet"]
    SetFile --> CheckLocal{"File Local tồn tại?"}
    CheckLocal -- "Có" --> CheckMagicLocal{"Kiểm tra Magic Bytes PAR1"}
    CheckMagicLocal -- "Hợp lệ" --> SkipDownload["Bỏ qua, không tải lại"]
    CheckMagicLocal -- "Hỏng" --> DeleteLocal["Xóa file hỏng local"]
    DeleteLocal --> DownloadParquet
    CheckLocal -- "Không có" --> DownloadParquet["Tải file chunked stream 128KB"]
    DownloadParquet --> VerifyDownloaded{"Tệp vừa tải có Magic Bytes?"}
    VerifyDownloaded -- "Đúng chuẩn" --> KeepFile["Đổi tên từ .tmp và giữ lại"]
    VerifyDownloaded -- "Lỗi XML/404" --> DropFile["Xóa tệp rác, ghi log bỏ qua"]
    KeepFile --> CheckNextMonth
    DropFile --> CheckNextMonth
    SkipDownload --> CheckNextMonth
    CheckNextMonth -- "Hết" --> EndTask1(["Hoàn thành Task 1"])
```
### Task 2: Làm sạch & Kiểm định Chất lượng (Bronze to Silver — `bronze_to_silver.py`)
* **Mục đích:** Đọc hàng loạt các file Parquet từ thư mục thô, chạy qua **Data Quality Gate**, tạo cột phái sinh và nạp vào Silver Delta Lake.
* **Logic cốt lõi dựa trên Source Code:**
  - Quét thư mục `data/raw/`, sắp xếp tuần tự các tệp, bỏ qua các tệp không vượt qua `is_valid_parquet()`.
  - **Data Quality Engine:** Gọi `evaluate_quality_rules()`. Dòng bẩn được lọc riêng vào `df_quarantine` và lưu ngay vào `data/lakehouse/quarantine/` dạng Delta, kèm theo cột `quarantine_reason` chứa danh sách luật vi phạm.
  - **Tích lũy lỗi (Deferred Exception):** Gọi hàm `assert_quality_metrics()`. Nếu `Retention Rate < 90%` hoặc count = 0, script **KHÔNG** dừng ngay. Tên file vi phạm được thêm vào mảng `critical_failures` và luồng xử lý tiếp tục với file tiếp theo.
  - Tạo cột phái sinh: Tính toán khoảng thời gian `trip_duration_seconds`, lấy `hour_of_day`, `year_month`.
  - Cấu hình Spark `spark.sql.sources.partitionOverwriteMode = dynamic` để ghi đè `df_transformed` một cách an toàn vào từng partition `year_month` của Silver Delta Lake.
  - Cuối cùng, nếu `len(critical_failures) > 0`, kích hoạt lệnh `sys.exit(1)` báo lỗi Đỏ (Task Failed) trên Airflow.
```mermaid
%%{init: {"flowchart": {"curve": "linear"}}}%%
flowchart TD
    Start(["Khởi chạy Task 2: Bronze to Silver"]) --> ScanFiles["Sắp xếp tệp Parquet hợp lệ trong data/raw/"]
    ScanFiles --> LoopFiles{"Còn tệp chưa xử lý?"}
    LoopFiles -- "Còn" --> ReadFile["Đọc DataFrame và Ép kiểu Type"]
    ReadFile --> DQGate{"Chạy evaluate_quality_rules"}
    DQGate -->|"Dòng lỗi"| QuarantineWrite["Ghi vào Quarantine Delta Lake"]
    DQGate -->|"Dòng hợp lệ"| Assert{"Retention Rate >= 90% và Count > 0?"}
    Assert -- "VI PHẠM (< 90%)" --> LogCritical["Thêm tên file vào mảng critical_failures"]
    LogCritical --> LoopFiles
    Assert -- "ĐẠT" --> Transform["Tính toán trip_duration_seconds, year_month..."]
    Transform --> SilverWrite["Ghi đè Dynamic Partition vào Silver Delta"]
    SilverWrite --> LoopFiles
    QuarantineWrite --> LoopFiles
    LoopFiles -- "Hết tệp" --> FinalCheck{"Mảng critical_failures có chứa phần tử?"}
    FinalCheck -- "Có lỗi" --> ExitFail["sys.exit(1) báo ĐỎ"]
    FinalCheck -- "Rỗng" --> EndTask2(["Hoàn thành Task 2"])
```
### Task 3: Mô hình hóa Dữ liệu phục vụ Metabase BI (Silver to Gold — `silver_to_gold.py`)
* **Mục đích:** Tạo hệ thống bảng Snowflake Schema (Dimensions và Fact), nạp song song xuống Delta Lake và PostgreSQL phục vụ truy vấn cho **Metabase BI**.
* **Logic cốt lõi dựa trên Source Code:**
  - **Sinh Static & Time Dims:** Hardcode dữ liệu trong PySpark tạo `dim_vendors`, `dim_payment_types`, `dim_rate_codes`, `dim_flags`. Sinh động `dim_date` (từ 2024 đến 2025) và `dim_time` phân loại thời gian trong ngày.
  - **Sinh Geo Dims:** Đọc `taxi_zone_lookup.csv`, chuẩn hóa cột, dùng Window function `row_number().over(orderBy("borough"))` để tự sinh khóa `borough_id` cho `dim_boroughs`. Sau đó JOIN ngược lại tạo khóa ngoại trong `dim_locations`.
  - **Pre-condition Check:** `df_silver.count()`. Nếu rỗng, quăng Exception ngắt ngay pipeline, từ chối nạp bảng Fact rỗng.
  - **Gán Khóa & Mã Hóa:** Hash SHA-256 các cột `vendorid, thời_gian_đón, thời_gian_trả, điểm_đón` để tạo Surrogate Key độc nhất `trip_id`. Đổi ngày đón sang định dạng Integer `yyyyMMdd` (VD: 20250101) để JOIN với `dim_date`.
  - Dùng hàm `write_to_postgres()` kết nối JDBC đẩy toàn bộ data sang PostgreSQL cho Metabase.
```mermaid
%%{init: {"flowchart": {"curve": "linear"}}}%%
flowchart TD
    Start(["Khởi chạy Task 3: Silver to Gold"]) --> DimInit["Tạo Dims: Static, Time, Date, Geo"]
    DimInit --> SaveDims["Lưu Dimensions vào Delta Lake và JDBC PostgreSQL"]
    SaveDims --> ReadSilver["Đọc df_silver từ Silver Delta Lake"]
    ReadSilver --> PreCheck{"Silver có dữ liệu không?"}
    PreCheck -- "Rỗng" --> RaiseError["Raise DataQualityValidationError và dừng"]
    PreCheck -- "Có dữ liệu" --> HashKeys["Hash SHA-256 tạo trip_id, Format yyyyMMdd tạo date_key"]
    HashKeys --> WriteFact["Ghi fact_taxi_trips Delta và PostgreSQL"]
    WriteFact --> EndTask3(["Hoàn thành Task 3 -> Metabase sẵn sàng"])
```
---
# CHƯƠNG 3: LỰA CHỌN CÔNG CỤ VÀ SƠ ĐỒ THÀNH PHẦN
## 1. Phân tích & Lựa chọn Công cụ (Tool Selection Matrix)
| Cấu phần hệ thống | Công cụ được chọn | Các giải pháp thay thế xem xét | Lý do lựa chọn công cụ & Lý do từ chối giải pháp khác |
|---|---|---|---|
| **Thu thập Dữ liệu** | **Custom Python Script ([download_nyc_taxi.py](file:///d:/Data%20engineer/Project_01/src/ingestion/download_nyc_taxi.py))** | Airbyte, Fivetran, Apache NiFi | - **Lý do chọn:** Tải HTTP tĩnh với kiểm tra Magic Bytes (`PAR1`), chunked 128KB, tự phục hồi.<br>- **Từ chối:** Airbyte/Fivetran lãng phí tài nguyên cho file CDN tĩnh. |
| **Kiểm định Chất lượng** | **PySpark Data Quality Module ([data_quality.py](file:///d:/Data%20engineer/Project_01/src/utils/data_quality.py))** | Great Expectations (GE), Soda Core | - **Lý do chọn:** Chạy native trên PySpark DataFrame, 0 dependency. Hỗ trợ Quarantine Pattern ghi lỗi trực tiếp và Circuit Breaker linh hoạt.<br>- **Từ chối:** GE/Soda setup cấu hình rườm rà. |
| **Định dạng Lưu trữ** | **Delta Lake** | Plain Parquet, Apache Iceberg | - **Lý do chọn:** Hỗ trợ ACID, Schema Enforcement và `dynamic partitionOverwriteMode`.<br>- **Từ chối:** Parquet không có ACID; Iceberg cần cấu hình Catalog phức tạp trên local. |
| **Engine Xử lý** | **Apache Spark (PySpark)** | Pandas, Polars, DuckDB | - **Lý do chọn:** Out-of-core compute với 80 triệu dòng, Window Functions mạnh mẽ cho Dims.<br>- **Từ chối:** Pandas gây lỗi Out-Of-Memory. |
| **Điều phối DAG** | **Apache Airflow** | Cron Job, Prefect | - **Lý do chọn:** UI giám sát trực quan. Hỗ trợ Task logic `retries=0` buộc DE phải kiểm tra file lỗi Quarantine trước khi chạy lại.<br>- **Từ chối:** Cron Job quá thô sơ. |
| **Cơ sở dữ liệu BI** | **PostgreSQL + Metabase BI** | SQLite, ClickHouse, Cloud DW | - **Lý do chọn:** PostgreSQL miễn phí, có JDBC chuẩn để tích hợp trực tiếp vào **Metabase BI** trực quan hóa các Dashboard do doanh nghiệp yêu cầu.<br>- **Từ chối:** SQLite lock-write khi query BI nặng. |
## 2. Nghiên cứu & Thiết kế DAGs (Directed Acyclic Graphs)
### A. Về mặt khái niệm
- **Tính chất DAG (Đồ thị có hướng không chu trình):** Bắt buộc phải có để đảm bảo luồng dữ liệu đi 1 chiều: `Ingest -> Bronze -> Data Quality Gate (Valid/Quarantine) -> Silver -> Pre-condition Check -> Gold (Fact & Dims) -> PostgreSQL -> Metabase BI`.
- **Ngăn ngừa Deadlock:** Đảm bảo Dimensions luôn được ghi xuống PostgreSQL trước Fact table để tránh lỗi thiếu Foreign Key.
### B. Về mặt triển khai thực tế trên Airflow ([nyc_taxi_dag.py](file:///d:/Data%20engineer/Project_01/dags/nyc_taxi_dag.py))
- **Structure:** 3 BashOperator tasks: `download_nyc_taxi_data >> bronze_to_silver_transform >> silver_to_gold_load`.
- **Cấu hình Retries an toàn:** Task `bronze_to_silver` được đặt cấu hình `retries=0`. Khi thất bại do chất lượng (Retention < 90%), retry tự động vô tác dụng; luồng phải ngắt để Data Engineer vào xem lỗi.
---
## 3. Sơ đồ các thành phần hệ thống (Component Diagrams)
### Sơ đồ A: ETLT / Medallion Tools Diagram với Data Quality Engine & Metabase
```mermaid
%%{init: {"flowchart": {"curve": "linear"}}}%%
graph LR
    %% Data Source
    Src["NYC TLC CDN (Cloudfront)"] -->|"urllib"| Raw["Bronze Layer (Raw)"]
    %% Quality & Silver Processing
    Raw -->|"PySpark + data_quality.py"| DQ{"Data Quality Gate"}
    DQ -->|"Bản ghi lỗi + quarantine_reason"| Quar[("Quarantine Delta Lake")]
    DQ -->|"Pass (Retention >= 90%)"| Silver[("Silver Layer (Cleaned)")]
    DQ --"Fail (< 90%)"--> ExitErr["sys.exit(1) -> Airflow RED"]
    %% Gold Processing
    Silver -->|"Pre-check count > 0"| GoldFiles[("Gold Layer (Modeled)")]
    %% Serving Database & BI
    GoldFiles -->|"PySpark JDBC Connector"| Postgres[("PostgreSQL DB (Serving)")]
    Postgres -->|"Trực tiếp qua TCP/IP 5432"| BI["Metabase BI (Dashboards)"]
    %% Orchestration Layer
    subgraph Orchestration ["Tầng Điều phối (Orchestration Layer)"]
        Airflow{{"Apache Airflow Engine"}}
    end
    Airflow -.->|"Task 1: Download"| Raw
    Airflow -.->|"Task 2: Clean và DQ Gate"| DQ
    Airflow -.->|"Task 3: Load Gold"| GoldFiles
    style Src fill:#eceff1,stroke:#607d8b,stroke-width:2px
    style Raw fill:#e1f5fe,stroke:#0288d1,stroke-width:2px
    style DQ fill:#ffebee,stroke:#c62828,stroke-width:2px
    style Quar fill:#fff3e0,stroke:#e65100,stroke-width:2px
    style Silver fill:#e8f5e9,stroke:#388e3c,stroke-width:2px
    style GoldFiles fill:#fff8e1,stroke:#fbc02d,stroke-width:2px
    style Postgres fill:#efe5fd,stroke:#7c4dff,stroke-width:2px
    style BI fill:#fce4ec,stroke:#e91e63,stroke-width:2px
    style Orchestration fill:#fafafa,stroke:#9e9e9e,stroke-dasharray: 5 5
```
### Sơ đồ B: ETLT / Medallion BPMN Diagram (Quy trình vận hành có Data Quality)
```mermaid
%%{init: {"flowchart": {"curve": "linear"}}}%%
flowchart TB
    %% Swimlane Source
    subgraph Lane_Source ["1. Lane: NYC TLC CDN (Nguồn dữ liệu)"]
        SourceFile["File Parquet / CSV mới sẵn sàng trên CDN"]
    end
    %% Swimlane Airflow
    subgraph Lane_Orchestrator ["2. Lane: Apache Airflow (Điều phối)"]
        StartTask["Trigger Lịch chạy định kỳ"] --> CheckCDN{"Kiểm tra tệp HTTP"}
        CheckCDN -- "HTTP 200" --> TriggerIngest["Gọi task download_nyc_taxi_data"]
        CheckCDN -- "HTTP 404" --> SkipRun["Ghi log cảnh báo và Dừng an toàn"]
        TriggerIngest --> MonitorIngest{"Đợi Ingestion hoàn thành"}
        MonitorIngest -- "Thành công" --> TriggerClean["Gọi task bronze_to_silver"]
        MonitorIngest -- "Thất bại" --> AlertDE["Gửi cảnh báo lỗi"]
        TriggerClean --> MonitorClean{"Đợi Clean và Validation"}
        MonitorClean -- "Pass DQ Gate" --> TriggerModel["Gọi task silver_to_gold"]
        MonitorClean -- "Fail DQ Gate" --> AlertDE
        TriggerModel --> MonitorModel{"Đợi nạp Gold và Postgres"}
        MonitorModel -- "Thành công" --> SuccessAlert["Gửi Alert thành công"]
        MonitorModel -- "Thất bại" --> AlertDE
    end
    %% Swimlane PySpark & Quality Engine
    subgraph Lane_Compute ["3. Lane: PySpark và Data Quality Engine"]
        DownloadRaw["Tải chunked và Kiểm tra PAR1 bytes"]
        CleanJob["Đọc file hợp lệ -> evaluate_quality_rules"]
        QuarWrite["Ghi Quarantine Data vào Delta"]
        AssertCheck{"Deferred: Retention >= 90%?"}
        SilverWrite["Ghi phân vùng Silver Delta"]
        ModelJob["Verify count > 0 -> Hash keys -> Write Gold"]
    end
    %% Swimlane Consumer
    subgraph Lane_Consumer ["4. Lane: BI Dashboard (Metabase)"]
        EndUser["Làm mới truy vấn SQL trên Metabase Dashboard"]
    end
    %% Cross-lane connections
    CheckCDN -->|"HTTP GET"| SourceFile
    TriggerIngest --> DownloadRaw
    DownloadRaw --> MonitorIngest
    TriggerClean --> CleanJob
    CleanJob --> QuarWrite
    CleanJob --> AssertCheck
    AssertCheck -- "No (Critical fail)" --> MonitorClean
    AssertCheck -- "Yes (Đạt chuẩn)" --> SilverWrite
    SilverWrite --> MonitorClean
    TriggerModel --> ModelJob
    ModelJob --> MonitorModel
    ModelJob -.->|"Đồng bộ Postgres Data"| EndUser
    style Lane_Source fill:#eceff1,stroke:#607d8b
    style Lane_Orchestrator fill:#fff3e0,stroke:#ff9800
    style Lane_Compute fill:#e8f5e9,stroke:#4caf50
    style Lane_Consumer fill:#fce4ec,stroke:#e91e63
```
### Sơ đồ C: Data Flow Diagram (DFD - Sơ đồ luồng dữ liệu chi tiết có Metabase)
```mermaid
%%{init: {"flowchart": {"curve": "linear"}}}%%
flowchart TD
    %% Source & Consumer
    TLC[("NYC TLC CDN - HTTP Source")]
    BI["Metabase BI - Data Analyst Dashboards"]
    %% Processes
    P1["Process 1.0: Ingestion và Magic Bytes Check"]
    P2["Process 2.0: Clean, Rule Validate và Quarantine"]
    P3["Process 3.0: Snowflake Mapping và Load"]
    P4["Process 4.0: Caching và Query Execution"]
    %% Data Stores
    DS1[("DS-1 Bronze: data/raw/ Parquet")]
    DS_QUAR[("DS-QUAR: data/lakehouse/quarantine/")]
    DS2[("DS-2 Silver: data/lakehouse/silver/")]
    DS3[("DS-3 Gold: PostgreSQL (Serving DB)")]
    %% Flows
    TLC -->|"yellow_tripdata_*.parquet"| P1
    P1 -->|"Lưu file nguyên bản"| DS1
    DS1 -->|"Đọc file Parquet thô"| P2
    P2 -->|"Bản ghi bẩn + quarantine_reason"| DS_QUAR
    P2 -->|"Bản ghi sạch và Cột phái sinh"| DS2
    DS2 -->|"Đọc Silver Delta (Verify count)"| P3
    P3 -->|"Write Dims và Hash Trip_ID Fact"| DS3
    DS3 -->|"Cung cấp Data Models"| P4
    P4 -->|"Kết xuất KPIs và Charts"| BI
    style TLC fill:#f5f5f5,stroke:#9e9e9e
    style BI fill:#fce4ec,stroke:#e91e63,stroke-width:2px
    style P1 fill:#e8f5e9,stroke:#4caf50
    style P2 fill:#ffebee,stroke:#c62828
    style P3 fill:#e8f5e9,stroke:#4caf50
    style P4 fill:#e8f5e9,stroke:#4caf50
    style DS1 fill:#e1f5fe,stroke:#0288d1
    style DS_QUAR fill:#fff3e0,stroke:#e65100
    style DS2 fill:#e1f5fe,stroke:#0288d1
    style DS3 fill:#efe5fd,stroke:#7c4dff
```

## Ghi chú liên quan

- [[Data Engineer/Data Engineering Core/Plan cơ bản cho 1 project DE|Plan cơ bản cho 1 project DE]]
- [[Data Engineer/project 01/Q&A|Q&A]]
