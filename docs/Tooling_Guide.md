# HƯỚNG DẪN SỬ DỤNG CÔNG CỤ (TOOLING GUIDE)

Tài liệu này giải thích chi tiết về vai trò, lý do lựa chọn và cách thức vận hành của từng công cụ trong dự án dữ liệu **NYC Yellow Taxi Medallion Pipeline**. Đồng thời phân định rõ phần việc do AI tự động lập trình và phần việc người dùng cần tự cấu hình.

---

## 1. Bản đồ Phân nhiệm (Responsibility Mapping)

Để dự án hoạt động trơn tru, công việc được phân chia rõ ràng như sau:
- **Phần AI Implement (Viết Code logic):** Xây dựng toàn bộ khung xử lý PySpark, các thuật toán làm sạch, mô hình hóa Snowflake Schema (Fact & Dimensions) trong thư mục `src/`, và định nghĩa DAG Airflow trong `dags/nyc_taxi_dag.py`.
- **Phần User Setup (Cấu hình & Vận hành):** Cài đặt môi trường chạy (PostgreSQL, Docker, hoặc Airflow), chỉnh sửa thông tin kết nối trong `pipeline_config.yaml` và kích hoạt DAG trên giao diện Airflow.

---

## 2. Chi tiết các Công cụ theo mô hình WHAT - WHY - HOW

### A. PySpark & Delta Lake (Tầng Xử lý & Định dạng Dữ liệu)

#### 1. WHAT (Nó là cái gì?)
* **PySpark:** Là thư viện Python kết nối với Apache Spark — một engine mã nguồn mở chuyên xử lý dữ liệu lớn theo phương thức tính toán phân tán trong bộ nhớ (In-memory Distributed Computing).
* **Delta Lake:** Là một tầng lưu trữ mã nguồn mở chạy trực tiếp trên các tệp Parquet, bổ sung các tính năng giống như cơ sở dữ liệu quan hệ cho Data Lake (như giao dịch ACID, lịch sử thay đổi dữ liệu - Time Travel, và ép kiểu schema).

#### 2. WHY (Tại sao cần nó?)
* **Khả năng mở rộng:** Tập dữ liệu NYC Taxi có quy mô ~80 triệu dòng. Pandas sẽ bị lỗi tràn bộ nhớ (Out-Of-Memory) khi chạy trên máy cá nhân. PySpark xử lý theo cơ chế "Out-of-core" (tự động ghi xuống đĩa khi thiếu RAM) giúp chạy mượt mà mà không lo sập hệ thống.
* **Đảm bảo tính nhất quán (ACID):** Nếu một tác vụ ghi dữ liệu vào Silver hoặc Gold bị lỗi mạng nửa chừng, Delta Lake đảm bảo dữ liệu cũ vẫn nguyên vẹn (không bị ghi đè dở dang làm hỏng file).
* **Cú pháp MERGE (Upsert):** Giúp cập nhật hoặc chèn thêm dữ liệu phân vùng mới hàng tháng một cách dễ dàng mà không cần phải ghi đè thủ công toàn bộ bảng.

#### 3. HOW (Dùng nó như thế nào?)
* **AI sẽ implement:**
  - Viết code khởi tạo Spark Session tối ưu với cấu hình bộ nhớ và các gói Delta (`io.delta:delta-spark`).
  - Viết logic đọc ghi Delta table (`spark.read.format("delta")` và `df.write.format("delta").mode("overwrite")`).
* **Người dùng vận hành:**
  - Đảm bảo máy tính đã cài đặt JDK 11 (được chỉ định trong cấu hình: `C:\app\ASUS\product\26ai\dbhomeFree\jdk`).
  - Chạy thử nghiệm cục bộ bằng cách gọi file Python runner:
    ```powershell
    .venv\Scripts\python run_pipeline.py
    ```

---

### B. PostgreSQL (Tầng Phục vụ Dữ liệu - Gold Layer Database)

#### 1. WHAT (Nó là cái gì?)
* PostgreSQL là hệ quản trị cơ sở dữ liệu quan hệ mã nguồn mở mạnh mẽ, đóng vai trò là kho lưu trữ đích (Serving Layer / Gold Layer) của dự án sau khi dữ liệu đã được làm sạch và chuẩn hóa cấu trúc.

#### 2. WHY (Tại sao cần nó?)
* **Mô hình Snowflake Schema:** PostgreSQL hỗ trợ tuyệt vời các ràng buộc khóa chính (Primary Key), khóa ngoại (Foreign Key) để liên kết bảng sự kiện (`fact_taxi_trips`) với các bảng chiều (`dim_locations`, `dim_date`, ...).
* **Tối ưu truy vấn OLAP:** Khi các công cụ BI (Metabase, PowerBI, Tableau) hoặc Data Analyst gửi truy vấn SQL, PostgreSQL xử lý nhanh chóng nhờ các chỉ mục (Indexes) và cấu trúc bảng đã chuẩn hóa, thay vì phải quét toàn bộ các file raw thô.

#### 3. HOW (Dùng nó như thế nào?)
* **AI sẽ implement:**
  - Viết code tự động sinh cấu trúc bảng (DDL) trong PostgreSQL nếu chưa tồn tại.
  - Viết driver PySpark JDBC Connector để ghi dữ liệu từ Spark DataFrame trực tiếp vào Postgres.
* **Người dùng cấu hình & vận hành:**
  1. Cài đặt PostgreSQL trên máy hoặc chạy qua Docker.
  2. Tạo một Database trống (ví dụ: `nyc_taxi_gold`).
  3. Cập nhật các thông tin kết nối trong `config/pipeline_config.yaml`:
     ```yaml
     database:
       host: "localhost"
       port: 5432
       dbname: "nyc_taxi_gold"
       user: "your_username"
       password: "your_password"
     ```

---

### C. Apache Airflow (Tầng Điều phối & Lập lịch - Orchestrator)

#### 1. WHAT (Nó là cái gì?)
* Apache Airflow là nền tảng quản lý quy trình công việc (Workflow Management Platform) viết bằng Python. Nó cho phép lập trình, lập lịch và giám sát các luồng dữ liệu (Data Pipelines) dưới dạng đồ thị có hướng không chu trình (DAGs - Directed Acyclic Graphs).

#### 2. WHY (Tại sao cần nó?)
* **Quản lý phụ thuộc (Dependencies):** Đảm bảo thứ tự chạy chính xác: Bước tải file thô thành công -> Kích hoạt Spark dọn dẹp (Silver) -> Kích hoạt Spark tạo bảng Gold.
* **Cơ chế tự động thử lại (Automatic Retry):** Khi tải dữ liệu từ internet bị đứt kết nối mạng, Airflow sẽ tự động thử lại (Retry) sau một khoảng thời gian chờ cấu hình trước thay vì dừng hẳn và báo lỗi.
* **Giao diện Giám sát (Web UI):** Cung cấp biểu đồ trực quan để người dùng theo dõi tiến độ chạy, kiểm tra log lỗi của từng task cụ thể, và kích hoạt lại (Clear/Trigger) pipeline khi cần thiết.

#### 3. HOW (Dùng nó như thế nào?)
* **AI sẽ implement:**
  - Viết file DAG [nyc_taxi_dag.py](file:///d:/Data%20engineer%20project/Intern_Bosch/dags/nyc_taxi_dag.py) định nghĩa các task, lịch chạy định kỳ (Monthly), và thiết lập luồng phụ thuộc `Task_Download >> Task_Silver >> Task_Gold`.
* **Người dùng cấu hình & vận hành:**
  Để thiết lập Airflow trên máy cục bộ Windows, do Airflow không hỗ trợ native trên Windows, người dùng có 2 cách thực hiện:

  ##### Cách 1: Sử dụng Docker & Docker Compose (Khuyên dùng)
  1. Bật Docker Desktop trên máy.
  2. Tạo file `docker-compose.yaml` tải cấu hình chuẩn của Airflow từ website chính thức.
  3. Đảm bảo cấu hình mount thư mục:
     - Thư mục `./dags` cục bộ ánh xạ vào `/opt/airflow/dags` trong container.
     - Thư mục `./data` cục bộ ánh xạ vào `/opt/airflow/data` trong container.
  4. Khởi chạy Airflow bằng lệnh:
     ```bash
     docker-compose up -d
     ```
  5. Truy cập giao diện Web UI tại địa chỉ `http://localhost:8080` (Tài khoản mặc định: `airflow`/`airflow`) để bật/tắt và theo dõi DAG.

  ##### Cách 2: Sử dụng WSL2 (Windows Subsystem for Linux)
  1. Mở Ubuntu trên WSL2.
  2. Cài đặt Python và Pip.
  3. Thiết lập biến môi trường thư mục chạy Airflow:
     ```bash
     export AIRFLOW_HOME=~/airflow
     ```
  4. Cài đặt apache-airflow qua pip:
     ```bash
     pip install "apache-airflow[celery]==2.8.1" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.1/constraints-3.10.txt"
     ```
  5. Khởi tạo cơ sở dữ liệu metadata của Airflow và tạo tài khoản admin:
     ```bash
     airflow db init
     airflow users create --username admin --firstname John --lastname Doe --role Admin --email admin@example.com --password admin
     ```
  6. Khởi chạy Webserver và Scheduler trên 2 terminal của WSL2:
     ```bash
     airflow webserver --port 8080
     # (Terminal 2)
     airflow scheduler
     ```
  7. Copy file `nyc_taxi_dag.py` vào thư mục `~/airflow/dags/`.
