# Kiến trúc Hệ thống: Docker & Apache Airflow

Tài liệu này giải thích chi tiết về hai công cụ cốt lõi trong khâu Triển khai (Deployment) và Điều phối (Orchestration) của dự án: **Docker** và **Apache Airflow**.

---

## 1. Docker là gì?
**Định nghĩa cơ bản:** Docker là một nền tảng phần mềm cho phép bạn đóng gói một ứng dụng và tất cả các thành phần phụ thuộc của nó (thư viện, công cụ cấu hình, hệ điều hành cơ sở) vào một đơn vị tiêu chuẩn gọi là **Container**.
- Có thể hiểu Container giống như một "chiếc máy tính ảo mini" cực kỳ nhẹ. Thay vì phải nói với đồng nghiệp hoặc nhà tuyển dụng: *"Bạn phải cài Python 3.8, cài Java 11, cài thư viện A phiên bản B..."*, bạn chỉ cần đưa cho họ 1 file config. Code chạy được trên máy bạn thì chắc chắn 100% sẽ chạy được trên máy họ.

### Hoạt động của Docker trong dự án này:
Trong dự án NYC Taxi Pipeline, bạn đang làm việc trên máy tính Windows. Tuy nhiên, Airflow và các hệ thống Data Engineering lớn thường hoạt động ổn định nhất trên môi trường Linux.
- **`Dockerfile`**: Chúng ta dùng file này để tạo ra một "Bản vẽ" (Image). Bản vẽ này lấy hệ điều hành Linux chứa sẵn Airflow làm gốc, sau đó cài thêm **Java** (để chạy PySpark) và các thư viện trong `requirements.txt`.
- **`docker-compose.yaml`**: Khi dự án cần nhiều máy tính ảo cùng lúc (1 máy chạy giao diện Airflow, 1 máy chạy bộ lên lịch Scheduler, 1 máy chạy Database PostgreSQL), chúng ta dùng file này để khởi động tất cả cùng lúc chỉ bằng 1 câu lệnh.

**Cơ chế liên kết (Volume Mapping):**
Mặc dù môi trường chạy bên trong Docker là Linux cách ly, nhưng nhờ cơ chế `volumes` trong `docker-compose.yaml`, các thư mục từ máy Windows của bạn (`/dags`, `/src`, `/data`) được "xuyên thủng" và ánh xạ trực tiếp vào bên trong Docker. 
- Khi bạn dùng VS Code ở Windows để sửa file code, code bên trong Docker cũng thay đổi ngay lập tức.
- Khi PySpark bên trong Docker tải dữ liệu và lưu vào thư mục Data, file Parquet sẽ xuất hiện ngay trên thư mục `data` ở máy tính Windows của bạn.

---

## 2. Apache Airflow là gì?
**Định nghĩa cơ bản:** Airflow là một nền tảng quản lý luồng công việc (Workflow Management Platform). Nó không trực tiếp tính toán dữ liệu, mà đóng vai trò như một **Người chỉ huy (Orchestrator)**. Nó sẽ chỉ định *khi nào* tác vụ được chạy, *tác vụ nào chạy trước/chạy sau*, và *làm gì nếu tác vụ bị lỗi*.

Các tác vụ trong Airflow được sắp xếp theo cấu trúc **DAG (Directed Acyclic Graph)** - Đồ thị có hướng và không có chu trình.

### Hoạt động của Airflow trong dự án này:
Thay vì bạn phải tự tay gõ lệnh `python run_pipeline.py` thủ công mỗi tháng khi có dữ liệu mới, Airflow sẽ làm việc đó tự động hóa hoàn toàn.
- Trong file `dags/nyc_taxi_dag.py`, chúng ta định nghĩa 3 tác vụ (Tasks) bằng `BashOperator` (đây là công cụ cho phép Airflow gõ lệnh bash/terminal để chạy script Python):
  1. `task_download_data`: Gọi script tải dữ liệu thô.
  2. `task_bronze_to_silver`: Gọi script làm sạch dữ liệu.
  3. `task_silver_to_gold`: Gọi script tạo mô hình.
- **Dependencies (Tính phụ thuộc):** Dòng code `task_download_data >> task_bronze_to_silver >> task_silver_to_gold` báo cho Airflow biết phải chạy theo đúng thứ tự. Nếu khâu tải dữ liệu thất bại, quy trình sẽ dừng lại ngay và báo màu đỏ, không chạy tiếp các bước sau gây sai lệch dữ liệu.
- **Lập lịch (Scheduling):** Tham số `schedule_interval="@monthly"` báo cho Airflow tự động đánh thức hệ thống mỗi tháng một lần để thực hiện quét dữ liệu mới.

---

## 3. Các thành phần tương tác với nhau như thế nào? (Bức tranh tổng thể)

Hãy tưởng tượng dự án của bạn là một **Nhà máy sản xuất**:
1. **Windows (Máy tính của bạn):** Là mảnh đất nơi nhà máy được xây dựng. Nơi bạn (Kỹ sư trưởng) viết bản thiết kế (Code Python).
2. **Docker:** Là bộ khung và tường bao của nhà máy (Cơ sở hạ tầng), tạo ra các phòng ban biệt lập, cách ly với môi trường bên ngoài để đảm bảo tính ổn định.
3. **Airflow Scheduler & Webserver:** Là Quản đốc nhà máy. Người này sẽ lên lịch làm việc, theo dõi bảng điều khiển (UI) và gọi công nhân ra làm việc theo đúng thứ tự.
4. **PySpark (trong Python script):** Là Công nhân trực tiếp xử lý hàng hóa (Làm sạch, tổng hợp Data).
5. **PostgreSQL:** Là Nhà kho lưu trữ hàng hóa thành phẩm (Gold Layer) để sẵn sàng đem báo cáo (cho bộ phận BI/Data Analyst).

### Sơ đồ tương tác chi tiết (Sequence Diagram)

```mermaid
sequenceDiagram
    participant Win as Windows OS (Local)
    participant Docker as Docker Engine
    participant Airflow as Airflow Scheduler
    participant Spark as PySpark Script
    participant Data as Local Storage (Bronze/Silver)

    Win->>Docker: Chạy lệnh 'docker-compose up -d'
    Docker-->>Win: Khởi tạo các Container (Webserver, Postgres, Scheduler)
    
    Note over Airflow,Win: Đến lịch hẹn (Hàng tháng) hoặc Kích hoạt bằng tay qua UI
    Airflow->>Win: Đọc kịch bản 'nyc_taxi_dag.py' được ánh xạ từ Windows
    
    Airflow->>Spark: Task 1: Kích hoạt 'download_nyc_taxi.py'
    Spark->>Data: Tải file Parquet và lưu vào thư mục 'data/raw'
    Data-->>Spark: Hoàn thành lưu trữ (Windows cũng nhìn thấy file)
    Spark-->>Airflow: Task 1: Báo cáo Hoàn thành!
    
    Airflow->>Spark: Task 2: Kích hoạt 'bronze_to_silver.py'
    Data->>Spark: Đọc dữ liệu từ 'data/raw'
    Spark->>Data: Làm sạch & lưu Delta format vào 'data/silver'
    Spark-->>Airflow: Task 2: Báo cáo Hoàn thành!
    
    Airflow->>Spark: Task 3: Kích hoạt 'silver_to_gold.py'
    Data->>Spark: Đọc dữ liệu từ 'data/silver'
    Spark->>Data: JOIN, Grouping tạo Fact/Dims
    Spark->>Docker: Ghi dữ liệu vào Database PostgreSQL
    Spark-->>Airflow: Task 3: Báo cáo Hoàn thành!
    
    Airflow-->>Win: Đổi trạng thái thành màu xanh lá (Success) trên UI Dashboard
```

### Tổng kết
Sự kết hợp giữa **Docker** (Đảm bảo code chạy mọi nơi không lỗi môi trường) và **Airflow** (Đảm bảo luồng dữ liệu xử lý đúng trình tự, tự động hóa và dễ dàng giám sát lỗi) chính là tiêu chuẩn cốt lõi của một kiến trúc Kỹ sư Dữ liệu (Data Engineering) hiện đại. Tích hợp được 2 yếu tố này nâng tầm project cá nhân của bạn lên mức độ có thể sử dụng trực tiếp trong thực tế doanh nghiệp.
