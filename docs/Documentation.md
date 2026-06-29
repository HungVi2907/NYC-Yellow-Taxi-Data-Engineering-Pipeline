
# CHƯƠNG 1: DATASET
## Phần 1: Giới thiệu Dataset & Cách thức tiếp cận (0đ)
### 1. Dataset là gì và Nguồn từ đâu?
#### A. Khái niệm và Định nghĩa Dataset
Bộ dữ liệu được lựa chọn cho dự án là **NYC TLC Trip Record Data** (Dữ liệu ghi chép các chuyến đi của Ủy ban Taxi và Limousine Thành phố New York). Trong phạm vi dự án này, hệ thống tập trung khai thác chuyên sâu vào phân khúc **Yellow Taxi** (Taxi màu vàng truyền thống).
Về mặt bản chất, đây là tập dữ liệu tích hợp giữa **Telematics Data** (Dữ liệu viễn thông/định vị) và **Transaction Data** (Dữ liệu giao dịch tài chính). Mỗi bản ghi (mỗi dòng) trong tập dữ liệu đại diện cho hành trình chi tiết của một chuyến đi hoàn chỉnh được hệ thống định vị và đồng hồ tính tiền trên xe tự động ghi lại.
#### B. Nguồn gốc dữ liệu (Data Origin)
- **Cơ quan chủ quản:** Toàn bộ dữ liệu được thu thập và quản lý chính thức bởi Ủy ban Taxi và Limousine Thành phố New York (TLC) — một cơ quan thuộc chính phủ Hoa Kỳ.
- **Môi trường lưu trữ gốc:** Dữ liệu gốc được TLC công khai trên cổng thông tin của chính phủ New York dưới dạng các tệp tin lưu trữ theo từng tháng.
- **Môi trường lưu trữ phân phối (Cloud Mirror):** Để phục vụ các bài toán phân tích dữ liệu lớn trên nền tảng đám mây, **Microsoft Azure** đã đồng bộ toàn bộ kho dữ liệu này về hệ thống lưu trữ tập trung của họ, đặt tên là **Azure Open Datasets**.
#### C. Cách thức tiếp cận & Thay đổi phương pháp tải dữ liệu
Nhằm đáp ứng tiêu chí xây dựng dự án học tập hiệu năng cao, tối ưu băng thông và hoàn toàn miễn phí, dự án đã có sự thay đổi quan trọng về phương thức tiếp cận nguồn dữ liệu thô:

1. **Phương pháp cũ (Truy cập qua Azure Open Datasets):**
   - *Cơ chế:* Sử dụng giao thức `wasbs://` của Spark để kết nối nặc danh vào Container `nyctlc` của Microsoft Azure.
   - *Lý do thay đổi:* 
     - Microsoft đã chính thức ngừng hỗ trợ (deprecated) thư viện `azureml-opendatasets` kể từ giai đoạn 2024-2025.
     - Dữ liệu Yellow Taxi trên hệ thống Azure Open Datasets không được cập nhật tự động các năm mới (các thư mục phân vùng như `puYear=2024` hay `puYear=2025` không có dữ liệu thực tế).
     
2. **Phương pháp mới hiện tại (Tải trực tiếp qua Cloudfront CDN chính thức của NYC TLC):**
   - *Cơ chế:* Tải trực tiếp các tệp tin dạng Parquet thô từ máy chủ phân phối Cloudfront chính thức của Ủy ban TLC NYC thông qua một script Python tự động hóa ([download_nyc_taxi.py](file:///d:/Data%20engineer%20project/Intern_Bosch/src/ingestion/download_nyc_taxi.py)).
   - *Địa chỉ CDN gốc:*
     ```plaintext
     https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet
     ```
   - *Quy trình thực hiện:*
     - Khởi chạy script [download_nyc_taxi.py](file:///d:/Data%20engineer%20project/Intern_Bosch/src/ingestion/download_nyc_taxi.py) để quét và tải song song các tệp Parquet của từng tháng trong các năm đích (ví dụ: 2024, 2025).
     - Lưu trữ trực tiếp các tệp Parquet nguyên bản vào thư mục dự án cục bộ (`data/raw/`) làm tầng dữ liệu Staging thô trước khi nạp vào Lakehouse (Tầng Bronze).
     - Cơ chế script tích hợp tính năng tự động phát hiện file trùng lặp và khôi phục tiến trình khi mất kết nối, giúp tiết kiệm tối đa thời gian và dung lượng đường truyền.

Mục 1 của Chương 1 đã được đặc tả chi tiết.