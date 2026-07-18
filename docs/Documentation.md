# CHƯƠNG 1: DATASET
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
     - Khởi chạy script [download_nyc_taxi.py](file:///d:/Data%20engineer%20project/Intern_Bosch/src/ingestion/download_nyc_taxi.py) để quét và tải song song các tệp Parquet của từng tháng trong các năm đích (2024, 2025).
     - Lưu trữ trực tiếp các tệp Parquet nguyên bản vào thư mục dự án cục bộ (`data/raw/`) làm tầng dữ liệu Staging thô trước khi nạp vào Lakehouse (Tầng Bronze).
     - Cơ chế script tích hợp tính năng tự động phát hiện file trùng lặp và khôi phục tiến trình khi mất kết nối, giúp tiết kiệm tối đa thời gian và dung lượng đường truyền.
### 2. Bussiness requirements
3 nhóm Insight cốt lõi chi phối toàn bộ hoạt động vận hành của hãng taxi:
- **Insight về Khách hàng và Hành vi (Customer Behavior):** Thông qua `passenger_count`, `payment_type` và khoản tiền `tip_amount`, sếp có thể vẽ ra chân dung khách hàng. Họ đi cá nhân hay đi nhóm? Họ phóng khoáng (tip nhiều) khi trả bằng thẻ hay tiền mặt? Khoảng cách đi (`trip_distance`) trung bình là bao nhiêu?
- **Insight về Không gian và Điểm nóng (Geospatial Hotspots):** Sự kết hợp giữa `PULocationID` (Điểm đón) và `DOLocationID` (Điểm trả) tạo ra một bức tranh luân chuyển dòng người. Khu vực nào là "vùng rốn" hút khách vào buổi sáng? Khách từ sân bay (`Airport_fee` > 0) thường đi về quận nào?
- **Insight về Cấu trúc Chi phí & Biên lợi nhuận (Financial & Cost Structure):** `total_amount` không phải là lợi nhuận. Sự khác biệt giữa `fare_amount` (giá cước gốc) và hàng loạt các loại phụ phí (`tolls_amount`, `congestion_surcharge`, `mta_tax`) cho thấy chi phí ẩn của việc di chuyển trong thành phố.
#### 1. Các Business Requirements (Yêu cầu nghiệp vụ từ Sếp/Stakeholders)
Khi sếp ném bộ dữ liệu này cho team Data, họ sẽ đưa ra các "Requirement" (Yêu cầu) lớn. Dưới mỗi Requirement, Data Analyst phải chia nhỏ thành các câu hỏi cụ thể để tìm ra câu trả lời bằng SQL hoặc BI Dashboard.
##### Requirement 1: Tối ưu hóa Chiến lược Giá và Phân tích Doanh thu (Pricing & Revenue Analysis)
Làm sao để tăng doanh thu mà không cần tăng số lượng xe? Khách hàng đang trả tiền cho những khoản phí nào nhiều nhất?
- **Các câu hỏi làm rõ (DA Questions):**
    - _Câu hỏi 1.1:_ Doanh thu trung bình trên mỗi dặm chạy (Revenue per mile) là bao nhiêu? Có sự chênh lệch giữa các `RatecodeID` (Mã cước: đi nội đô vs đi sân bay) không?
    - _Câu hỏi 1.2:_ Phí kẹt xe (`congestion_surcharge`) tác động thế nào đến quyết định Tip của khách hàng? Khi bị tính phí kẹt xe, tỷ lệ tiền Tip trên tổng hóa đơn có giảm đi không?
    - _Câu hỏi 1.3:_ Đâu là khung giờ "vàng" mang lại biên lợi nhuận cao nhất trong tuần dựa trên `tpep_pickup_datetime` và `fare_amount`?
##### Requirement 2: Dự báo và Điều phối Vận hành (Demand Forecasting & Dispatch Optimization)
Làm sao để điều xe đến đúng nơi khách sắp cần, giảm thiểu thời gian xe chạy rỗng (deadhead time)? Đối với bộ phận R&D, đây là nền tảng lý tưởng để xây dựng các mô hình dự báo chuỗi thời gian (time-series forecasting) nhằm dự đoán biến động và độ trễ của nhu cầu bắt xe theo từng khung giờ.
- **Các câu hỏi làm rõ (DA Questions):**
    - _Câu hỏi 2.1:_ Top 5 khu vực (`PULocationID`) nào luôn xảy ra tình trạng thiếu xe vào khung giờ 7:00 - 9:00 sáng Thứ Hai?
    - _Câu hỏi 2.2:_ Với các điểm trả khách (`DOLocationID`) nằm ở vùng ven, tỷ lệ xe chạy rỗng quay về trung tâm mất bao lâu (dựa vào thời gian giữa các chuyến đi tiếp theo của cùng một `VendorID`)?
    - _Câu hỏi 2.3:_ Yếu tố thời gian (Lễ/Tết/Cuối tuần) làm thay đổi nhu cầu di chuyển tại các khu vực giải trí/thương mại như thế nào?
##### Requirement 3: Đánh giá Chất lượng Dịch vụ và Đối tác (Service Quality & Vendor Evaluation)
_Sếp muốn biết:_ Các tài xế/đối tác (`VendorID` 1 và 2) đang làm việc hiệu quả ra sao? Trải nghiệm khách hàng có tốt không?
- **Các câu hỏi làm rõ (DA Questions):**
    - _Câu hỏi 3.1:_ `VendorID` nào có vận tốc di chuyển trung bình nhanh hơn (tính bằng `trip_distance` / (`tpep_dropoff_datetime` - `tpep_pickup_datetime`))?
    - _Câu hỏi 3.2:_ Tỷ lệ chuyến đi bị ghi nhận lỗi kết nối (thể hiện qua cờ `store_and_fwd_flag` = 'Y') tập trung ở Vendor nào và ở khu vực nào (vùng phủ sóng yếu)?
    - _Câu hỏi 3.3:_ Tỷ lệ các chuyến đi có `tip_amount` = 0 là bao nhiêu? Nó có tương quan với các chuyến đi có thời gian kéo dài bất thường do kẹt xe không?
### 3. Phân tích Dữ liệu (Data Characteristics)
#### 1. Đặc điểm Dữ liệu (Data Profile & Characteristics)
Về mặt kỹ thuật, nguồn dữ liệu đầu vào của dự án được chia làm hai loại:
- **Dữ liệu sự kiện biến động (Fact/Transaction Data):** Các tệp tin `yellow_tripdata_YYYY-MM.parquet`. Đây là định dạng lưu trữ dạng cột (columnar storage), hỗ trợ nén dữ liệu hiệu quả (Snappy compression), tối ưu hóa băng thông khi tải và tăng tốc độ đọc cho các truy vấn phân tích (OLAP). Dữ liệu được nạp theo mẻ (**Batch Ingestion**) theo từng tháng.
- **Dữ liệu danh mục cố định (Lookup/Dimension Data):** Tệp tin `taxi_zone_lookup.csv`. Đây là dữ liệu có cấu trúc dạng phẳng (Delimited text file), chứa thông tin giải mã cho các tọa độ/mã vùng taxi tại New York. Tệp này ít biến động và được nạp một lần (One-time Ingestion) hoặc cập nhật theo năm để làm giàu thông tin (Data Enrichment) cho dữ liệu hành trình thô.
#### 2. Quy mô và Khối lượng Dữ liệu (Data Volume Assessment)
Dựa trên kết quả quét thực tế thư mục lưu trữ cục bộ `data/raw/`:
- **Dữ liệu hành trình (Yellow Taxi):** `24 tệp Parquet` (tương đương dữ liệu từ tháng 01/2024 đến tháng 12/2025). Quy mô trung bình mỗi tháng khoảng 2.5 - 3.5 triệu dòng. Tổng quy mô toàn dự án ước tính đạt từ **65,000,000 đến 80,000,000 dòng**.
- **Dữ liệu phân vùng (Taxi Zone Lookup):** `1 tệp CSV` duy nhất có dung lượng cấu trúc nhỏ (khoảng **265 dòng** tương ứng với 265 mã vùng Taxi Zone của New York).
- **Đánh giá hạ tầng:** Mặc dù tệp danh mục rất nhẹ, nhưng việc phải liên kết (JOIN) một tập dữ liệu khổng lồ (~80 triệu dòng) với tệp danh mục này trên môi trường phân tán đòi hỏi kỹ thuật tối ưu mã nguồn. Hệ thống sẽ áp dụng cơ chế **Broadcast Hash Join** trong PySpark (đưa bảng danh mục nhỏ vào bộ nhớ của tất cả các node) để tránh việc xáo trộn dữ liệu (Data Shuffling) trên diện rộng, giúp tối ưu hiệu năng chạy pipeline.
#### 3. Bản đồ Ánh xạ Dữ liệu với Yêu cầu Nghiệp vụ (Data-to-Business Mapping)
_(Cập nhật bổ sung các trường dữ liệu từ file Lookup mới)_

|**Mã Yêu Cầu**|**Câu hỏi DA**|**Các trường dữ liệu cốt lõi từ Parquet**|**Trường dữ liệu bổ sung từ taxi_zone_lookup.csv**|**Lưu ý kỹ thuật cho Pipeline**|
|---|---|---|---|---|
|**REQ 1: Doanh thu & Giá**|**CH 1.1:** Doanh thu/dặm & RatecodeID|`fare_amount`, `total_amount`, `trip_distance`, `RatecodeID`|_Không cần_|Loại bỏ bản ghi có `trip_distance <= 0` hoặc `total_amount < 0` để tránh lỗi chia cho 0.|
||**CH 1.2:** Phí kẹt xe & Tiền Tip|`congestion_surcharge`, `tip_amount`, `total_amount`|_Không cần_|Chỉ phân tích tiền Tip khi `payment_type = 1` (Thẻ tín dụng).|
||**CH 1.3:** Khung giờ vàng kiếm tiền|`tpep_pickup_datetime`, `fare_amount`|_Không cần_|Trích xuất các trường phái sinh: `Hour_of_Day` và `Day_of_Week`.|
|**REQ 2: Dự báo & Vận hành**|**CH 2.1:** Điểm nóng thiếu xe sáng T2|`PULocationID`, `tpep_pickup_datetime`|`Borough` (Quận), `Zone` (Vùng) tại điểm đón.|Sử dụng `PULocationID` để JOIN với file CSV nhằm group dữ liệu theo tên Quận (ví dụ: Manhattan, Brooklyn) thay vì để mã ID thô.|
||**CH 2.2:** Xe rỗng quay đầu ở ngoại ô|`VendorID`, `DOLocationID`, `PULocationID`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`|`Borough`, `Zone` tại điểm đón và điểm trả.|Dựa vào `Borough` từ file CSV để xác định đâu là "vùng ven/ngoại ô" (như Staten Island, Queens) và đâu là "trung tâm" (Manhattan).|
||**CH 2.3:** Biến động ngày Lễ/Tết|`tpep_pickup_datetime`, `PULocationID`|`Zone`, `service_zone`|Xác định các khu vực giải trí/thương mại thông qua tên `Zone` cụ thể (ví dụ: Times Square, JFK Airport).|
|**REQ 3: Đánh giá Đối tác**|**CH 3.1:** Tốc độ di chuyển của các Vendor|`VendorID`, `trip_distance`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`|_Không cần_|Tính toán trường phái sinh `Trip_Duration`. Loại bỏ dữ liệu lỗi nếu thời gian trả khách trước thời gian đón.|
||**CH 3.2:** Lỗi kết nối thiết bị|`VendorID`, `PULocationID`, `store_and_fwd_flag`|`Borough`, `Zone` tại điểm đón.|Dùng dữ liệu địa lý để khoanh vùng các khu vực có tỷ lệ lỗi cao (phát hiện vùng lõm sóng viễn thông của thành phố).|
||**CH 3.3:** Cuốc xe không có Tip|`tip_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`|_Không cần_|Xử lý dữ liệu mất cân bằng (Imbalanced data) khi phân tích.|
#### 4. Mô hình hóa Dữ liệu (Data Modeling Selection)
Sự xuất hiện của `taxi_zone_lookup.csv` củng cố việc lựa chọn **Mô hình Tinh thể Tuyết (Snowflake Schema)** làm kiến trúc đích cho tầng phục vụ dữ liệu (Data Serving Layer / Gold Layer). Mô hình này tách biệt rõ ràng dữ liệu hành trình biến động liên tục và dữ liệu phân cấp địa lý cố định.
##### A. Bảng Sự Kiện (Fact Table): `fact_taxi_trips`
Lưu trữ toàn bộ các chỉ số đo lường của từng chuyến đi.
- _Mối quan hệ địa lý:_ Trường `PULocationID` và `DOLocationID` trong file Parquet thô được ánh xạ thành 2 khóa ngoại đóng vai trò Role-Playing Dimensions: `pickup_location_id` và `dropoff_location_id` liên kết trực tiếp tới bảng chiều `dim_locations`.
##### B. Các Bảng Chiều (Dimension Tables - Trực thuộc cấu trúc Snowflake):
- **`dim_locations` (Tầng nhánh 1):** Được bóc tách trực tiếp từ file `taxi_zone_lookup.csv`.
    - _Trường:_ `location_id` (PK - tương ứng với LocationID), `zone_name` (Tên khu vực), `service_zone`, `borough_id` (FK).
- **`dim_boroughs` (Tầng nhánh 2 - Chuẩn hóa Snowflake):** Tách riêng danh mục Quận để tránh lặp lại dữ liệu chuỗi văn bản lớn trong bảng vùng.
    - _Trường:_ `borough_id` (PK tự tăng hoặc băm từ tên), `borough_name` (Manhattan, Brooklyn, Queens, Bronx, Staten Island, EWR, Unknown).
- **`dim_vendors`:** Chứa thông tin nhà cung cấp thiết bị thiết lập trên xe (Ví dụ: 1 = Creative Mobile Technologies, 2 = VeriFone).
- **`dim_payment_types`:** Danh mục hình thức thanh toán (1 = Credit card, 2 = Cash, 3 = No charge, 4 = Dispute...).
- **`dim_rate_codes`:** Danh mục mã giá cước áp dụng cho chuyến đi (1 = Standard rate, 2 = JFK airport, 3 = Newark...).
- **`dim_flags`:** Lưu trữ trạng thái cờ `store_and_fwd_flag`.
- **`dim_date` (Bảng lịch):** Chứa các thuộc tính về ngày (`Date`, `Year`, `Month`, `Quarter`, `DayOfWeek`, `IsHoliday`) để phục vụ phân tích REQ 2.3.
- **`dim_time` (Bảng giờ):** Chứa các thuộc tính chi tiết theo khung giờ trong ngày (`Time`, `Hour`, `Minute`, `TimeOfDay` - Sáng/Trưa/Chiều/Tối) phục vụ REQ 1.3 và REQ 2.1.
# CHƯƠNG 2: THIẾT KẾ HỆ THỐNG
### 1. Kiến trúc Xử lý Dữ liệu: ETL vs ELT vs ETLT (Medallion)
Để xây dựng hệ thống xử lý dữ liệu cho ~80 triệu dòng dữ liệu từ NYC TLC Yellow Taxi, việc lựa chọn một kiến trúc xử lý dữ liệu (Data Pipeline Architecture) tối ưu và phù hợp là bước đi then chốt dưới góc độ của một chuyên gia Data Engineer.
Dưới đây là phân tích chi tiết, so sánh khách quan và lập luận lý do lựa chọn mô hình xử lý dữ liệu cho dự án này:
#### A. Phân tích & So sánh các mô hình kiến trúc
| Tiêu chí | ETL (Extract - Transform - Load) | ELT (Extract - Load - Transform) | ETLT / Medallion (Extract - Load - Transform - Load/Transform) |
|---|---|---|---|
| **Luồng xử lý** | Biến đổi dữ liệu thô ngay trên đường truyền trước khi nạp vào kho lưu trữ đích. | Nạp dữ liệu thô thẳng vào kho dữ liệu đích, sau đó sử dụng tài nguyên của kho dữ liệu để biến đổi. | Nạp dữ liệu thô vào vùng chứa (Bronze), dọn dẹp và chuẩn hóa ở vùng trung gian (Silver), mô hình hóa ở vùng đích (Gold). |
| **Bảo toàn dữ liệu** | **Không bảo toàn.** Dữ liệu bị thay đổi, cắt gọt trước khi lưu trữ. Khó khôi phục dữ liệu gốc nếu có lỗi logic biến đổi. | **Bảo toàn.** Dữ liệu thô được lưu trữ trực tiếp trong Data Warehouse dưới dạng bảng thô. | **Bảo toàn tuyệt đối.** Dữ liệu thô lưu trên Object Storage (Bronze) nguyên bản. Toàn bộ lịch sử lịch trình được lưu trữ trọn vẹn với chi phí rẻ. |
| **Độ độc lập tài nguyên (Decoupling)** | Thấp. Compute xử lý biến đổi phụ thuộc lớn vào tài nguyên của máy chủ Ingestion (ví dụ: VM chạy script Ingestion). | Thấp. Tận dụng trực tiếp năng lực tính toán của Serving Data Warehouse, dễ gây nghẽn và đội chi phí compute của Warehouse. | **Cao nhất.** Storage giá rẻ được tách biệt hoàn toàn với Compute (xử lý qua các Compute engine phân tán độc lập chỉ chạy khi cần). |
| **Tính linh hoạt (Agility)** | Thấp. Khi yêu cầu nghiệp vụ thay đổi hoặc phát hiện lỗi logic cũ, phải kéo lại toàn bộ dữ liệu thô từ nguồn gốc (CDN) rất tốn thời gian. | Trung bình. Phải thực hiện biến đổi lại trên Data Warehouse, có thể gây tải lớn cho môi trường Production. | **Rất cao.** Dễ dàng sửa logic code và chạy lại (Re-run/Backfill) trực tiếp từ tầng Bronze lên Silver và Gold mà không cần chạm tới nguồn CDN. |
| **Chi phí vận hành** | Trung bình. Tốn tài nguyên CPU của máy chủ biến đổi trung gian. | Cao. Chi phí tính toán trên các Cloud Data Warehouse hiện đại thường đắt đỏ hơn nhiều so với Object Storage. | **Tối ưu nhất.** Lưu trữ thô trên Object Storage cực kỳ rẻ. Chỉ tốn chi phí compute khi kích hoạt pipeline chạy batch theo giờ/ngày/tháng. |
#### B. Lập luận lựa chọn kiến trúc: **ETLT / Medallion Architecture**
Dự án NYC Taxi quyết định lựa chọn kiến trúc **ETLT (Medallion Architecture - Bronze/Silver/Gold)** làm kiến trúc xương sống. Dưới đây là lý do tại sao kiến trúc này được chọn và các giải pháp khác bị từ chối:
1. **Tại sao không chọn ETL truyền thống?**
   - Bộ dữ liệu NYC Taxi có dung lượng lớn (~80 triệu dòng) và được cập nhật hàng tháng. Nếu dùng ETL, ta sẽ làm sạch dữ liệu (như lọc bỏ các cuốc xe có khoảng cách `trip_distance <= 0` hoặc tiền `total_amount < 0`, bỏ các cột không dùng) rồi mới nạp vào đích.
   - Giả sử trong tương lai, sếp yêu cầu phân tích thêm các cuốc xe lỗi (ví dụ: khoảng cách đi bằng 0 nhưng vẫn tính tiền) để phát hiện gian lận của tài xế. Nếu dùng ETL, các bản ghi này đã bị loại bỏ ngay từ đầu và không được lưu trữ. Ta bắt buộc phải chạy lại toàn bộ script tải dữ liệu từ máy chủ CDN của NYC TLC (gồm 24 file Parquet lớn), gây rủi ro nghẽn mạng, lỗi API nguồn và cực kỳ tốn thời gian.
   - ETL tạo ra nút thắt cổ chai (bottleneck) ở khâu biến đổi trước khi nạp, đòi hỏi máy chủ chạy ETL phải có cấu hình cực mạnh về RAM/CPU.
2. **Tại sao không chọn ELT thuần túy?**
   - ELT thường nạp trực tiếp toàn bộ dữ liệu thô vào Data Warehouse (ví dụ: Google BigQuery, Snowflake, PostgreSQL) rồi dùng các câu lệnh SQL dài để biến đổi.
   - Với quy mô ~80 triệu dòng, việc thực hiện dọn dẹp chuỗi văn bản phức tạp, xử lý định dạng thời gian (`datetime` string sang timestamp) trực tiếp trên cơ sở dữ liệu phân tích (OLAP/Serving layer) sẽ ngốn lượng tài nguyên tính toán rất lớn, làm tăng đáng kể hóa đơn chi trả cho compute engine và làm giảm tốc độ truy vấn của các báo cáo BI đang chạy đồng thời.
   - Thiếu một tầng lưu trữ tách biệt làm tăng nguy cơ hỏng cấu trúc dữ liệu nếu schema từ nguồn thay đổi đột ngột.
3. **Tại sao chọn ETLT / Medallion?**
   - **Tầng Bronze (Raw Zone):** Lưu trữ nguyên bản các file Parquet tải từ CDN và file CSV zone lookup. Không thay đổi bất kỳ trường thông tin nào. Đóng vai trò là "Single Source of Truth" (Nguồn chân lý duy nhất) giúp hệ thống có khả năng tự khôi phục (Self-healing) và chạy lại (Re-run) bất kỳ lúc nào mà không cần tải lại từ internet.
   - **Tầng Silver (Cleaned/Standardized Zone):** Nơi thực hiện các tác vụ lọc dữ liệu lỗi, chuẩn hóa kiểu dữ liệu (Cast types), trích xuất các thuộc tính thời gian phái sinh (Hour, DayOfWeek, Trip_Duration) và làm giàu dữ liệu (Data Enrichment) bằng cách JOIN với thông tin địa lý từ bảng lookup. Dữ liệu tại đây sạch sẽ, nhất quán và sẵn sàng cho mô hình hóa.
   - **Tầng Gold (Serving/Curated Zone):** Dữ liệu được cấu trúc hóa theo mô hình Snowflake Schema (Fact & Dimensions) phục vụ trực tiếp cho các Dashboard BI và các câu hỏi phân tích từ Analyst với hiệu năng tối ưu nhất.
#### C. Sơ đồ Kiến trúc Dữ liệu (Architecture Diagram)
```mermaid
graph TD
    %% Source
    subgraph Source_Layer ["1. Source Layer (Nguồn Dữ liệu)"]
        SrcParquet["NYC TLC CDN (yellow_tripdata_YYYY-MM.parquet)"]
        SrcCSV["NYC TLC Website (taxi_zone_lookup.csv)"]
    end
    %% Bronze
    subgraph Bronze_Layer ["2. Bronze Layer (Raw Zone - Object Storage)"]
        RawParquet["Raw Parquet Files (yellow_tripdata_*.parquet)"]
        RawCSV["Raw Lookup CSV (taxi_zone_lookup.csv)"]
    end
    %% Silver
    subgraph Silver_Layer ["3. Silver Layer (Cleaned & Enriched Zone)"]
        SilverCleaned["Cleaned Taxi Trips (Parquet/Delta format)"]
        SilverGeo["Cleaned Geo Reference"]
    end
    %% Gold
    subgraph Gold_Layer ["4. Gold Layer (Serving Zone - Snowflake Schema)"]
        FactTrips[("fact_taxi_trips")]
        DimLoc[("dim_locations")]
        DimBorough[("dim_boroughs")]
        DimDate[("dim_date")]
        DimTime[("dim_time")]
        DimOthers[("dim_vendors, dim_payment_types, dim_rate_codes, dim_flags")]
    end
    %% Connections & Pipelines
    SrcParquet -->|Ingestion Pipeline| RawParquet
    SrcCSV -->|Ingestion Pipeline| RawCSV
    RawParquet -->|Clean, Cast Types, Validate| SilverCleaned
    RawCSV -->|Clean, Normalize| SilverGeo
    SilverCleaned -->|Join & Map FKs| FactTrips
    SilverGeo -->|Split Locations| DimLoc
    SilverGeo -->|Split Boroughs| DimBorough
    SilverCleaned -->|Extract Date Key| DimDate
    SilverCleaned -->|Extract Time Key| DimTime
    %% Connections within Gold
    DimLoc -.->|FK| FactTrips
    DimBorough -.->|FK| DimLoc
    DimDate -.->|FK| FactTrips
    DimTime -.->|FK| FactTrips
    DimOthers -.->|FK| FactTrips
    style Source_Layer fill:#f9f9f9,stroke:#333,stroke-width:2px
    style Bronze_Layer fill:#e1f5fe,stroke:#0288d1,stroke-width:2px
    style Silver_Layer fill:#e8f5e9,stroke:#388e3c,stroke-width:2px
    style Gold_Layer fill:#fff8e1,stroke:#fbc02d,stroke-width:2px
```
---
### 2. Thiết kế Task Flow Diagram (Sơ đồ luồng công việc)
#### Task Flow 1: Đồng bộ & Khởi tạo Dữ liệu Danh mục (Dimension Ingestion & Dim-Zone Initialization)
* **Mục đích phục vụ:** Khởi tạo cấu trúc bảng chiều và nạp dữ liệu địa lý tham chiếu tĩnh từ file `taxi_zone_lookup.csv` vào tầng Gold (`dim_locations`, `dim_boroughs`).
* **Vấn đề giải quyết:**
  - **Tránh lỗi mồ côi khóa ngoại:** Đảm bảo toàn bộ 265 mã vùng Zone ID của New York đã được phân rã thành cấu trúc Snowflake hoàn chỉnh trước khi bảng Fact nạp cuốc xe đầu tiên.
  - **Tối ưu I/O:** Loại bỏ việc phải đọc, dọn dẹp và ghi đè file CSV lookup này trong mỗi chu kỳ nạp dữ liệu chuyến đi, tiết kiệm tài nguyên CPU/RAM cho compute engine.
```mermaid
flowchart TD
    Start(["1. Khởi chạy Pipeline Dimension"]) --> CheckCSV{Kiểm tra File CSV Local?}
    CheckCSV -- "Không tồn tại" --> DownloadCSV[Tải taxi_zone_lookup.csv từ CDN]
    DownloadCSV --> SaveBronze[Lưu vào Bronze Zone]
    CheckCSV -- "Đã tồn tại" --> LoadBronze[Đọc CSV từ Bronze Zone]
    SaveBronze --> LoadBronze
    LoadBronze --> CleanCSV[Clean dữ liệu: chuẩn hóa chữ, xử lý Null]
    CleanCSV --> SplitBoroughs[Trích xuất danh sách Borough duy nhất]
    SplitBoroughs --> UpsertBoroughs[Ghi đè/Upsert vào dim_boroughs]
    UpsertBoroughs --> JoinBoroughID[Map Borough Name với ID vừa sinh để lấy FK]
    CleanCSV --> JoinBoroughID
    JoinBoroughID --> UpsertLocations[Ghi đè/Upsert vào dim_locations]
    UpsertLocations --> End([Hoàn thành & Cập nhật Metadata])
```
#### Task Flow 2: Xử lý Lịch sử (Historical Ingestion / Backfill Task Flow)
* **Mục đích phục vụ:** Tải và biến đổi hồi tố toàn bộ dữ liệu lịch sử lớn (giai đoạn 2024-2025, khoảng ~80 triệu dòng).
* **Vấn đề giải quyết:**
  - **Tránh lỗi tràn bộ nhớ (Out of Memory - OOM):** Thay vì nạp tất cả 80 triệu dòng cùng lúc, Task Flow này chia nhỏ dữ liệu thành các mẻ (Batches) theo từng tháng (`YYYY-MM`), xử lý tuần tự hoặc song song có kiểm soát.
  - **Cơ chế khôi phục từ điểm lỗi (Checkpointing):** Tích hợp ghi log checkpoint trạng thái thành công cho từng tháng. Nếu tiến trình tải 24 tháng bị ngắt quãng giữa chừng (ví dụ: rớt mạng ở tháng thứ 15), khi chạy lại hệ thống sẽ tự động đọc checkpoint và tiếp tục từ tháng thứ 15 chứ không chạy lại từ tháng 1.
  - **Đảm bảo tính nhất quán (Idempotency):** Áp dụng chế độ ghi đè phân vùng (Partition Overwrite) để đảm bảo nếu chạy lại một tháng nhiều lần thì dữ liệu của tháng đó chỉ được thay thế chứ không bị nhân bản (duplicate).
```mermaid
flowchart TD
    Start(["1. Khởi chạy Backfill Pipeline"]) --> GetConfig[Đọc cấu hình khoảng thời gian: 2024-01 đến 2025-12]
    GetConfig --> GetCheckedMonths[Đọc lịch sử checkpoint: Các tháng đã xử lý thành công]
    GetCheckedMonths --> FilterPending[Lọc ra danh sách các tháng cần xử lý]
    FilterPending --> CheckLoop{Còn tháng cần xử lý?}
    CheckLoop -- "Còn" --> TargetMonth[Chọn tháng YYYY-MM tiếp theo]
    TargetMonth --> DownloadParquet[Tải yellow_tripdata_YYYY-MM.parquet từ CDN]
    DownloadParquet --> SaveRaw[Lưu file thô vào Bronze Zone]
    SaveRaw --> TransformSilver["Đọc từ Bronze -> Clean: Lọc khoảng cách <= 0, lọc ngày giờ lỗi -> Lưu Silver"]
    TransformSilver --> JoinDim["Đọc Silver -> JOIN dim_locations để lấy location_id làm khóa ngoại"]
    JoinDim --> GenFact[Tạo các cột phái sinh & định dạng schema Gold]
    GenFact --> WriteGoldFact[Ghi đè dữ liệu vào phân vùng YYYY-MM của fact_taxi_trips]
    WriteGoldFact --> UpdateCheckpoint[Ghi nhận tháng YYYY-MM đã thành công vào checkpoint log]
    UpdateCheckpoint --> CheckLoop
    CheckLoop -- "Hết" --> End([Hoàn thành toàn bộ dữ liệu lịch sử])
```
#### Task Flow 3: Cập nhật Định kỳ (Incremental Update Task Flow)
* **Mục đích phục vụ:** Định kỳ quét, tải và tích hợp dữ liệu của tháng mới nhất khi được NYC TLC công bố trên CDN.
* **Vấn đề giải quyết:**
  - **Tự động hóa hoàn toàn (Automation):** Hệ thống tự động xác định tháng tiếp theo cần nạp bằng cách truy vấn `MAX(year_month)` hiện có trong Gold layer mà không cần cấu hình thủ công bằng tay.
  - **Xử lý độ trễ công bố của nguồn (Graceful Source Latency):** Phía TLC công bố dữ liệu không có ngày giờ cố định. Task Flow này sẽ kiểm tra mã HTTP phản hồi từ CDN (ví dụ: kiểm tra file tồn tại trước khi tải). Nếu file chưa được đưa lên CDN, pipeline sẽ ghi log Warning và dừng an toàn (Graceful Exit) chứ không bắn ra lỗi hệ thống nghiêm trọng (Red Alert).
  - **Đồng bộ nóng Dimension mới (Late-Arriving Dimensions):** Trong trường hợp tháng mới chứa các mã `PULocationID` hoặc `DOLocationID` mới phát sinh (do TLC cập nhật zone mới mà local chưa có), pipeline sẽ tự động phát hiện và trigger Task Flow 1 để cập nhật bảng chiều trước khi ghi dữ liệu vào bảng Fact, đảm bảo không có cuốc xe nào bị lỗi khóa ngoại.
```mermaid
flowchart TD
    Start(["1. Trigger định kỳ hàng tháng"]) --> GetMaxMonth[Truy vấn MAX year_month hiện tại trong fact_taxi_trips]
    GetMaxMonth --> CalculateNext[Tính toán tháng tiếp theo cần tải YYYY-MM]
    CalculateNext --> CheckCDN{Thử kết nối tệp trên CDN?}
    CheckCDN -- "Chưa có file (404)" --> LogSkip["Gửi thông báo: Dữ liệu chưa công bố -> Dừng pipeline"]
    LogSkip --> End[Kết thúc an toàn]
    CheckCDN -- "Có file (200)" --> DownloadNew[Tải tệp parquet mới về máy]
    DownloadNew --> SaveBronze[Lưu vào Bronze Zone]
    SaveBronze --> CleanSilver["Clean & Validate -> Lưu vào Silver Zone"]
    CleanSilver --> VerifyDims[Kiểm tra xem có PULocationID/DOLocationID mới nào chưa có trong dim_locations không?]
    VerifyDims -- "Có ID mới" --> TriggerDimSync[Gọi Task Flow 1 để đồng bộ lại Dimension]
    TriggerDimSync --> JoinEnrich
    VerifyDims -- "Không có ID mới" --> JoinEnrich["Đọc Silver -> JOIN dim_locations lấy khóa ngoại"]
    JoinEnrich --> WriteGold[Ghi đè/Insert dữ liệu vào phân vùng mới của fact_taxi_trips]
    WriteGold --> SendSuccessAlert[Gửi thông báo thành công Slack/Email]
    SendSuccessAlert --> End
```


# CHƯƠNG 3: LỰA CHỌN CÔNG CỤ VÀ SƠ ĐỒ THÀNH PHẦN

### 1. Phân tích & Lựa chọn Công cụ (Tool Selection Matrix)

Dưới góc độ kỹ thuật của một chuyên gia thiết kế hệ thống dữ liệu, việc lựa chọn công cụ không chỉ dựa trên mức độ phổ biến, mà phải dựa trên đặc điểm dữ liệu (~80 triệu dòng, cập nhật dạng batch định kỳ) và bài toán nghiệp vụ cần giải quyết.

Dưới đây là bảng ma trận so sánh chi tiết và lập luận lựa chọn công cụ cho từng tầng trong hệ thống:

| Cấu phần hệ thống | Công cụ được chọn | Các giải pháp thay thế xem xét | Lý do lựa chọn công cụ & Lý do từ chối giải pháp khác |
|---|---|---|---|
| **Thu thập Dữ liệu (Ingestion Layer)** | **Custom Python Script (Requests/Urllib) trên Airflow** | 1. Airbyte / Fivetran<br>2. Apache NiFi | - **Lý do chọn:** Nguồn dữ liệu là link HTTP công khai từ CDN của NYC TLC. Một script Python đơn giản sử dụng thư viện tiêu chuẩn để tải file Parquet/CSV là cực kỳ tối ưu, nhẹ, không mất chi phí bản quyền và dễ chạy local VM.<br>- **Lý do từ chối:** Airbyte/Fivetran là các ETL/ELT tool mạnh cho các ứng dụng SaaS/Database, nhưng đòi hỏi cài đặt container nặng và tốn phí (với Fivetran) chỉ để tải file HTTP tĩnh. Apache NiFi quá cồng kềnh, tốn RAM cho tác vụ kéo file đơn giản này. |
| **Định dạng Lưu trữ (Storage Format)** | **Delta Lake** | 1. Plain Parquet<br>2. Apache Iceberg<br>3. Apache Hudi | - **Lý do chọn:** Delta Lake tích hợp sâu sắc với Apache Spark. Delta cung cấp tính năng **ACID Transactions** (tránh hỏng dữ liệu khi ghi lỗi), **Schema Enforcement** (ép kiểu dữ liệu nhất quán) và đặc biệt hỗ trợ cơ chế **Dynamic Partition Overwrite** - cực kỳ quan trọng để ghi đè an toàn các phân vùng tương ứng ở Silver/Gold layer.<br>- **Lý do từ chối:** Plain Parquet không có tính năng ACID, khi ghi đè một phần nếu lỗi mạng sẽ làm hỏng toàn bộ partition; Parquet cũng không hỗ trợ tính năng ghi đè động an toàn như Delta. Iceberg rất tốt nhưng cấu hình Catalog phức tạp hơn Delta khi chạy trên môi trường Spark cục bộ. Hudi tối ưu cho streaming tần suất cao, không cần thiết cho batch monthly. |
| **Engine Xử lý (Compute Engine)** | **Apache Spark (PySpark)** | 1. Pandas (Python)<br>2. Polars (Python)<br>3. DuckDB | - **Lý do chọn:** Quy mô dữ liệu ~80 triệu dòng. PySpark là engine xử lý dữ liệu phân tán chuẩn công nghiệp, hỗ trợ cơ chế **Out-of-core compute** (tự động tràn đĩa khi RAM đầy để tránh crash), và cơ chế **Broadcast Hash Join** để tối ưu hóa JOIN bảng lookup zone nhỏ vào bảng Fact khổng lồ mà không gây shuffle dữ liệu trên mạng.<br>- **Lý do từ chối:** Pandas là in-memory single-threaded, sẽ ngay lập tức bị lỗi **Out-Of-Memory (OOM)** khi xử lý backfill 2 năm dữ liệu lịch sử trên máy cá nhân. Polars và DuckDB xử lý trên một node rất nhanh, nhưng không có khả năng mở rộng phân tán (Horizontal Scaling) tốt khi dữ liệu vượt ngưỡng một máy và hệ sinh thái liên kết với Delta Lake/Iceberg không mạnh mẽ bằng Spark. |
| **Điều phối & Lập lịch (Orchestration)** | **Apache Airflow** | 1. Cron Job / Bash Script<br>2. Prefect<br>3. Dagster | - **Lý do chọn:** Airflow là tiêu chuẩn vàng của Data Orchestration. Hỗ trợ định nghĩa cấu trúc pipeline dưới dạng **DAG bằng code Python**, có giao diện UI trực quan để giám sát, theo dõi log và quản lý cơ chế **Retry/Alert** tự động khi các task tải dữ liệu từ CDN bị lỗi mạng.<br>- **Lý do từ chối:** Cron Job quá thô sơ, không có giao diện giám sát, không tự động quản lý dependencies và không có cơ chế retry tự động khi lỗi. Prefect và Dagster rất tốt và hiện đại nhưng Airflow có cộng đồng lớn nhất, lượng operator đa dạng và độ tin cậy doanh nghiệp đã được kiểm chứng lâu năm. |
| **Lưu trữ Phục vụ (Serving Database)** | **PostgreSQL** | 1. SQLite<br>2. ClickHouse<br>3. Cloud DW (Snowflake/BigQuery) | - **Lý do chọn:** PostgreSQL là RDBMS mã nguồn mở mạnh mẽ, bảo mật tốt, dễ triển khai cục bộ và hỗ trợ đầy đủ các ràng buộc khóa ngoại để xây dựng Snowflake Schema ở Gold Layer. Nó cung cấp tốc độ truy vấn ổn định cho các công cụ BI (như Metabase, PowerBI, Tableau) khi kết nối lấy dữ liệu báo cáo.<br>- **Lý do từ chối:** SQLite không hỗ trợ ghi đồng thời (concurrency) tốt khi có nhiều phiên truy vấn từ BI tool. ClickHouse là OLAP database cực mạnh nhưng cài đặt trên Windows/Local phức tạp. Cloud DW (Snowflake/BigQuery) đòi hỏi chi phí đám mây và kết nối internet liên tục, không phù hợp cho môi trường phát triển cục bộ (Local Development). |

---

### 2. Nghiên cứu & Thiết kế DAGs (Directed Acyclic Graphs)

Một trong những câu hỏi phổ biến khi xây dựng hệ thống dữ liệu là: **DAGs có phải là thứ bắt buộc phải có trong một dự án Data Engineering không?**

Dưới góc nhìn chuyên gia, câu trả lời cần được chia làm hai khía cạnh: **Về mặt khái niệm (Conceptual)** và **Về mặt công cụ (Tooling/Implementation)**.

#### A. Về mặt khái niệm: **BẮT BUỘC**
* **Khái niệm DAG:** Directed Acyclic Graph là Đồ thị có hướng và không có chu trình. Trong đó, mỗi tác vụ (Task) là một đỉnh (Node) và mối quan hệ phụ thuộc giữa các tác vụ là các cạnh có hướng (Edges). Tính chất "không chu trình" đảm bảo dữ liệu đi một chiều từ nguồn tới đích và không bị quay đầu lại.
* **Tại sao bắt buộc phải có tính chất DAG?**
  - **Tránh vòng lặp vô hạn:** Nếu hệ thống xuất hiện một chu trình (ví dụ: Task A cần dữ liệu từ Task B, Task B cần dữ liệu từ Task C, và Task C lại cần kết quả từ Task A), pipeline sẽ bị rơi vào trạng thái bế tắc (Deadlock) hoặc chạy vô hạn, tiêu tốn tài nguyên vô ích mà không bao giờ hoàn thành.
  - **Ràng buộc phụ thuộc logic (Topological Ordering):** Dữ liệu địa lý (Dimension) bắt buộc phải nạp và làm sạch thành công trước thì dữ liệu chuyến đi (Fact) mới có thể JOIN để ánh xạ khóa ngoại. Do đó, logic xử lý luôn có tính tuần tự, định hình một cấu trúc DAG tự nhiên.
  - **Đảm bảo tính nhất quán (Consistency):** Giúp kiểm soát luồng đi của dữ liệu, biết chính xác bước nào chạy trước, bước nào chạy sau để đảm bảo dữ liệu ở các tầng Silver/Gold luôn nhất quán tại bất kỳ thời điểm nào.

#### B. Về mặt công cụ triển khai: **PHỤ THUỘC VÀO CÔNG CỤ LỰA CHỌN**
Bạn hoàn toàn có thể xây dựng một dự án dữ liệu mà **không cần cài đặt các công cụ quản lý DAG chuyên nghiệp** (như Airflow). Tuy nhiên, điều này sẽ tạo ra các thách thức lớn trong vận hành:

1. **Nếu không dùng công cụ quản lý DAG (Implicit DAG - DAG ẩn):**
   - Nhà phát triển có thể viết một chuỗi các script Python và gọi tuần tự bằng một file bash script lớn hoặc cron job (ví dụ: `python ingest.py && python clean.py && python model.py`).
   - *Vấn đề phát sinh:* Không thể chạy song song các task độc lập (ví dụ: tải các file Parquet tháng khác nhau cùng lúc); nếu một task ở giữa bị lỗi, hệ thống không tự động dừng các task sau, dẫn đến ghi đè dữ liệu rỗng; không có giao diện đồ họa để xem trực quan luồng công việc; rất khó cấu hình cơ chế tự động thử lại (Retry) khi gặp lỗi mạng tạm thời.
2. **Nếu dùng công cụ quản lý DAG chuyên nghiệp (Explicit DAG - DAG hiển ngôn):**
   - Khi sử dụng Apache Airflow, ta định nghĩa cấu trúc DAG trực tiếp trong code Python (`task1 >> task2 >> [task3, task4]`).
   - *Lợi ích:* Airflow tự động tính toán đồ thị phụ thuộc để tối ưu hóa việc chạy song song (Parallel execution); tự động lưu lịch sử chạy (Run history) và trạng thái của từng tác vụ; tự động chạy lại các tác vụ lỗi theo cấu hình (Exponential backoff retry); cung cấp giao diện trực quan cho đội ngũ vận hành dễ dàng phát hiện điểm nghẽn (bottleneck).

*Kết luận:* Tính chất DAG là bắt buộc về mặt logic trong mọi dự án Data Engineering. Tuy nhiên, việc sử dụng một công cụ lập lịch DAG hiển ngôn (như Apache Airflow) là một **tiêu chuẩn bắt buộc (Best Practice)** để đưa hệ thống lên môi trường Production chạy ổn định và dễ bảo trì.

---

### 3. Sơ đồ các thành phần hệ thống (Component Diagrams)

Dưới đây là các sơ đồ chi tiết biểu diễn hệ thống bằng ngôn ngữ Mermaid.js:

#### Sơ đồ A: ETLT / Medallion Tools Diagram (Mối liên kết giữa các công cụ)
Sơ đồ biểu diễn cách các công cụ được lựa chọn tương tác và luân chuyển dữ liệu qua các tầng Medallion:

```mermaid
graph LR
    %% Data Source
    Src["NYC TLC CDN<br>(Cloudfront Server)"] -->|Download via urllib/requests| Raw["Bronze Layer (Raw)<br>(Tệp Parquet/CSV thô cục bộ)"]

    %% Compute Processing
    Raw -->|PySpark Clean & Cast| Silver["Silver Layer (Cleaned)<br>(Định dạng Delta Lake)"]
    Silver -->|PySpark Join & Transform| GoldFiles["Gold Layer (Modeled Files)<br>(Delta Lake Snowflake schema)"]
    
    %% Serving Database
    GoldFiles -->|PySpark Postgres Connector| Postgres[("PostgreSQL DB - Serving Layer Database")]
    Postgres -->|Kết nối SQL / JDBC| BI["BI Tools & BI Analyst<br>(Báo cáo/Dashboard)"]

    %% Orchestration Layer
    subgraph Orchestration ["Tầng Điều phối (Orchestration Layer)"]
        Airflow{{"Apache Airflow Engine"}}
    end
    
    Airflow -.->|Trigger Ingestion| Raw
    Airflow -.->|Trigger Clean Job| Silver
    Airflow -.->|Trigger Modeling Job| GoldFiles
    Airflow -.->|Trigger Write Job| Postgres

    style Src fill:#eceff1,stroke:#607d8b,stroke-width:2px
    style Raw fill:#e1f5fe,stroke:#0288d1,stroke-width:2px
    style Silver fill:#e8f5e9,stroke:#388e3c,stroke-width:2px
    style GoldFiles fill:#fff8e1,stroke:#fbc02d,stroke-width:2px
    style Postgres fill:#efe5fd,stroke:#7c4dff,stroke-width:2px
    style BI fill:#fce4ec,stroke:#e91e63,stroke-width:2px
    style Orchestration fill:#fafafa,stroke:#9e9e9e,stroke-dasharray: 5 5
```

#### Sơ đồ B: ETLT / Medallion BPMN Diagram (Quy trình vận hành doanh nghiệp)
Sơ đồ BPMN dưới dạng Swimlanes biểu diễn trách nhiệm và luồng quy trình của các thành phần tham gia hệ thống:

```mermaid
flowchart TB
    %% Swimlane Source
    subgraph Lane_Source ["1. Lane: NYC TLC CDN (Nguồn dữ liệu)"]
        SourceFile["File dữ liệu Parquet / CSV mới sẵn sàng"]
    end

    %% Swimlane Airflow
    subgraph Lane_Orchestrator ["2. Lane: Apache Airflow (Điều phối hệ thống)"]
        StartTask["Trigger Lịch chạy định kỳ"] --> CheckCDN{"Kiểm tra kết nối file mới"}
        CheckCDN -- "File tồn tại (HTTP 200)" --> TriggerIngest["Gọi task tải dữ liệu"]
        CheckCDN -- "File chưa có (HTTP 404)" --> SkipRun["Ghi log cảnh báo & Dừng an toàn"]
        
        TriggerIngest --> MonitorIngest{"Đợi Ingestion hoàn thành"}
        MonitorIngest -- "Thành công" --> TriggerClean["Gọi task PySpark làm sạch"]
        MonitorIngest -- "Thất bại" --> RetryAlert["Gửi cảnh báo lỗi Slack/Email"]
        
        TriggerClean --> MonitorClean{"Đợi Clean hoàn thành"}
        MonitorClean -- "Thành công" --> TriggerModel["Gọi task PySpark mô hình hóa"]
        MonitorClean -- "Thất bại" --> RetryAlert
        
        TriggerModel --> MonitorModel{"Đợi ghi dữ liệu Gold"}
        MonitorModel -- "Thành công" --> SuccessAlert["Gửi Alert thành công Slack"]
        MonitorModel -- "Thất bại" --> RetryAlert
    end

    %% Swimlane PySpark
    subgraph Lane_Compute ["3. Lane: PySpark Engine (Xử lý kỹ thuật)"]
        DownloadRaw["Tải file thô về local directory (Bronze)"]
        CleanJob["Đọc Bronze -> Lọc dữ liệu -> Cast types -> Lưu Silver Delta"]
        ModelJob["Đọc Silver Delta -> JOIN Dimensions -> Ghi đè Gold Fact"]
    end

    %% Swimlane Consumer
    subgraph Lane_Consumer ["4. Lane: BI Dashboard & Consumer (Tiêu thụ dữ liệu)"]
        EndUser["BI Analyst truy vấn báo cáo & Cập nhật Dashboard KPIs"]
    end

    %% Process Connections
    CheckCDN -->|HTTP GET Request| SourceFile
    TriggerIngest -->|Kích hoạt script Python| DownloadRaw
    DownloadRaw -->|Tạo checkpoint hoàn thành| MonitorIngest
    
    TriggerClean -->|Kích hoạt PySpark Clean| CleanJob
    CleanJob -->|Ghi file Silver Delta| MonitorClean
    
    TriggerModel -->|Kích hoạt PySpark Model| ModelJob
    ModelJob -->|Ghi dữ liệu vào Postgres DB| MonitorModel
    
    ModelJob -.->|Đồng bộ dữ liệu phục vụ| EndUser

    style Lane_Source fill:#eceff1,stroke:#607d8b
    style Lane_Orchestrator fill:#fff3e0,stroke:#ff9800
    style Lane_Compute fill:#e8f5e9,stroke:#4caf50
    style Lane_Consumer fill:#fce4ec,stroke:#e91e63
```


#### Sơ đồ C: Data Flow Diagram (DFD - Sơ đồ luồng dữ liệu chi tiết)
Sơ đồ biểu diễn cách dữ liệu đi qua các tiến trình xử lý (Processes) và thay đổi trạng thái trong các kho lưu trữ (Data Stores):

```mermaid
flowchart TD
    %% Source & Consumer
    TLC[("NYC TLC CDN - HTTP Source")]
    BI["BI Dashboards - Metabase / PowerBI"]

    %% Processes
    P1["Process 1.0: Quy trình Tải & Ingest Dữ liệu"]
    P2["Process 2.0: Quy trình Làm sạch & Chuẩn hóa"]
    P3["Process 3.0: Quy trình Khớp khóa & Tạo Fact/Dims"]
    P4["Process 4.0: Quy trình Đọc Serving & Kết xuất báo cáo"]

    %% Data Stores
    DS1[("DS-1 Bronze: Thư mục Data Raw - Parquet / CSV")]
    DS2[("DS-2 Silver: Thư mục Data Cleaned - Delta Lake")]
    DS3[("DS-3 Gold: Serving Database - PostgreSQL")]

    %% Flows
    TLC -->|yellow_tripdata_*.parquet / taxi_zone_lookup.csv| P1
    P1 -->|Lưu file gốc, không đổi schema| DS1
    
    DS1 -->|Đọc file Parquet/CSV thô| P2
    P2 -->|Lọc bản ghi lỗi, cast định dạng date/time, xử lý Null| DS2
    
    DS2 -->|Đọc dữ liệu chuyến đi sạch| P3
    P3 -->|Tạo Surrogate Key, Map FKs, sinh các dimension tĩnh và phân rã CSV, sau đó ghi đè| DS3
    
    DS3 -->|Cung cấp Schema Snowflake - Fact và Dimensions| P4
    P4 -->|Kết xuất bảng tổng hợp KPIs, biểu đồ xu hướng| BI

    style TLC fill:#f5f5f5,stroke:#9e9e9e
    style BI fill:#f5f5f5,stroke:#9e9e9e
    style P1 fill:#e8f5e9,stroke:#4caf50
    style P2 fill:#e8f5e9,stroke:#4caf50
    style P3 fill:#e8f5e9,stroke:#4caf50
    style P4 fill:#e8f5e9,stroke:#4caf50
    style DS1 fill:#e1f5fe,stroke:#0288d1
    style DS2 fill:#e1f5fe,stroke:#0288d1
    style DS3 fill:#efe5fd,stroke:#7c4dff
```
