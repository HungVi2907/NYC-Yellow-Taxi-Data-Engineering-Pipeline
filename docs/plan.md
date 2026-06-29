# KẾ HOẠCH TRIỂN KHAI DỰ ÁN (DATA PIPELINE LIFECYCLE)
## GIAI ĐOẠN 1: ĐẶC TẢ NGHIỆP VỤ & PHÂN TÍCH DỮ LIỆU THÔ (REQUIREMENTS & DATA DISCOVERY)
_Giai đoạn nền móng: Hiểu bài toán kinh doanh, cấu trúc dữ liệu và mô hình hóa thông tin trước khi xây dựng hạ tầng._
- **Chương 1: Khảo sát nguồn dữ liệu (Data Sourcing & Ingestion Discovery)**
    - **Mục 1:** Định nghĩa Dataset (Bản chất dữ liệu Telematics là gì?) và đặc tả cơ chế kết nối luồng (Streaming Read/API Call) hoàn toàn miễn phí (0đ).
    - **Mục 2:** Phân tích dữ liệu dưới **Góc nhìn Data (Data Analytics Perspective)**: Khám phá các thông tin tiềm ẩn (Potential Insights) mà tập dữ liệu sở hữu.
	    - đưa ra các business requirements. trong mỗi requirement lại có các câu hỏi nhỏ để làm rõ được các vấn đề
    - **Mục 3:** Phân tích dữ liệu dưới **Góc nhìn Kỹ sư (Data Engineering Perspective)**:
        - Đặc tả khối lượng dữ liệu (Data Volume), tần suất và định dạng lưu trữ thực tế (Parquet/Delta).
        - Cơ chế giả lập: Nếu dữ liệu tải về dạng file, phương án tối ưu để tổ chức lại vào hệ cơ sở dữ liệu nhằm giả lập một hệ thống Backend gọi API thực thụ là gì?
- **Chương 2: Đặc tả yêu cầu nghiệp vụ (Business Requirements Specification)**
    - Đóng vai trò là một Data Engineer tiếp nhận đề bài từ Sếp hoặc Đội ngũ Phân tích dữ liệu (Data Analyst).
    - Cấu trúc hóa các bài toán lớn thành các **Yêu cầu kỹ thuật chi tiết (Technical Requirements)**: Mỗi bài toán nghiệp vụ chính sẽ được bóc tách thành các câu hỏi truy vấn nhỏ (Sub-queries) để làm rõ vấn đề cần giải quyết.
    - Xác định rõ ràng: Những trường dữ liệu (Features/Columns) cụ thể nào sẽ được dùng làm nguyên liệu để giải quyết từng yêu cầu nghiệp vụ trên.
- **Chương 3: Mô hình hóa dữ liệu (Data Modeling)**
    - Thiết kế kiến trúc lưu trữ dữ liệu (Database Schema Design) cho tầng giả lập Backend API.
    - Lựa chọn và thiết kế **Mô hình hóa dữ liệu tầng kho lưu trữ (Data Warehouse/Lakehouse Modeling)** (Ví dụ: Star Schema / Snowflake Schema với các bảng Fact và Dimension) để tối ưu hóa hiệu năng truy vấn cho tầng ứng dụng đầu cuối.
## GIAI ĐOẠN 2: THIẾT KẾ KIẾN TRÚC HỆ THỐNG & LUỒNG CÔNG VIỆC (SYSTEM ARCHITECTURE DESIGN)
_Giai đoạn vẽ blueprint: Định hình cách thức dữ liệu di chuyển, biến đổi và các bước thực thi một cách tổng quan (Agnostic Design - Chưa phụ thuộc vào công cụ)._
- **Mục 1: Sơ đồ kiến trúc ETL/ELT tổng quan (High-Level Architecture Diagram)**
    - Vẽ luồng đi tổng thể của dữ liệu từ Nguồn thô (Source) -> Vùng đệm (Staging/Bronze) -> Vùng làm sạch (Cleaned/Silver) -> Tầng phân tích (Business/Gold) -> Tầng ứng dụng (Serving).
- **Mục 2: Sơ đồ luồng công việc (Task Flow Diagram)**
    - Định nghĩa trật tự thực thi logic của các tác vụ xử lý (Ví dụ: Tác vụ kiểm tra dữ liệu thô phải hoàn thành thành công thì tác vụ làm sạch mới được kích hoạt).
## GIAI ĐOẠN 3: LỰA CHỌN CÔNG CỤ VÀ THIẾT KẾ CHI TIẾT (TECHNOLOGY MAPPING & LOW-LEVEL DESIGN)
_Giai đoạn đưa công nghệ vào bản vẽ: Xác định rõ "Ai" sẽ làm việc "Gì" và quản lý luồng tự động hóa ra sao._
- **Mục 1: Sơ đồ thành phần công nghệ (Component Mapping Diagram)**
    - Ánh xạ các công cụ được lựa chọn (Azure VM, Databricks, PySpark, OpenShift) vào sơ đồ kiến trúc ở Giai đoạn 2. Giải thích rõ lý do chọn (Trade-off Analysis).
- **Mục 2: Sơ đồ luồng dữ liệu chi tiết (Detailed Data Flow Diagram)**
    - Mô tả chi tiết dữ liệu biến đổi như thế nào qua từng hàm code, các trường dữ liệu thay đổi định dạng ra sao.
- **Mục 3: Mô hình hóa quy trình nghiệp vụ (ETL/ELT BPMN Diagram)**
    - Sử dụng chuẩn BPMN để vẽ quy trình xử lý dữ liệu dưới góc nhìn quy trình vận hành của doanh nghiệp.
- **Mục 4: Thiết kế đồ thị tuần tự tác vụ (DAGs Design - Directed Acyclic Graphs)**
    - _Nghiên cứu & Phản biện kỹ thuật:_ DAGs (Đồ thị tuần tự không chu trình) có phải là thứ bắt buộc trong mọi dự án Data Engineer?
    - _Làm rõ:_ DAGs là một **tư duy cốt lõi bắt buộc** trong Data Engineering để quản lý sự phụ thuộc của tác vụ (Task Dependency). Tuy nhiên, cách hiện thực hóa nó phụ thuộc vào công cụ: Nếu dùng Apache Airflow, DAG được viết bằng mã Python; nếu dùng Databricks, DAG được cấu hình thông qua Databricks Workflows (Job Orchestration). Dự án này sẽ thiết kế khung DAG để sẵn sàng cho việc tự động hóa.
## GIAI ĐOẠN 4: TRIỂN KHAI VÀ VẬN HÀNH (IMPLEMENTATION & DEPLOYMENT)
_Giai đoạn viết code, đóng gói và đưa hệ thống lên môi trường giả lập Production._
- **Mục 1:** Viết mã nguồn Ingestion và xây dựng Database/API cho tầng giả lập Backend.
- **Mục 2:** Viết mã nguồn PySpark biến đổi dữ liệu theo mô hình Medallion (Bronze -> Silver -> Gold).
- **Mục 3:** Đóng gói ứng dụng đầu cuối bằng Docker và cấu hình file `deployment.yaml` để triển khai lên hệ thống OpenShift Local.
- **Mục 4:** Thiết lập cơ chế tự động hóa điều phối luồng (Orchestration) và kiểm thử toàn diện hệ thống (End-to-End Testing).
