import os
import sys
import urllib.request

def show_progress(block_num, block_size, total_size):
    """Callback function để hiển thị phần trăm tiến trình tải tệp."""
    downloaded = block_num * block_size
    percent = int(downloaded * 100 / total_size) if total_size > 0 else 0
    # Giới hạn in ra màn hình để tránh làm tràn terminal
    sys.stdout.write(f"\r   Tiến độ: {percent}% [{downloaded}/{total_size} bytes]")
    sys.stdout.flush()

def download_nyc_data():
    # Định nghĩa thư mục đích để lưu file Parquet thô
    script_dir = os.path.dirname(os.path.abspath(__file__))
    workspace_dir = os.path.dirname(os.path.dirname(script_dir))
    output_dir = os.path.join(workspace_dir, "data", "raw")
    os.makedirs(output_dir, exist_ok=True)

    # Tải file lookup taxi zone nếu chưa có
    lookup_file = os.path.join(output_dir, "taxi_zone_lookup.csv")
    if not os.path.exists(lookup_file):
        print("[+] Đang tải taxi_zone_lookup.csv...")
        try:
            urllib.request.urlretrieve("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv", lookup_file)
            print("[ Thành công ] Đã tải taxi_zone_lookup.csv")
        except Exception as e:
            print(f"[ Lỗi ] Không thể tải taxi_zone_lookup.csv: {e}")

    # Cấu hình năm và tháng muốn tải
    # (Khuyên dùng: Tải trước năm 2024 để thử nghiệm, sau đó thêm 2025 khi cần)
    years = [2025]
    months = range(1, 13)  # Tải từ tháng 1 đến tháng 12

    base_url = "https://d37ci6vzurychx.cloudfront.net/trip-data"

    print("=== BẮT ĐẦU QUY TRÌNH TẢI DỮ LIỆU NYC YELLOW TAXI ===")
    print(f"Đường dẫn lưu tệp: {output_dir}\n")

    for year in years:
        for month in months:
            month_str = f"{month:02d}"
            file_name = f"yellow_tripdata_{year}-{month_str}.parquet"
            download_url = f"{base_url}/{file_name}"
            destination_path = os.path.join(output_dir, file_name)

            # Bỏ qua nếu file đã được tải trước đó
            if os.path.exists(destination_path):
                print(f"[-] File {file_name} đã tồn tại ở local. Bỏ qua tải xuống.")
                continue

            print(f"[+] Đang tải {file_name}...")
            try:
                # Sử dụng thư viện tiêu chuẩn urllib để tải file kèm thanh hiển thị tiến độ
                urllib.request.urlretrieve(download_url, destination_path, reporthook=show_progress)
                print(f"\n[ Thành công ] Đã lưu vào {destination_path}\n")
            except Exception as e:
                # Tránh dừng luồng khi gặp tháng chưa công bố (ví dụ: các tháng cuối năm 2025 hoặc 2026 chưa có dữ liệu)
                print(f"\n[ Bỏ qua ] Không thể tải {file_name}. Có thể tháng này chưa được TLC công bố. Chi tiết lỗi: {e}\n")

    print("=== QUY TRÌNH TẢI DỮ LIỆU HOÀN THÀNH ===")

if __name__ == "__main__":
    download_nyc_data()
