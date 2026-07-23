import os
import sys
import socket
import urllib.request
import urllib.error

# Timeout mặc định cho mỗi kết nối HTTP (giây)
DOWNLOAD_TIMEOUT = 60
# Kích thước khối đọc dữ liệu (128 KB)
CHUNK_SIZE = 128 * 1024

def download_with_progress(url, dest_path):
    """
    Tải file từ URL xuống dest_path với chunked download và timeout tường minh.
    In tiến trình tại các mốc 0%, 25%, 50%, 75%, 100% với ký tự newline
    để Airflow stream log đúng cách (readline-based).
    """
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=DOWNLOAD_TIMEOUT) as response:
            total_size = int(response.headers.get("Content-Length", 0))
            downloaded = 0
            reported_milestones = set()

            print(f"   Bắt đầu tải. Kích thước: {total_size // 1024 // 1024} MB" if total_size else "   Bắt đầu tải (kích thước không xác định).")
            sys.stdout.flush()

            with open(dest_path, "wb") as f:
                while True:
                    chunk = response.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    f.write(chunk)
                    downloaded += len(chunk)

                    if total_size > 0:
                        percent = int(downloaded * 100 / total_size)
                        for milestone in [25, 50, 75, 100]:
                            if percent >= milestone and milestone not in reported_milestones:
                                reported_milestones.add(milestone)
                                print(f"   Tiến độ: {milestone}% ({downloaded // 1024 // 1024} MB / {total_size // 1024 // 1024} MB)")
                                sys.stdout.flush()

        return True

    except urllib.error.HTTPError as e:
        if e.code == 404:
            print(f"   [!] HTTP 404: File không tồn tại trên CDN (tháng này có thể chưa được TLC phát hành).")
        else:
            print(f"   [!] Lỗi HTTP {e.code}: {e.reason}")
        sys.stdout.flush()
        return False

    except (socket.timeout, urllib.error.URLError) as e:
        print(f"   [!] Lỗi kết nối hoặc timeout ({DOWNLOAD_TIMEOUT}s): {e}")
        sys.stdout.flush()
        return False

    except Exception as e:
        print(f"   [!] Lỗi không xác định khi tải: {e}")
        sys.stdout.flush()
        return False


def is_valid_parquet(file_path):
    """Kiểm tra xem tệp có đúng định dạng Parquet hợp lệ (bắt đầu và kết thúc bằng b'PAR1') hay không."""
    if not os.path.exists(file_path) or os.path.getsize(file_path) < 12:
        return False
    try:
        with open(file_path, "rb") as f:
            header = f.read(4)
            f.seek(-4, os.SEEK_END)
            footer = f.read(4)
        return header == b"PAR1" and footer == b"PAR1"
    except Exception:
        return False


def download_nyc_data():
    # Định nghĩa thư mục đích để lưu file Parquet thô
    script_dir = os.path.dirname(os.path.abspath(__file__))
    workspace_dir = os.path.dirname(os.path.dirname(script_dir))
    output_dir = os.path.join(workspace_dir, "data", "raw")
    os.makedirs(output_dir, exist_ok=True)

    # Tải file lookup taxi zone nếu chưa có hoặc bị hỏng
    lookup_file = os.path.join(output_dir, "taxi_zone_lookup.csv")
    if not os.path.exists(lookup_file):
        print("[+] Đang tải taxi_zone_lookup.csv...")
        sys.stdout.flush()
        success = download_with_progress(
            "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv",
            lookup_file
        )
        if success:
            print("[ Thành công ] Đã tải taxi_zone_lookup.csv")
        else:
            print("[ Lỗi ] Không thể tải taxi_zone_lookup.csv")
        sys.stdout.flush()

    # Cấu hình năm và tháng muốn tải
    years = [2025]
    months = range(1, 13)  # Tải từ tháng 1 đến tháng 12

    base_url = "https://d37ci6vzurychx.cloudfront.net/trip-data"

    print("=== BẮT ĐẦU QUY TRÌNH TẢI DỮ LIỆU NYC YELLOW TAXI ===")
    print(f"Đường dẫn lưu tệp: {output_dir}")
    sys.stdout.flush()

    for year in years:
        for month in months:
            month_str = f"{month:02d}"
            file_name = f"yellow_tripdata_{year}-{month_str}.parquet"
            download_url = f"{base_url}/{file_name}"
            destination_path = os.path.join(output_dir, file_name)

            # Kiểm tra xem file local đã tồn tại và HỢP LỆ chưa
            if os.path.exists(destination_path):
                if is_valid_parquet(destination_path):
                    print(f"[-] File {file_name} đã tồn tại và hợp lệ. Bỏ qua tải xuống.")
                    sys.stdout.flush()
                    continue
                else:
                    print(f"[!] Phát hiện file {file_name} bị hỏng ở local. Đang xóa để tải lại...")
                    sys.stdout.flush()
                    os.remove(destination_path)

            temp_path = destination_path + ".tmp"
            print(f"[+] Đang tải {file_name}...")
            sys.stdout.flush()

            success = download_with_progress(download_url, temp_path)

            if success:
                os.rename(temp_path, destination_path)
                # Xác minh chất lượng file ngay sau khi tải
                if is_valid_parquet(destination_path):
                    print(f"[ Thành công ] Đã lưu và xác minh hợp lệ: {file_name}")
                else:
                    os.remove(destination_path)
                    print(f"[ Bỏ qua ] Tệp {file_name} tải về bị hỏng hoặc CDN trả về lỗi HTML/XML. Đã tự động xóa.")
            else:
                # Dọn dẹp file tạm nếu có lỗi
                if os.path.exists(temp_path):
                    os.remove(temp_path)
                print(f"[ Bỏ qua ] Không thể tải {file_name}. Có thể tháng này chưa được TLC công bố hoặc rớt mạng.")

            sys.stdout.flush()

    print("=== QUY TRÌNH TẢI DỮ LIỆU HOÀN THÀNH ===")
    sys.stdout.flush()


if __name__ == "__main__":
    download_nyc_data()
