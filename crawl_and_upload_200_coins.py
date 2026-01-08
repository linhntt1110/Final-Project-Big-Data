# crawl_and_upload_top_200_coins.py (Phiên bản đã mở rộng lên 200 coin)
import time, requests, pandas as pd
from datetime import datetime, timezone
from minio import Minio
from io import BytesIO
import os

# --- CẤU HÌNH CRAWL ---
NUM_COINS_TO_FETCH = 200 # Đặt số lượng coin mong muốn (Tối đa 250 cho CoinGecko Free API)
# TÊN FILE OUTPUT ĐÃ ĐƯỢC CHỈNH SỬA ĐỂ KHỚP VỚI 200 COIN
MINIO_OUTPUT_FILENAME = f"crypto_prices/market_data_top_{NUM_COINS_TO_FETCH}_coins.csv"


# --- CẤU HÌNH MINIO: ĐỌC TỪ BIẾN MÔI TRƯỜNG ---
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY")
bucket = os.environ.get("MINIO_BUCKET")

# Kết nối MinIO bằng thông tin từ biến môi trường
minio_client = None
try:
    # BẮT BUỘC: Kiểm tra tất cả biến có tồn tại không
    if not all([MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, bucket]):
        print("❌ THIẾU CẤU HÌNH MINIO: Không thể kết nối.")
        exit(1)
        
    minio_client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False 
    )
    if not minio_client.bucket_exists(bucket):
        minio_client.make_bucket(bucket)
except Exception as e:
    print(f"Lỗi kết nối/cấu hình MinIO: {e}")
    exit(1)

# --- KHÔNG SỬ DỤNG DANH SÁCH CỨNG NỮA ---
# Danh sách được tự động lấy từ API theo Market Cap

# --- HÀM CRAWL DỮ LIỆU (LẤY TOP N COIN) ---
def fetch_prices_and_market_data():
    """Lấy 6 chỉ số của TOP N coin theo Market Cap."""
    url = "https://api.coingecko.com/api/v3/coins/markets"

    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": NUM_COINS_TO_FETCH, # Lấy số lượng lớn
        "page": 1,
    }
    try:
        r = requests.get(url, params=params, timeout=20) 
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print(f"API error: {e}")
        return None

# --- HÀM LƯU TRỮ VÀ CẬP NHẬT FILE ---
def save_to_minio(df):
    
    csv_buffer = BytesIO()

    # Logic để đọc file cũ, nối data mới vào, và ghi lại
    try:
        # Tải file cũ về
        existing = minio_client.get_object(bucket, MINIO_OUTPUT_FILENAME)
        old_df = pd.read_csv(existing)
        # Nối dữ liệu mới vào
        combined_df = pd.concat([old_df, df], ignore_index=True)
        combined_df.to_csv(csv_buffer, index=False)
        print(f"    ✅ Đã nối {len(df)} dòng mới. Tổng số dòng: {len(combined_df)}")
    except Exception:
        # Nếu không có file cũ (lần chạy đầu tiên), ghi file mới
        df.to_csv(csv_buffer, index=False)
        print(f"    ✅ Đã tạo file mới với {len(df)} dòng.")

    csv_buffer.seek(0)
    minio_client.put_object(bucket, MINIO_OUTPUT_FILENAME, data=csv_buffer,
                             length=csv_buffer.getbuffer().nbytes,
                             content_type="text/csv")

# --- KHỐI LỆNH CHẠY CHÍNH ---
data = fetch_prices_and_market_data()

if not data:
    exit(1) # Thoát nếu lỗi API

timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
record = {"timestamp": timestamp}

# Định nghĩa các chỉ số cần trích xuất
metrics_map = {
    "current_price": "price",
    "market_cap": "market_cap",
    "total_volume": "24h_volume",
    "price_change_percentage_24h": "24h_change_pct",
    "high_24h": "24h_high",
    "low_24h": "24h_low"
}

# Xử lý và định dạng dữ liệu (Lặp qua LIST)
coin_ids_crawled = []
for coin_data in data:
    coin_id = coin_data.get('id')
    coin_ids_crawled.append(coin_id)
    
    for api_key, record_key in metrics_map.items():
        value = coin_data.get(api_key, None)
        record[f"{coin_id}_{record_key}"] = value

df = pd.DataFrame([record])
save_to_minio(df)

num_metrics = (df.shape[1] - 1)

print(f"[{timestamp}] Uploaded {num_metrics} data points for {len(coin_ids_crawled)} coins to MinIO.")

