# crawl_historical_daily.py - CHẾ ĐỘ NỐI DỮ LIỆU NGÀY (1D) - CHỈ LẤY CLOSE PRICE (_price)
import time
import requests
import pandas as pd
from datetime import datetime, timedelta, timezone
from minio import Minio
from io import BytesIO
import os
from dotenv import load_dotenv

load_dotenv(dotenv_path='./.env_crawler')

# --- CẤU HÌNH CRAWL VÀ MINIO ---
NUM_COINS = 200
BINANCE_API_URL = "https://api.binance.com/api/v3/klines"
MINIO_OUTPUT_FILENAME = "crypto_prices/historical_daily_prices_binance.csv"
RATE_LIMIT_DELAY = 1.0

# THIẾT LẬP INTERVAL MỚI VĨNH VIỄN
NEW_INTERVAL = '1d' 

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY")
bucket = os.environ.get("MINIO_BUCKET")

# --- KẾT NỐI VÀ LẤY SYMBOL ---
def setup_minio():
    """Thiết lập kết nối MinIO và trả về client."""
    if not all([MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, bucket]):
        print("❌ THIẾU CẤU HÌNH MINIO: Không thể kết nối.")
        exit(1)

    try:
        minio_client = Minio(
            MINIO_ENDPOINT,
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            secure=False
        )
        if not minio_client.bucket_exists(bucket):
            minio_client.make_bucket(bucket)
        return minio_client
    except Exception as e:
        print(f"Lỗi kết nối MinIO: {e}")
        exit(1)

def get_top_symbols(num_coins):
    """Lấy danh sách ID Top N coin từ CoinGecko, chuyển thành Binance Symbols."""
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Lấy danh sách Top {num_coins} Coin IDs...")
    url_coingecko = "https://api.coingecko.com/api/v3/coins/markets"
    params = {"vs_currency": "usd", "order": "market_cap_desc", "per_page": num_coins, "page": 1}

    try:
        r = requests.get(url_coingecko, params=params, timeout=20)
        r.raise_for_status()

        symbols = []
        seen_symbols = set()

        for coin in r.json():
            coin_symbol = coin['symbol'].upper()
            if coin_symbol in ['USDT', 'USDC', 'DAI', 'BUSD', 'TUSD']:
                continue
            symbol = coin_symbol + 'USDT'

            if symbol not in seen_symbols:
                symbols.append(symbol)
                seen_symbols.add(symbol)
        return symbols
    except Exception as e:
        print(f"❌ Lỗi lấy Coin IDs từ CoinGecko: {e}")
        return []

# --- HÀM TẢI DỮ LIỆU (CHỈ LẤY CLOSE 1D) ---
def fetch_binance_history(symbol, start_timestamp):
    """Tải giá đóng cửa (Close) nến 1d cho một Symbol từ Binance."""

    all_klines = []
    start_ms = int(start_timestamp.timestamp() * 1000)

    while True:
        params = {
            "symbol": symbol,
            "interval": NEW_INTERVAL, # Cố định 1d
            "startTime": start_ms,
            "limit": 1000
        }

        try:
            r = requests.get(BINANCE_API_URL, params=params, timeout=30)
            r.raise_for_status()
            klines = r.json()

            if not klines:
                break

            all_klines.extend(klines)

            last_close_time = klines[-1][6]
            start_ms = last_close_time + 1

            if len(klines) < 1000:
                break

            time.sleep(RATE_LIMIT_DELAY)

        except Exception as e:
            if 'r' in locals() and r.status_code == 400:
                print(f"    ⚠️ Bỏ qua {symbol}. Lỗi 400 (Không niêm yết hoặc startTime quá sớm).")
                break 
            print(f"    ❌ Lỗi tải lịch sử {symbol}: {e}")
            break

    if not all_klines:
        return None

    df = pd.DataFrame(all_klines, columns=[
        'Open time', 'Open', 'High', 'Low', 'Close', 'Volume', 'Close time',
        'Quote asset volume', 'Number of trades', 'Taker buy base asset volume',
        'Taker buy quote asset volume', 'Ignore'
    ])
    
    # Ép kiểu dữ liệu cho cột Close
    df['Close'] = pd.to_numeric(df['Close'], errors='coerce')
    
    # CHÈN THÔNG TIN NGÀY VÀO INDEX (Chỉ ngày, không có giờ)
    df['Date'] = pd.to_datetime(df['Open time'], unit='ms', utc=True).dt.strftime('%Y-%m-%d')
    
    # CHỈ GIỮ LẠI CỘT CLOSE
    df = df[['Date', 'Close']].set_index('Date')
    
    # Đặt tên cột theo Symbol_price
    df.rename(columns={'Close': f'{symbol}_price'}, inplace=True)
    
    # Loại bỏ dữ liệu trùng lặp index (giữ lại cái mới nhất)
    df = df[~df.index.duplicated(keep='last')]
    
    return df

# --- HÀM TẢI FILE CŨ VÀ KHỐI CHẠY CHÍNH ---
def get_existing_data(minio_client):
    """Tải DataFrame cũ từ MinIO."""
    try:
        existing = minio_client.get_object(bucket, MINIO_OUTPUT_FILENAME)
        # Đọc file CSV cũ dưới dạng chuỗi để tránh lỗi kiểu dữ liệu
        old_df = pd.read_csv(existing, index_col='Date', dtype=str) 
        return old_df
    except Exception:
        return None

# --- KHỐI CHẠY CHÍNH ---
def main_historical_crawl():
    minio_client = setup_minio()
    df_existing = get_existing_data(minio_client)
    
    print("-" * 50)
    print(f"CHẾ ĐỘ: Nối dữ liệu NGÀY ({NEW_INTERVAL}) - Chỉ lấy giá Đóng cửa (dùng cột _price).")

    # 1. Xác định thời điểm bắt đầu crawl (Ngày sau ngày cuối cùng đã lưu)
    start_date = datetime(2001, 1, 1).replace(tzinfo=timezone.utc)
    
    if df_existing is not None and not df_existing.empty:
        last_index_str = df_existing.index[-1]
        
        try:
            # Nếu Index có giờ (từ lần chạy 1h trước), chỉ lấy phần ngày
            last_date_only = pd.to_datetime(last_index_str, utc=True).normalize().replace(tzinfo=timezone.utc)
            start_date = last_date_only + timedelta(days=1)
        except Exception:
            # Nếu Index chỉ là ngày (YYYY-MM-DD)
            try:
                last_date_only = datetime.strptime(last_index_str, '%Y-%m-%d').replace(tzinfo=timezone.utc)
                start_date = last_date_only + timedelta(days=1)
            except ValueError:
                print(f"    ⚠️ Không thể phân tích index cuối cùng '{last_index_str}'. Bắt đầu từ đầu.")

    print(f"Bắt đầu crawl từ ngày: {start_date.strftime('%Y-%m-%d')}...")

    # 2. Lấy danh sách Symbols
    symbols = get_top_symbols(NUM_COINS)
    if not symbols: return

    # 3. Tiến hành crawl và hợp nhất
    df_raw_list = []
    for i, symbol in enumerate(symbols):
        print(f"Đang xử lý {i+1}/{len(symbols)}: {symbol}...")
        df_coin = fetch_binance_history(symbol, start_date)
        if df_coin is not None:
            df_raw_list.append(df_coin)

    if not df_raw_list:
        print("Không có dữ liệu mới nào được crawl thành công.")
        return

    # Hợp nhất tất cả các coin mới (daily) thành một DataFrame duy nhất (Chỉ chứa cột _price)
    df_new_daily = df_raw_list[0]
    for df_coin in df_raw_list[1:]:
        df_new_daily = df_new_daily.join(df_coin, how='outer')
        
    # 4. Nối dữ liệu mới vào file cũ
    if df_existing is not None:
        # Lấy tên cột chính xác từ file cũ
        existing_cols = df_existing.columns.tolist()
        
        # Dùng reindex để ép DataFrame ngày mới có cùng cấu trúc cột với file cũ.
        df_new_reindexed = df_new_daily.reindex(columns=existing_cols)
        
        # Nối dữ liệu: DỮ LIỆU CŨ + DỮ LIỆU MỚI
        df_final = pd.concat([df_existing, df_new_reindexed])
        
        # Loại bỏ các hàng trùng lặp index (nếu có)
        df_final = df_final[~df_final.index.duplicated(keep='last')].sort_index()

        new_entries = df_final.index.difference(df_existing.index)
        print(f"✅ Nối hoàn tất. Thêm {len(new_entries)} entry Ngày mới. Tổng số dòng: {len(df_final)}")
    else:
        # Nếu không có file cũ, đây là file Ngày đầu tiên
        df_final = df_new_daily.sort_index()
        print(f"✅ Tải lịch sử Ngày hoàn tất. Tổng số dòng: {len(df_final)}")

    # 5. Lưu vào MinIO
    csv_buffer = BytesIO()
    # Fill NaN bằng chuỗi rỗng để MinIO không bị lỗi kiểu dữ liệu
    df_final.fillna('', inplace=True) 
    df_final.to_csv(csv_buffer, index=True)
    csv_buffer.seek(0)

    minio_client.put_object(
        bucket, MINIO_OUTPUT_FILENAME, data=csv_buffer,
        length=csv_buffer.getbuffer().nbytes, content_type="text/csv"
    )
    print(f"🚀 Dữ liệu đã được lưu thành công vào MinIO: {MINIO_OUTPUT_FILENAME}")
    print("-" * 50)

if __name__ == "__main__":
    main_historical_crawl()
