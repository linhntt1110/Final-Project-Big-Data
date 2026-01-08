from minio import Minio
import numpy as np
import io
import base64
from flask import Flask, send_from_directory, jsonify, request
from flask_cors import CORS
import threading
import time
import json
import traceback
from datetime import datetime, timedelta
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns
import plotly.graph_objects as go
import plotly.express as px
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, col, count, max as spark_max, min as spark_min, stddev, 
    lag, when, round as spark_round, lit, upper, trim, to_timestamp,
    expr, sum as spark_sum, abs as spark_abs, coalesce, isnan, isnull
)
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, StringType, TimestampType, IntegerType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, DecisionTreeRegressor, RandomForestRegressor, GBTRegressor
from pyspark.ml.regression import LinearRegressionModel, DecisionTreeRegressionModel, RandomForestRegressionModel, GBTRegressionModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml import PipelineModel
import os
import shutil 
import tempfile 
import zipfile 
import warnings
import matplotlib.dates as mdates
warnings.filterwarnings('ignore')

app = Flask(__name__, template_folder='templates')
CORS(app)

# Config MinIO
MINIO_ENDPOINT = "13.237.195.28:9000"
MINIO_ACCESS_KEY = "bankuser"
MINIO_SECRET_KEY = "BankPass123!"
BUCKET_NAME = "nhom8"
FOLDER_PATH = "crypto_prices/"
FOLDER_PATH2 = "crypto_results/"
FILE_NAME = "market_data_top_200_coins.csv"
METADATA_FILE_NAME = "crypto_metadata_details_top200.csv"
DAILY_PRICES_FILE_NAME = "historical_daily_prices_binance.csv"
BEST_MODEL = "best_model_results.csv"

SPARK_PACKAGES = "org.apache.hadoop:hadoop-aws:3.4.1,com.amazonaws:aws-java-sdk-bundle:1.12.367"

COIN_LIST = [
    ('bitcoin', 'BTC', 'Bitcoin'), ('ethereum', 'ETH', 'Ethereum'),
    ('binancecoin', 'BNB', 'Binance Coin'), ('solana', 'SOL', 'Solana'),
    ('cardano', 'ADA', 'Cardano'), ('dogecoin', 'DOGE', 'Dogecoin'),
    ('tron', 'TRX', 'TRON'), ('chainlink', 'LINK', 'Chainlink'),
    ('stellar', 'XLM', 'Stellar'), ('litecoin', 'LTC', 'Litecoin')
]

COIN_ID_TO_SYMBOL = {}
COIN_SYMBOL_TO_ID = {}
COIN_ID_TO_NAME = {}
COIN_ALL_IDS = []

# Cache - Now using Spark DataFrames
cached_data = None
cached_historical_df = None  # PySpark DataFrame
cached_daily_historical_df = None  # PySpark DataFrame
last_update = None
spark_session = None
cached_analysis = None
cached_charts = {}
cached_ml_results = None
cached_metadata_df = None  # PySpark DataFrame
cached_signals = {}

# CONFIDENCE THRESHOLD
CONFIDENCE_THRESHOLD = 50

# Set plot style
sns.set_style("darkgrid")
plt.rcParams['figure.facecolor'] = '#0B0E11'
plt.rcParams['axes.facecolor'] = '#161A1E'
plt.rcParams['text.color'] = '#EAECEF'
plt.rcParams['axes.labelcolor'] = '#EAECEF'
plt.rcParams['xtick.color'] = '#848E9C'
plt.rcParams['ytick.color'] = '#848E9C'
plt.rcParams['grid.color'] = '#2B3139'

# --- UTILS & INITIALIZATION ---

def init_spark():
    """Initialize Spark Session"""
    global spark_session
    try:
        print("[SPARK] Initializing Spark Session...")
        spark_session = SparkSession.builder \
            .appName("CryptoAnalysis") \
            .master("local[*]") \
            .config("spark.jars.packages", SPARK_PACKAGES) \
            .config("spark.hadoop.fs.s3a.endpoint", f"http://{MINIO_ENDPOINT}") \
            .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.fast.upload", "true") \
            .config("spark.hadoop.fs.s3a.client.factory.impl", "org.apache.hadoop.fs.s3a.MinioS3ClientFactory") \
            .config("spark.driver.memory", "2g") \
            .config("spark.network.timeout", "600s") \
            .config("spark.executor.heartbeatInterval", "60s") \
            .config("spark.storage.blockManagerTimeoutInterval", "120s") \
            .getOrCreate()
        spark_session.sparkContext.setLogLevel("ERROR")
        print("[SPARK] ✓ Initialized successfully")
        return True
    except Exception as e:
        print(f"[SPARK] ✗ Error: {e}")
        return False

def get_minio_client():
    return Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)

def fig_to_base64(fig):
    """Convert matplotlib figure to base64 string"""
    buf = io.BytesIO()
    fig.savefig(buf, format='png', dpi=100, bbox_inches='tight', facecolor='#0B0E11')
    buf.seek(0)
    img_base64 = base64.b64encode(buf.read()).decode('utf-8')
    plt.close(fig)
    return f"data:image/png;base64,{img_base64}"

def extract_all_coin_ids(df_spark):
    """Extract all coin IDs from Spark DataFrame columns"""
    all_ids = set()
    for col_name in df_spark.columns:
        if col_name.endswith('_price'):
            coin_id = col_name.replace('_price', '')
            if coin_id != 'timestamp':
                all_ids.add(coin_id)
    return list(all_ids)

def load_metadata_from_minio():
    """Load crypto metadata from MinIO using Spark"""
    global COIN_ID_TO_SYMBOL, COIN_SYMBOL_TO_ID, COIN_ID_TO_NAME, cached_metadata_df
    
    COIN_ID_TO_SYMBOL = {id: symbol for id, symbol, name in COIN_LIST}
    COIN_SYMBOL_TO_ID = {symbol: id for id, symbol, name in COIN_LIST}
    COIN_ID_TO_NAME = {id: name for id, symbol, name in COIN_LIST}
    
    try:
        print(f"[METADATA] Loading metadata from MinIO: {METADATA_FILE_NAME}...")
        client = get_minio_client()
        response = client.get_object(BUCKET_NAME, FOLDER_PATH + METADATA_FILE_NAME)
        data_bytes = response.read()
        response.close()
        response.release_conn()

        with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
            tmp.write(data_bytes)
            tmp_path = tmp.name

        spark = SparkSession.builder.getOrCreate()
        
        meta_df = spark.read.option("encoding", "UTF-8") \
                            .option("header", "true") \
                            .option("inferSchema", "true") \
                            .option("multiLine", "true") \
                            .option("escape", '"') \
                            .csv(tmp_path)

        print(f"[METADATA] Detected columns: {meta_df.columns}")

        rename_map = {
            'id': 'coin_id', 'coin': 'coin_id', 'coinid': 'coin_id',
            'symbol': 'symbol', 'ticker': 'symbol',
            'name': 'name', 'coin_name': 'name'
        }
        for old_col, new_col in rename_map.items():
            if old_col in meta_df.columns and new_col not in meta_df.columns:
                meta_df = meta_df.withColumnRenamed(old_col, new_col)

        required_cols = ['coin_id', 'symbol']
        missing_cols = [c for c in required_cols if c not in meta_df.columns]
        
        if missing_cols:
            print(f"[METADATA] ✗ Missing required columns: {missing_cols}")
            print("[METADATA] ⚠ Using fallback COIN_LIST data only")
            return False

        if meta_df.count() > 0:
            meta_df = meta_df.dropna(subset=['coin_id', 'symbol'])
            meta_df = meta_df.withColumn('symbol', upper(trim(col('symbol'))))
            meta_df = meta_df.withColumn('coin_id', trim(col('coin_id')))
            
            if 'name' in meta_df.columns:
                meta_df = meta_df.withColumn('name', when(col('name').isNotNull(), trim(col('name'))).otherwise(col('coin_id')))
            else:
                meta_df = meta_df.withColumn('name', col('coin_id'))

            cached_metadata_df = meta_df.cache()

            rows = meta_df.select('coin_id', 'symbol', 'name').collect()
            for row in rows:
                coin_id = row['coin_id'].lower()
                symbol = row['symbol'].upper()
                name = row['name']
                COIN_ID_TO_SYMBOL[coin_id] = symbol
                COIN_SYMBOL_TO_ID[symbol] = coin_id
                COIN_ID_TO_NAME[coin_id] = name

            print(f"[METADATA] ✓ Loaded {len(rows)} records. Updated mappings with {len(COIN_ID_TO_SYMBOL)} total coins.")
            return True
        else:
            print("[METADATA] ✗ Metadata file is empty.")
            return False

    except Exception as e:
        print(f"[METADATA] ✗ Error loading metadata: {e}")
        traceback.print_exc()
        print("[METADATA] ⚠ Using fallback COIN_LIST data only")
        return False

def load_historical_data():
    """Load and cache historical DataFrame from MinIO - PURE PYSPARK"""
    global cached_historical_df, COIN_ALL_IDS, COIN_ID_TO_SYMBOL, COIN_SYMBOL_TO_ID, COIN_ID_TO_NAME, spark_session
    
    load_metadata_from_minio()
    
    try:
        print("[DATA] Reloading FULL historical data...")
        client = get_minio_client()
        response = client.get_object(BUCKET_NAME, FOLDER_PATH + FILE_NAME)
        data_bytes = response.read()
        response.close()
        response.release_conn()
        
        with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
            tmp.write(data_bytes)
            tmp_path = tmp.name
        
        df = spark_session.read.option("header", "true") \
                               .option("inferSchema", "true") \
                               .csv(tmp_path)
        
        if df.count() > 0:
            if 'timestamp' in df.columns:
                df = df.withColumn('timestamp', to_timestamp(col('timestamp')))

            cached_historical_df = df.cache()
            COIN_ALL_IDS = extract_all_coin_ids(df)
            
            for coin_id in COIN_ALL_IDS:
                if coin_id not in COIN_ID_TO_SYMBOL:
                    symbol = coin_id.upper()
                    COIN_ID_TO_SYMBOL[coin_id] = symbol
                    COIN_SYMBOL_TO_ID[symbol] = coin_id
                    COIN_ID_TO_NAME[coin_id] = coin_id.capitalize()
            
            print(f"[DATA] ✓ Loaded {df.count()} records. Found {len(COIN_ALL_IDS)} total coin IDs.")
            return True
        else:
            print("[DATA] ✗ Loaded 0 records.")
            return False
            
    except Exception as e:
        print(f"[DATA] ✗ Error loading historical data: {e}")
        traceback.print_exc()
        return False

def load_daily_historical_data():
    """Load daily historical DataFrame from MinIO - PURE PYSPARK"""
    global cached_daily_historical_df, COIN_ID_TO_SYMBOL, COIN_SYMBOL_TO_ID, COIN_ID_TO_NAME, spark_session
    try:
        print(f"[DAILY_DATA] Loading daily historical data: {DAILY_PRICES_FILE_NAME}...")
        client = get_minio_client()
        response = client.get_object(BUCKET_NAME, FOLDER_PATH + DAILY_PRICES_FILE_NAME)
        data_bytes = response.read()
        response.close()
        response.release_conn()
        
        with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
            tmp.write(data_bytes)
            tmp_path = tmp.name
        
        df = spark_session.read.option("header", "true") \
                               .option("inferSchema", "true") \
                               .csv(tmp_path)
        
        if df.count() > 0:
            if 'Date' in df.columns:
                df = df.withColumn('Date', to_timestamp(col('Date')))
                df = df.filter(col('Date').isNotNull())
            
            df = df.dropDuplicates(['Date'])
            df = df.orderBy('Date')
            
            cached_daily_historical_df = df.cache()
            
            for col_name in df.columns:
                if col_name.endswith('_price'):
                    symbol = col_name.replace('_price', '')
                    coin_id = symbol.lower()
                    
                    if symbol.endswith('USDT'):
                        base_symbol = symbol.replace('USDT', '')
                        if base_symbol in COIN_SYMBOL_TO_ID:
                             coin_id = COIN_SYMBOL_TO_ID[base_symbol]
                             symbol = base_symbol
                        else:
                            coin_id = base_symbol.lower()
                            COIN_ID_TO_SYMBOL[coin_id] = base_symbol
                            COIN_SYMBOL_TO_ID[base_symbol] = coin_id
                            COIN_ID_TO_NAME[coin_id] = base_symbol.capitalize()

            print(f"[DAILY_DATA] ✓ Loaded {df.count()} daily records after cleaning.")
            return True
        else:
            print("[DAILY_DATA] ✗ Loaded 0 daily records.")
            return False
            
    except Exception as e:
        print(f"[DAILY_DATA] ✗ Error loading daily historical data: {e}. Trace: {traceback.format_exc()}")
        return False

def load_best_model_mapping():
    """Load best model mapping from MinIO - PURE PYSPARK"""
    try:
        client = get_minio_client()
        response = client.get_object(BUCKET_NAME, FOLDER_PATH2 + BEST_MODEL)
        data_bytes = response.read()
        response.close()
        response.release_conn()
        
        with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
            tmp.write(data_bytes)
            tmp_path = tmp.name
        
        df = spark_session.read.option("header", "true").csv(tmp_path)
        
        df = df.withColumn('Symbol', expr("replace(Coin, 'USDT', '')"))
        df = df.withColumn('FullSymbol', col('Coin'))
        
        rows = df.select('FullSymbol', 'Best_Model', 'Symbol').collect()
        
        best_model_map = {}
        for row in rows:
            best_model_map[row['FullSymbol']] = row['Best_Model']
            best_model_map[row['Symbol']] = row['Best_Model']
        
        print(f"[BEST_MODEL] ✓ Loaded mapping for {len(best_model_map)//2} coins (dual key support)")
        return best_model_map
    except Exception as e:
        print(f"[BEST_MODEL] ✗ Error: {e}")
        return {}

# --- TRADING SIGNALS ---

def create_textual_explanation(signal_data):
    """Generates detailed explanation for trading signal"""
    ind = signal_data['indicators']
    signal = signal_data['signal']
    confidence = signal_data['confidence']
    buy_score = signal_data.get('buy_score', 0)
    sell_score = signal_data.get('sell_score', 0)
    indicator_signals = ind.get('indicator_signals', {})
    
    explanation = []
    
    if signal == 'HOLD':
        return "Tín hiệu không rõ ràng - các chỉ báo trái chiều nhau, nên giữ quan sát."
    
    direction = "MUA (Bullish)" if signal == 'BUY' else "BÁN (Bearish)"
    
    explanation.append(f"### Tín Hiệu {direction}\n")
    explanation.append(f"**Độ Tin Cậy: {confidence}%**\n")
    explanation.append(f"**Tổng Điểm: BUY={buy_score} | SELL={sell_score} | Net={buy_score-sell_score}**\n")
    
    explanation.append("#### 📊 Phân Tích Chi Tiết Từng Chỉ Báo:\n")
    
    price = ind.get('price', 0.0)
    ema12 = ind.get('ema12', 0.0)
    ema26 = ind.get('ema26', 0.0)
    macd_hist = ind.get('macd_hist', 0.0)
    rsi = ind.get('rsi', 50.0)
    sma20 = ind.get('sma20', 0.0)
    bb_upper = ind.get('bb_upper', 0.0)
    bb_lower = ind.get('bb_lower', 0.0)
    
    # RSI
    rsi_signal = indicator_signals.get('RSI', 'NEUTRAL')
    if rsi_signal == 'BUY':
        explanation.append(f"• **RSI (Trọng số: 25)** = {rsi:.1f} → **BUY** 🟢\n")
        explanation.append(f"  RSI < 30 (oversold), thị trường đã bán quá mức, khả năng phục hồi cao.\n")
    elif rsi_signal == 'SELL':
        explanation.append(f"• **RSI (Trọng số: 25)** = {rsi:.1f} → **SELL** 🔴\n")
        explanation.append(f"  RSI > 70 (overbought), thị trường đã mua quá mức, có thể điều chỉnh.\n")
    else:
        explanation.append(f"• **RSI (Trọng số: 25)** = {rsi:.1f} → **NEUTRAL** ⚪\n")
        explanation.append(f"  RSI trong vùng trung lập (30-70), không có tín hiệu rõ ràng.\n")
    
    # MACD
    macd_signal = indicator_signals.get('MACD', 'NEUTRAL')
    if macd_signal == 'BUY':
        explanation.append(f"• **MACD (Trọng số: 25)** Histogram = {macd_hist:.4f} → **BUY** 🟢\n")
        explanation.append(f"  Histogram dương, động lượng tăng đang mạnh lên.\n")
    elif macd_signal == 'SELL':
        explanation.append(f"• **MACD (Trọng số: 25)** Histogram = {macd_hist:.4f} → **SELL** 🔴\n")
        explanation.append(f"  Histogram âm, động lượng giảm đang mạnh lên.\n")
    else:
        explanation.append(f"• **MACD (Trọng số: 25)** Histogram = {macd_hist:.4f} → **NEUTRAL** ⚪\n")
        explanation.append(f"  Histogram gần 0, động lượng không rõ ràng.\n")
    
    # EMA Cross
    ema_signal = indicator_signals.get('EMA', 'NEUTRAL')
    if ema_signal == 'BUY':
        explanation.append(f"• **EMA Cross (Trọng số: 20)** EMA12=${ema12:.2f} > EMA26=${ema26:.2f} → **BUY** 🟢\n")
        explanation.append(f"  Golden Cross, xu hướng tăng ngắn hạn được xác nhận.\n")
    elif ema_signal == 'SELL':
        explanation.append(f"• **EMA Cross (Trọng số: 20)** EMA12=${ema12:.2f} < EMA26=${ema26:.2f} → **SELL** 🔴\n")
        explanation.append(f"  Death Cross, xu hướng giảm ngắn hạn được xác nhận.\n")
    else:
        explanation.append(f"• **EMA Cross (Trọng số: 20)** EMA12=${ema12:.2f} ≈ EMA26=${ema26:.2f} → **NEUTRAL** ⚪\n")
        explanation.append(f"  Hai đường EMA giao nhau, xu hướng chưa rõ.\n")
    
    # Bollinger Bands
    bb_signal = indicator_signals.get('Bollinger', 'NEUTRAL')
    if bb_signal == 'BUY':
        explanation.append(f"• **Bollinger Bands (Trọng số: 15)** Giá=${price:.2f} gần BB Lower=${bb_lower:.2f} → **BUY** 🟢\n")
        explanation.append(f"  Giá chạm/gần dải dưới BB, thường báo hiệu bật lại.\n")
    elif bb_signal == 'SELL':
        explanation.append(f"• **Bollinger Bands (Trọng số: 15)** Giá=${price:.2f} gần BB Upper=${bb_upper:.2f} → **SELL** 🔴\n")
        explanation.append(f"  Giá chạm/gần dải trên BB, thường báo hiệu điều chỉnh.\n")
    else:
        explanation.append(f"• **Bollinger Bands (Trọng số: 15)** Giá=${price:.2f} trong vùng ${bb_lower:.2f}-${bb_upper:.2f} → **NEUTRAL** ⚪\n")
        explanation.append(f"  Giá trong vùng trung tính của BB.\n")
    
    # SMA20
    sma_signal = indicator_signals.get('SMA20', 'NEUTRAL')
    if sma_signal == 'BUY':
        explanation.append(f"• **SMA20 (Trọng số: 15)** Giá=${price:.2f} > SMA20=${sma20:.2f} → **BUY** 🟢\n")
        explanation.append(f"  Giá trên SMA20, xu hướng tăng được xác nhận.\n")
    elif sma_signal == 'SELL':
        explanation.append(f"• **SMA20 (Trọng số: 15)** Giá=${price:.2f} < SMA20=${sma20:.2f} → **SELL** 🔴\n")
        explanation.append(f"  Giá dưới SMA20, xu hướng giảm được xác nhận.\n")
    else:
        explanation.append(f"• **SMA20 (Trọng số: 15)** Giá=${price:.2f} ≈ SMA20=${sma20:.2f} → **NEUTRAL** ⚪\n")
        explanation.append(f"  Giá gần SMA20, xu hướng chưa rõ.\n")
    
    explanation.append(f"\n#### 🎯 Kết Luận:\n")
    explanation.append(f"**Công thức tính Confidence:**\n")
    explanation.append(f"- Tổng trọng số BUY: {buy_score}\n")
    explanation.append(f"- Tổng trọng số SELL: {sell_score}\n")
    explanation.append(f"- Net Score = |{buy_score} - {sell_score}| = {abs(buy_score - sell_score)}\n")
    explanation.append(f"- Confidence = Net Score / 100 * 100% = **{confidence}%**\n\n")
    
    if confidence >= 70:
        explanation.append(f"Tín hiệu **{signal}** mạnh với {confidence}% tin cậy. Đây là cơ hội giao dịch tốt với nhiều chỉ báo hỗ trợ.")
    elif confidence >= 50:
        explanation.append(f"Tín hiệu **{signal}** khá tốt với {confidence}% tin cậy. Phần lớn chỉ báo hỗ trợ xu hướng này.")
    else:
        explanation.append(f"Tín hiệu **{signal}** yếu với {confidence}% tin cậy. Nên chờ xác nhận thêm hoặc quản lý rủi ro chặt chẽ.")
    
    return '\n'.join(explanation)

def calculate_technical_indicators_pyspark(coin_id):
    """Calculate technical indicators using PySpark"""
    global cached_historical_df
    
    if cached_historical_df is None:
        return None
    
    try:
        price_col = f'{coin_id}_price'
        if price_col not in cached_historical_df.columns:
            return None
        
        df = cached_historical_df.select('timestamp', col(price_col).alias('price'))
        df = df.filter(col('price').isNotNull())
        
        if df.count() < 50:
            return None
        
        if 'timestamp' in df.columns:
            df = df.withColumn('timestamp', to_timestamp(col('timestamp')))
        
        df = df.filter(col('timestamp').isNotNull())
        
        if df.count() < 50:
            return None
        
        df = df.orderBy('timestamp')
        
        windowSpec = Window.orderBy('timestamp')
        
        df = df.withColumn('prev_price', lag('price', 1).over(windowSpec))
        
        window12 = Window.orderBy('timestamp').rowsBetween(-11, 0)
        window26 = Window.orderBy('timestamp').rowsBetween(-25, 0)
        
        df = df.withColumn('ema12', avg('price').over(window12))
        df = df.withColumn('ema26', avg('price').over(window26))
        
        df = df.withColumn('macd', col('ema12') - col('ema26'))
        
        window9 = Window.orderBy('timestamp').rowsBetween(-8, 0)
        df = df.withColumn('signal_line', avg('macd').over(window9))
        df = df.withColumn('macd_hist', col('macd') - col('signal_line'))
        
        window20 = Window.orderBy('timestamp').rowsBetween(-19, 0)
        df = df.withColumn('sma20', avg('price').over(window20))
        df = df.withColumn('std20', stddev('price').over(window20))
        df = df.withColumn('bb_upper', col('sma20') + (col('std20') * 2))
        df = df.withColumn('bb_lower', col('sma20') - (col('std20') * 2))
        
        df = df.withColumn('price_change', col('price') - col('prev_price'))
        df = df.withColumn('gain', when(col('price_change') > 0, col('price_change')).otherwise(0))
        df = df.withColumn('loss', when(col('price_change') < 0, -col('price_change')).otherwise(0))
        
        window14 = Window.orderBy('timestamp').rowsBetween(-13, 0)
        df = df.withColumn('avg_gain', avg('gain').over(window14))
        df = df.withColumn('avg_loss', avg('loss').over(window14))
        
        df = df.withColumn('rs', when(col('avg_loss') == 0, 100.0).otherwise(col('avg_gain') / col('avg_loss')))
        df = df.withColumn('rsi', 100 - (100 / (1 + col('rs'))))
        
        df = df.withColumn('rsi', coalesce(col('rsi'), lit(50.0)))
        df = df.withColumn('rsi', when(col('rsi') < 0, 0).when(col('rsi') > 100, 100).otherwise(col('rsi')))
        
        return df
        
    except Exception as e:
        print(f"[SIGNALS] Error calculating indicators for {coin_id}: {e}")
        traceback.print_exc()
        return None

def generate_trading_signal(indicators_df):
    """
    ENHANCED TRADING SIGNAL - Weighted Score System using PySpark
    """
    if indicators_df is None or indicators_df.count() == 0:
        return {
            'signal': 'HOLD',
            'confidence': 0,
            'indicators': {},
            'explanation': 'Không đủ dữ liệu để phân tích.'
        }
    
    latest = indicators_df.orderBy(col('timestamp').desc()).first()
    
    def safe_get(key, default=0.0):
        val = latest[key] if key in latest.__fields__ else None
        if val is None or (isinstance(val, float) and np.isnan(val)):
            return default
        return float(val)
    
    price = safe_get('price', 0)
    ema12 = safe_get('ema12', price)
    ema26 = safe_get('ema26', price)
    macd = safe_get('macd', 0)
    signal_line = safe_get('signal_line', 0)
    macd_hist = safe_get('macd_hist', 0)
    rsi = safe_get('rsi', 50)
    bb_upper = safe_get('bb_upper', price)
    bb_lower = safe_get('bb_lower', price)
    sma20 = safe_get('sma20', price)
    
    if price == 0 or ema12 == 0 or ema26 == 0:
        return {'signal': 'HOLD', 'confidence': 0, 'indicators': {}, 'explanation': 'Dữ liệu không đủ.'}
    
    weights = {
        'RSI': 25,
        'MACD': 25,
        'EMA': 20,
        'Bollinger': 15,
        'SMA20': 15
    }
    
    indicator_signals = {}
    
    rsi = max(0, min(100, rsi))
    if rsi < 30:
        indicator_signals['RSI'] = 'BUY'
    elif rsi > 70:
        indicator_signals['RSI'] = 'SELL'
    else:
        indicator_signals['RSI'] = 'NEUTRAL'
    
    if macd_hist > 0:
        indicator_signals['MACD'] = 'BUY'
    elif macd_hist < 0:
        indicator_signals['MACD'] = 'SELL'
    else:
        indicator_signals['MACD'] = 'NEUTRAL'
    
    if ema12 > ema26:
        indicator_signals['EMA'] = 'BUY'
    elif ema12 < ema26:
        indicator_signals['EMA'] = 'SELL'
    else:
        indicator_signals['EMA'] = 'NEUTRAL'
    
    if bb_lower > 0 and bb_upper > 0:
        if price <= bb_lower * 1.02:
            indicator_signals['Bollinger'] = 'BUY'
        elif price >= bb_upper * 0.98:
            indicator_signals['Bollinger'] = 'SELL'
        else:
            indicator_signals['Bollinger'] = 'NEUTRAL'
    else:
        indicator_signals['Bollinger'] = 'NEUTRAL'
    
    if sma20 > 0:
        if price > sma20:
            indicator_signals['SMA20'] = 'BUY'
        elif price < sma20:
            indicator_signals['SMA20'] = 'SELL'
        else:
            indicator_signals['SMA20'] = 'NEUTRAL'
    else:
        indicator_signals['SMA20'] = 'NEUTRAL'
    
    buy_score = sum(weights[k] for k, s in indicator_signals.items() if s == 'BUY')
    sell_score = sum(weights[k] for k, s in indicator_signals.items() if s == 'SELL')
    total_weight = sum(weights.values())
    
    if buy_score == sell_score:
        signal = 'HOLD'
        confidence = 0
    else:
        signal = 'BUY' if buy_score > sell_score else 'SELL'
        confidence = int(abs(buy_score - sell_score) / total_weight * 100)
    
    if confidence < CONFIDENCE_THRESHOLD:
        signal = 'HOLD'
    
    indicators_result = {
        'price': round(price, 2),
        'ema12': round(ema12, 2),
        'ema26': round(ema26, 2),
        'macd': round(macd, 4),
        'signal_line': round(signal_line, 4),
        'macd_hist': round(macd_hist, 4),
        'rsi': round(rsi, 2),
        'bb_upper': round(bb_upper, 2),
        'bb_lower': round(bb_lower, 2),
        'sma20': round(sma20, 2),
        'indicator_signals': indicator_signals
    }
    
    result = {
        'signal': signal,
        'confidence': confidence,
        'indicators': indicators_result,
        'buy_score': buy_score,
        'sell_score': sell_score,
        'total_weight': total_weight
    }
    
    result['explanation'] = create_textual_explanation(result)
    
    return result

def generate_all_signals():
    """Generate trading signals for ALL coins"""
    global cached_signals
    
    try:
        print(f"[SIGNALS] Generating trading signals (Confidence >= {CONFIDENCE_THRESHOLD}%)...")
        new_signals = {}
        success_count = 0
        error_count = 0
        buy_count = 0
        sell_count = 0
        hold_count = 0
        
        for coin_id in COIN_ALL_IDS:
            try:
                symbol = COIN_ID_TO_SYMBOL.get(coin_id, coin_id.upper())
                name = COIN_ID_TO_NAME.get(coin_id, coin_id.capitalize())
                
                indicators_df = calculate_technical_indicators_pyspark(coin_id)
                
                if indicators_df is not None and indicators_df.count() > 0:
                    signal_data = generate_trading_signal(indicators_df)
                    
                    if signal_data['signal'] in ['BUY', 'SELL'] and signal_data['confidence'] >= CONFIDENCE_THRESHOLD:
                        signal_data['symbol'] = symbol
                        signal_data['name'] = name
                        signal_data['timestamp'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                        
                        new_signals[coin_id] = signal_data
                        success_count += 1
                        
                        if signal_data['signal'] == 'BUY':
                            buy_count += 1
                        else:
                            sell_count += 1
                    else:
                        hold_count += 1
                
            except Exception as e:
                error_count += 1
                if error_count <= 5:
                    print(f"[SIGNALS] ✗ {COIN_ID_TO_SYMBOL.get(coin_id, coin_id)}: {str(e)[:80]}")
        
        if len(new_signals) > 0:
            cached_signals = new_signals
            print(f"[SIGNALS] ✓ Generated {success_count} signals ({buy_count} BUY, {sell_count} SELL) | HOLD: {hold_count} | Errors: {error_count}")
            return True
        else:
            print(f"[SIGNALS] ⚠ No actionable signals found (all below {CONFIDENCE_THRESHOLD}% threshold)")
            cached_signals = {}
            return False
        
    except Exception as e:
        print(f"[SIGNALS] ✗ Critical error: {e}")
        traceback.print_exc()
        return False

# --- ML PREDICTION ---

def get_coin_prediction_data(coin_id):
    """ML prediction for D+1 - FULL PYSPARK"""
    global spark_session, cached_daily_historical_df
    
    if cached_daily_historical_df is None or spark_session is None:
        return None, "Data or Spark not initialized."
    
    best_model_map = load_best_model_mapping()
    coin_symbol = COIN_ID_TO_SYMBOL.get(coin_id, coin_id.upper())
    coin_symbol_full = coin_symbol + "USDT"
    
    best_model_key = best_model_map.get(coin_symbol, best_model_map.get(coin_symbol_full, "RF"))
    print(f"[PREDICT-24H] Coin: {coin_symbol} ({coin_symbol_full}) → Best model: {best_model_key}")

    price_col = f'{coin_symbol_full}_price'
    if price_col not in cached_daily_historical_df.columns:
        price_col = f'{coin_id}_price'
    if price_col not in cached_daily_historical_df.columns:
        return None, f"Price column {price_col} not found."

    df = cached_daily_historical_df.select('Date', col(price_col).alias('price'))
    df = df.filter(col('price').isNotNull())
    df = df.orderBy('Date')

    if df.count() < 60:
        return None, "Not enough historical data (min 60 days)."

    windowSpec = Window.orderBy('Date')
    
    df = df.withColumn('target', lag('price', -1).over(windowSpec))
    df = df.withColumn('lag_1', lag('price', 1).over(windowSpec))
    df = df.withColumn('lag_2', lag('price', 2).over(windowSpec))
    df = df.withColumn('lag_3', lag('price', 3).over(windowSpec))
    
    df_clean = df.filter(
        col('price').isNotNull() & 
        col('target').isNotNull() & 
        col('lag_1').isNotNull() & 
        col('lag_2').isNotNull() & 
        col('lag_3').isNotNull()
    )
    
    latest_row = df_clean.orderBy(col('Date').desc()).first()
    current_price = float(latest_row['price'])
    
    latest_features_df = df_clean.orderBy(col('Date').desc()).limit(1)
    latest_features_df = latest_features_df.select('lag_1', 'lag_2', 'lag_3')

    feature_cols = ['lag_1', 'lag_2', 'lag_3']
    print(f"[ML] Features used: {feature_cols}")

    client = get_minio_client()
    model_zip_name = f"crypto_results/models/{coin_symbol_full}_{best_model_key}.zip"
    
    try:
        response = client.get_object(BUCKET_NAME, model_zip_name)
        model_bytes = response.read()
        response.close()
        response.release_conn()
    except Exception as e:
        return None, f"Model ZIP not found: {model_zip_name} → {e}"

    with tempfile.TemporaryDirectory() as tmp_dir:
        zip_path = os.path.join(tmp_dir, "model.zip")
        with open(zip_path, "wb") as f:
            f.write(model_bytes)
        
        with zipfile.ZipFile(zip_path, 'r') as z:
            z.extractall(tmp_dir)

        expected_inner = os.path.join(tmp_dir, "best_models")
        model_path = None
        
        if os.path.exists(expected_inner):
            for item in os.listdir(expected_inner):
                full_path = os.path.join(expected_inner, item)
                if os.path.isdir(full_path) and os.path.exists(os.path.join(full_path, "metadata")):
                    model_path = full_path
                    break
        else:
            for root, dirs, files in os.walk(tmp_dir):
                if "metadata" in files:
                    model_path = root
                    break
        
        if not model_path:
            return None, "Metadata not found after extracting ZIP."

        MODEL_CLASSES = {
            "LR": LinearRegressionModel,
            "DT": DecisionTreeRegressionModel,
            "RF": RandomForestRegressionModel,
            "GBT": GBTRegressionModel,
        }
        
        ModelClass = MODEL_CLASSES.get(best_model_key)
        if not ModelClass:
            return None, f"Unsupported model type: {best_model_key}"
        
        try:
            best_model = ModelClass.load(model_path)
            print(f"[ML] Successfully loaded {best_model_key} model")
        except Exception as e:
            return None, f"Load model failed: {e}"

        try:
            feature_row = VectorAssembler(inputCols=feature_cols, outputCol="features").transform(latest_features_df)
            prediction_raw = best_model.transform(feature_row).select("prediction").collect()[0][0]
            prediction_1d = float(prediction_raw)
            
        except Exception as e:
            return None, "Prediction transform error"

        rmse_val = 0.0
        r2_val = 0.0
        try:
            resp = client.get_object(BUCKET_NAME, FOLDER_PATH2 + BEST_MODEL)
            data_bytes = resp.read()
            resp.close()
            resp.release_conn()
            
            with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp:
                tmp.write(data_bytes)
                tmp_path = tmp.name
            
            df_best = spark_session.read.option("header", "true").csv(tmp_path)
            row = df_best.filter(col('Coin') == coin_symbol_full).first()
            
            if row:
                rmse_val = float(row['RMSE'])
                r2_val = float(row['R2'])
        except Exception as e:
            print(f"[ML] Cannot load metrics → {e}")

        change_amount = prediction_1d - current_price
        change_pct = (change_amount / current_price) * 100 if current_price != 0 else 0

        df_plot = cached_daily_historical_df.select('Date', col(price_col).alias('price'))
        df_plot = df_plot.filter(col('price').isNotNull())
        df_plot = df_plot.orderBy(col('Date').desc()).limit(60)
        df_plot = df_plot.orderBy('Date')
        
        historical_rows = df_plot.collect()
        historical_data_list = [
            {'date': row['Date'].strftime('%Y-%m-%d'), 'price': float(row['price'])}
            for row in historical_rows
        ]

        last_date = historical_rows[-1]['Date']
        prediction_date = last_date + timedelta(days=1)

        chart_data = historical_data_list + [
            {'date': prediction_date.strftime('%Y-%m-%d'), 'price': prediction_1d, 'is_prediction': True}
        ]

        result = {
            'coin_id': coin_id,
            'symbol': coin_symbol.upper(),
            'name': COIN_ID_TO_NAME.get(coin_id, coin_symbol.upper()),
            'prediction_24h': round(prediction_1d, 4),
            'prediction_24h_formatted': f"${prediction_1d:,.2f}",
            'change_24h': round(change_amount, 4),
            'change_24h_formatted': f"{change_amount:+,.2f}",
            'change_pct': round(change_pct, 2),
            'change_direction': 'up' if change_pct > 0 else 'down' if change_pct < 0 else 'flat',
            'model_selection': {
                'best_model': best_model_key,
                'best_model_full': {
                    'LR': 'Linear Regression (LR)',
                    'DT': 'Decision Tree (DT)',
                    'RF': 'Random Forest (RF)',
                    'GBT': 'Gradient Boosted Trees (GBT)'
                }.get(best_model_key, best_model_key),
                'metrics': {
                    best_model_key: {
                        'RMSE': round(rmse_val, 4),
                        'R2': round(r2_val, 4)
                    }
                }
            },
            'chart_data_raw': chart_data,
            'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'data_points': df_clean.count(),
            'confidence_note': f"Trained on {df_clean.count()} days | Best model selected by RMSE"
        }
        
        return result, None

# --- LIVE DATA FETCH (PURE PYSPARK) ---

def get_safe_value(latest, key, default=0.0):
    """Safe value extraction from PySpark Row"""
    val = latest[key] if key in latest.__fields__ else None
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return default
    return val

def get_single_coin_live_data(coin_id):
    """Get live data for single coin using PySpark"""
    global cached_historical_df
    
    if cached_historical_df is None or cached_historical_df.count() == 0:
        return None
    
    coin_symbol = COIN_ID_TO_SYMBOL.get(coin_id, coin_id.upper())
    coin_name = COIN_ID_TO_NAME.get(coin_id, coin_id.capitalize())

    try:
        latest = cached_historical_df.orderBy(col('timestamp').desc()).first()
        price_key = f"{coin_id}_price"
        
        if price_key in latest.__fields__:
            price_value = latest[price_key]
            
            if price_value is not None and not (isinstance(price_value, float) and np.isnan(price_value)) and price_value > 0:
                change_24h = get_safe_value(latest, f"{coin_id}_24h_change_pct", 0.0)
                market_cap = get_safe_value(latest, f"{coin_id}_market_cap", 0.0)
                volume_24h = get_safe_value(latest, f"{coin_id}_24h_volume", 0.0)
                high_24h = get_safe_value(latest, f"{coin_id}_24h_high", price_value)
                low_24h = get_safe_value(latest, f"{coin_id}_24h_low", price_value)

                return {
                    'symbol': coin_symbol,
                    'name': coin_name,
                    'pair': f"{coin_symbol}USDT",
                    'price': float(price_value),
                    'change_24h': float(change_24h),
                    'high_24h': float(high_24h),
                    'low_24h': float(low_24h),
                    'market_cap': float(market_cap),
                    'volume_24h': float(volume_24h)
                }
    except Exception as e:
        pass
        
    return None

def fetch_live_data():
    """Fetch live data using PySpark"""
    global cached_data, last_update, cached_historical_df

    if cached_historical_df is None:
        return False
        
    try:
        df = cached_historical_df
        if df.count() == 0:
            return False
        
        latest = df.orderBy(col('timestamp').desc()).first()
        coins = []
        
        coins_to_fetch = [id for id, symbol, name in COIN_LIST]

        for coin_id in coins_to_fetch:
            data = get_single_coin_live_data(coin_id)
            if data:
                coins.append(data)
        
        timestamp_val = latest['timestamp'] if 'timestamp' in latest.__fields__ else datetime.now()
        if isinstance(timestamp_val, datetime):
            timestamp_str = timestamp_val.strftime('%Y-%m-%d %H:%M:%S')
        else:
            timestamp_str = str(timestamp_val)
        
        cached_data = {
            'timestamp': timestamp_str,
            'total_active_coins': len(COIN_ALL_IDS),
            'coins': coins
        }
        last_update = time.time()
        return True
    except Exception as e:
        print(f"[{time.strftime('%H:%M:%S')}] ✗ Live Data Error: {e}")
        traceback.print_exc()
        return False

# --- CHART GENERATION (PURE PYSPARK) ---

def generate_interactive_chart_plotly(coin_id, coin_symbol, df_spark):
    """Generate Plotly chart using PySpark DataFrame"""
    price_col = f'{coin_id}_price'
    
    if price_col not in df_spark.columns:
        return None
        
    recent_data = df_spark.select('timestamp', col(price_col).alias('price'))
    recent_data = recent_data.filter(col('price').isNotNull())
    
    if recent_data.count() == 0:
        return None
    
    recent_data = recent_data.orderBy('timestamp')
    rows = recent_data.collect()
    
    if 'timestamp' in df_spark.columns:
        x_data = [row['timestamp'].strftime('%Y-%m-%d %H:%M:%S') for row in rows]
        xaxis_title = 'Timestamp'
        xaxis_type = 'date'
    else:
        x_data = list(range(len(rows)))
        xaxis_title = 'Time Index'
        xaxis_type = 'category'
    
    y_data = [float(row['price']) for row in rows]

    color_map = {'bitcoin': '#F0B90B', 'ethereum': '#3861FB', 'binancecoin': '#0ECB81', 'solana': '#F6465D', 'cardano': '#9C27B0'}
    line_color = color_map.get(coin_id, '#EAECEF')
    
    fig = go.Figure()
    
    fig.add_trace(go.Scatter(
        x=x_data, 
        y=y_data,
        mode='lines',
        name=f'{coin_symbol} Price',
        line=dict(color=line_color, width=2)
    ))
    
    fig.update_layout(
        height=350, 
        width=1500,
        title={
            'text': f'{coin_symbol} Price Trend (Interactive Plotly - Full History)',
            'y':0.95, 'x':0.5, 'xanchor': 'center', 'yanchor': 'top',
            'font': dict(size=18, color='#EAECEF')
        },
        xaxis_title=xaxis_title,
        yaxis_title='Price (USD)',
        plot_bgcolor='#161A1E',
        paper_bgcolor='#161A1E',
        font=dict(color='#EAECEF', size=11),
        hovermode="x unified",
        margin=dict(l=50, r=50, t=50, b=50),
        xaxis=dict(
            type=xaxis_type, 
            showgrid=False,
            zeroline=False,
            color='#848E9C',
            autorange=True, 
            rangeslider=dict(visible=True)
        ),
        yaxis=dict(
            gridcolor='#2B3139',
            zeroline=False,
            color='#848E9C'
        )
    )
    
    return json.dumps(fig.to_dict())

def generate_general_charts():
    """Generate general charts using PySpark"""
    global cached_charts, cached_historical_df
    if cached_historical_df is None:
        if not load_historical_data(): 
            return False
        
    df = cached_historical_df
    
    try:
        latest = df.orderBy(col('timestamp').desc()).first()
        
        # ========== HEATMAP: % THAY ĐỔI GIÁ 24H ==========
        fig1, ax1 = plt.subplots(figsize=(12, 8))
        
        coins_for_heatmap = [id for id, symbol, name in COIN_LIST[:10]]
        labels_for_heatmap = [COIN_ID_TO_SYMBOL.get(c, c.upper()) for c in coins_for_heatmap]
        
        change_data = []
        valid_labels = []
        
        for i, c in enumerate(coins_for_heatmap):
            change_key = f'{c}_24h_change_pct'
            if change_key in latest.__fields__:
                change = latest[change_key]
                if change is not None and not (isinstance(change, float) and np.isnan(change)):
                    change_data.append(float(change))
                    valid_labels.append(labels_for_heatmap[i])
        
        if len(change_data) > 0:
            if len(change_data) % 2 != 0:
                change_data.append(0)
                valid_labels.append('')
            
            heatmap_data = np.array(change_data).reshape(2, -1)
            heatmap_labels = np.array(valid_labels).reshape(2, -1)
            
            cmap = sns.diverging_palette(10, 130, as_cmap=True)
            
            sns.heatmap(heatmap_data, 
                       annot=False,
                       fmt='',
                       cmap=cmap,
                       center=0,
                       vmin=-10, vmax=10,
                       cbar_kws={'label': '24h Change (%)'},
                       linewidths=2,
                       linecolor='#0B0E11',
                       ax=ax1)
            
            for i in range(heatmap_data.shape[0]):
                for j in range(heatmap_data.shape[1]):
                    value = heatmap_data[i, j]
                    label = heatmap_labels[i, j]
                    if label:
                        text = f"{label}\n{value:+.2f}%"
                        ax1.text(j + 0.5, i + 0.5, text,
                                ha='center', va='center',
                                color='white' if abs(value) > 3 else '#EAECEF',
                                fontsize=11, fontweight='bold')
            
            ax1.set_title('24h Price Change Heatmap (Real-time)', 
                         fontsize=16, color='#EAECEF', pad=20, fontweight='bold')
            ax1.set_xticks([])
            ax1.set_yticks([])
            ax1.set_xlabel('')
            ax1.set_ylabel('')
            
            cached_charts['price_change_heatmap'] = fig_to_base64(fig1)
        
        # ========== MARKET CAP BAR CHART ==========
        fig2, ax2 = plt.subplots(figsize=(10, 6))
        
        coins_for_cap = [id for id, symbol, name in COIN_LIST[:5]]
        labels_for_cap = [COIN_ID_TO_SYMBOL.get(c, c.upper()) for c in coins_for_cap]
        
        cap_sizes = []
        final_labels = []
        colors = ['#F0B90B', '#3861FB', '#0ECB81', '#F6465D', '#9C27B0']
        final_colors = []
        
        for i, c in enumerate(coins_for_cap):
            cap_key = f'{c}_market_cap'
            if cap_key in latest.__fields__:
                cap = latest[cap_key]
                if cap is not None and not (isinstance(cap, float) and np.isnan(cap)) and cap > 0:
                    cap_sizes.append(cap)
                    final_labels.append(labels_for_cap[i])
                    final_colors.append(colors[i])
        
        if len(final_labels) > 0 and sum(cap_sizes) > 0:
            coins_values = [s / 1e9 for s in cap_sizes]
            
            bars = ax2.bar(final_labels, coins_values, color=final_colors, alpha=0.8)
            ax2.set_xlabel('Cryptocurrency', fontsize=12, color='#EAECEF')
            ax2.set_ylabel('Market Cap (Billions USD)', fontsize=12, color='#EAECEF')
            ax2.set_title('Top Cryptocurrencies by Market Cap', 
                          fontsize=14, color='#EAECEF', pad=20)
            ax2.grid(axis='y', alpha=0.3)
            
            for bar in bars:
                height = bar.get_height()
                ax2.text(bar.get_x() + bar.get_width()/2., height,
                         f'${height:.1f}B', ha='center', va='bottom',
                         color='#EAECEF', fontsize=10)
            
            cached_charts['market_comparison'] = fig_to_base64(fig2)
        
        return True
    except Exception as e:
        print(f"[CHARTS] ✗ Error: {e}")
        traceback.print_exc()
        return False

def auto_update():
    """Auto-update data and charts"""
    while True:
        load_historical_data()
        load_daily_historical_data()
        fetch_live_data()
        generate_general_charts()
        generate_all_signals()
        time.sleep(60)

# --- FLASK ROUTES ---

@app.route('/')
def index():
    return send_from_directory('templates', 'index.html')

@app.route('/markets')
def markets():
    return send_from_directory('templates', 'markets.html')

@app.route('/analytics')
def analytics():
    return send_from_directory('templates', 'analytics.html')

@app.route('/predictions')
def predictions():
    return send_from_directory('templates', 'predictions.html')

@app.route('/signals')
def signals_page():
    return send_from_directory('templates', 'signals.html')

# --- API ENDPOINTS ---

@app.route('/api/crypto-data')
def get_crypto_data():
    """Get all live crypto data"""
    if cached_data:
        return jsonify({'success': True, 'data': cached_data, 'last_update': last_update})
    if fetch_live_data() and cached_data:
        return jsonify({'success': True, 'data': cached_data, 'last_update': last_update})
    return jsonify({'success': False, 'message': 'No live data available'}), 503

@app.route('/api/crypto-data/live/<coin_symbol_or_id>')
def get_single_live_coin_data_api(coin_symbol_or_id):
    """Get live data for single coin"""
    input_str = coin_symbol_or_id.upper()
    coin_id = COIN_SYMBOL_TO_ID.get(input_str)
    
    if not coin_id:
        lower_input = input_str.lower()
        if lower_input in COIN_ID_TO_SYMBOL:
            coin_id = lower_input
        
    if not coin_id:
        return jsonify({'success': False, 'message': f'Coin "{input_str}" not found'}), 404

    if cached_historical_df is None:
        if not load_historical_data():
            return jsonify({'success': False, 'message': 'Historical data not available'}), 503

    data = get_single_coin_live_data(coin_id)
    
    if data:
        return jsonify({'success': True, 'coin': data})
    else:
        return jsonify({'success': False, 'message': f'Live data for {COIN_ID_TO_SYMBOL.get(coin_id, coin_id.upper())} is unavailable'}), 404

@app.route('/api/metadata/<string:symbol>')
def get_coin_metadata(symbol):
    """Get metadata for a coin (PURE PYSPARK)"""
    global cached_metadata_df

    if cached_metadata_df is None:
        load_metadata_from_minio()
        if cached_metadata_df is None:
            return jsonify({'error': 'Metadata not loaded'}), 503

    try:
        symbol_upper = symbol.upper()
        meta_row = cached_metadata_df.filter(col('symbol') == symbol_upper).limit(1).collect()

        if not meta_row:
            return jsonify({'error': f'Metadata not found for symbol: {symbol_upper}'}), 404

        metadata_dict = meta_row[0].asDict()

        result = {
            'symbol': metadata_dict.get('symbol'),
            'name': metadata_dict.get('name'),
            'market_cap_rank': metadata_dict.get('market_cap_rank'),
            'logo_url': metadata_dict.get('logo_url'),
            'website': metadata_dict.get('website'),
            'categories': metadata_dict.get('categories'),
            'description_full': metadata_dict.get('description_full'),
        }

        categories_raw = result['categories']
        if isinstance(categories_raw, str):
            try:
                categories_list = json.loads(categories_raw.replace("'", '"'))
                if isinstance(categories_list, list):
                    result['categories'] = ', '.join([str(c) for c in categories_list])
            except json.JSONDecodeError:
                result['categories'] = categories_raw

        return jsonify(result)

    except Exception as e:
        print(f"Error fetching metadata for {symbol}: {e}")
        return jsonify({'error': 'Internal server error'}), 500
    
@app.route('/api/coins/all-symbols')
def get_all_symbols():
    """Get all available coin symbols"""
    symbols = list(COIN_SYMBOL_TO_ID.keys())
    return jsonify({'success': True, 'symbols': symbols})

@app.route('/api/charts/general')
def get_general_charts():
    """Get general market charts"""
    if not cached_charts or 'price_change_heatmap' not in cached_charts:
        generate_general_charts()
    if cached_charts:
        return jsonify({'success': True, 'charts': cached_charts})
    return jsonify({'success': False, 'message': 'Charts failed to generate'}), 503

@app.route('/api/charts/trend/interactive/<coin_symbol_or_id>')
def get_coin_interactive_plotly_data(coin_symbol_or_id):
    """Get interactive Plotly chart data"""
    input_str = coin_symbol_or_id.upper()
    coin_id = COIN_SYMBOL_TO_ID.get(input_str)
    
    if not coin_id:
        lower_input = input_str.lower()
        if lower_input in COIN_ID_TO_SYMBOL:
            coin_id = lower_input
    
    if not coin_id:
        return jsonify({'success': False, 'message': f'Coin {coin_symbol_or_id} not found'}), 404
        
    coin_symbol = COIN_ID_TO_SYMBOL.get(coin_id, coin_id.upper())

    if cached_historical_df is None:
        return jsonify({'success': False, 'message': 'Historical data not available'}), 503
        
    try:
        plotly_json = generate_interactive_chart_plotly(coin_id, coin_symbol, cached_historical_df)
        
        if plotly_json:
            return jsonify({'success': True, 'plot_json': plotly_json, 'coin': coin_symbol})
        else:
            return jsonify({'success': False, 'message': f'Error generating chart for {coin_symbol}'}), 500
            
    except Exception as e:
        traceback.print_exc()
        return jsonify({'success': False, 'message': f'Internal error: {e}'}), 500

# --- TRADING SIGNALS ENDPOINTS ---

@app.route('/api/signals/all')
def get_all_signals():
    """Get trading signals for all coins"""
    if not cached_signals:
        generate_all_signals()
    
    if cached_signals:
        return jsonify({
            'success': True,
            'signals': cached_signals,
            'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'confidence_threshold': CONFIDENCE_THRESHOLD
        })
    
    return jsonify({'success': False, 'message': 'Signals not available'}), 503

@app.route('/api/signals/<coin_symbol_or_id>')
def get_coin_signal(coin_symbol_or_id):
    """Get trading signal for a specific coin"""
    input_str = coin_symbol_or_id.upper()
    coin_id = COIN_SYMBOL_TO_ID.get(input_str)
    
    if not coin_id:
        lower_input = input_str.lower()
        if lower_input in COIN_ID_TO_SYMBOL:
            coin_id = lower_input
    
    if not coin_id:
        return jsonify({'success': False, 'message': f'Coin {coin_symbol_or_id} not found'}), 404
    
    if coin_id in cached_signals:
        return jsonify({'success': True, 'signal': cached_signals[coin_id]})
        
    try:
        indicators_df = calculate_technical_indicators_pyspark(coin_id)
        if indicators_df is not None:
            signal_data = generate_trading_signal(indicators_df)
            
            if signal_data['signal'] in ['BUY', 'SELL'] and signal_data['confidence'] >= CONFIDENCE_THRESHOLD:
                signal_data['symbol'] = COIN_ID_TO_SYMBOL.get(coin_id)
                signal_data['name'] = COIN_ID_TO_NAME.get(coin_id)
                signal_data['timestamp'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                
                return jsonify({'success': True, 'signal': signal_data})
            else:
                return jsonify({
                    'success': False, 
                    'message': f'Signal confidence too low (< {CONFIDENCE_THRESHOLD}%) or HOLD signal'
                }), 404
    except Exception as e:
        print(f"[API] Error generating signal for {coin_id}: {e}")
    
    return jsonify({'success': False, 'message': f'Signal not available for {coin_symbol_or_id}'}), 404

# --- PREDICTION ENDPOINTS ---

@app.route('/api/prediction/symbols')
def get_prediction_symbols():
    """Returns all coin symbols available in the daily price file (PURE PYSPARK)"""
    if cached_daily_historical_df is None:
        if not load_daily_historical_data():
             return jsonify({'success': False, 'symbols': []}), 503
    
    # Extract symbols from column names
    price_cols = [col_name.replace('_price', '').upper() 
                  for col_name in cached_daily_historical_df.columns 
                  if col_name.endswith('_price')]
    
    available_symbols = []
    for sym in price_cols:
        if sym.endswith('USDT'):
            available_symbols.append(sym.replace('USDT', ''))
        else:
            id_lower = sym.lower()
            if id_lower in COIN_ID_TO_SYMBOL:
                available_symbols.append(COIN_ID_TO_SYMBOL[id_lower])
            else:
                 available_symbols.append(sym)
                 
    available_symbols = [sym for sym in available_symbols if sym in COIN_SYMBOL_TO_ID or sym.lower() in COIN_ALL_IDS]
    
    main_symbols = [s for _, s, _ in COIN_LIST]
    filtered_symbols = sorted(list(set(available_symbols) & set(main_symbols)))
    
    return jsonify({'success': True, 'symbols': filtered_symbols})

@app.route('/api/predictions/<coin_symbol_or_id>')
def get_prediction(coin_symbol_or_id):
    """API endpoint to get short-term (24h) prediction"""
    input_str = coin_symbol_or_id.upper()
    coin_id = COIN_SYMBOL_TO_ID.get(input_str)
    
    if not coin_id:
        lower_input = input_str.lower()
        if lower_input in COIN_ID_TO_SYMBOL:
            coin_id = lower_input
        elif lower_input in COIN_ALL_IDS:
            coin_id = lower_input
        else:
            return jsonify({'success': False, 'message': f'Coin not found for symbol/ID: {coin_symbol_or_id}'}), 404

    try:
        result, error_msg = get_coin_prediction_data(coin_id)
        
        if result:
            return jsonify({'success': True, 'prediction': result})
        else:
            return jsonify({'success': False, 'message': str(error_msg)}), 500
            
    except Exception as e:
        traceback.print_exc()
        return jsonify({'success': False, 'message': f'Internal server error during prediction: {str(e)}'}), 500

@app.route('/health')
def health():
    """Health check endpoint"""
    return jsonify({
        'status': 'ok',
        'has_live_data': cached_data is not None,
        'has_historical_data': cached_historical_df is not None,
        'has_daily_historical_data': cached_daily_historical_df is not None, 
        'has_metadata': cached_metadata_df is not None,
        'spark_enabled': spark_session is not None,
        'general_charts_generated': len(cached_charts) > 0,
        'signals_generated': len(cached_signals) > 0,
        'total_known_coins': len(COIN_ALL_IDS),
        'confidence_threshold': CONFIDENCE_THRESHOLD,
    })

# --- MAIN ENTRY POINT ---

if __name__ == '__main__':
    print("=" * 70)
    print("CRYPTOVISION PRO - PURE PYSPARK VERSION")
    print("=" * 70)
    print(f"MinIO: {MINIO_ENDPOINT}")
    print(f"Bucket: {BUCKET_NAME}/{FOLDER_PATH}")
    print(f"Engine: PySpark (100% Distributed)")
    print(f"Confidence Threshold: {CONFIDENCE_THRESHOLD}%")
    print("Signal Logic: Weighted Scoring (BUY - SELL)")
    print("Prediction Models: LR, DT, RF, GBT (Best by RMSE)")
    print("=" * 70)
    
    # Initialize Spark
    if not init_spark():
        print("\n[CRITICAL ERROR] Cannot initialize Spark Session.")
        exit(1)
    
    # Load data
    data_loaded = load_historical_data()
    daily_data_loaded = load_daily_historical_data() 
    
    if data_loaded and daily_data_loaded and fetch_live_data():
        print(f"\n[OK] Connected - {len(cached_data['coins'])}/{len(COIN_ALL_IDS)} coins loaded.")
        generate_general_charts()
        generate_all_signals()
        
        # Start auto-update thread
        threading.Thread(target=auto_update, daemon=True).start()
        print("[BACKGROUND] Auto-update thread started (60s interval)")
    else:
        print("\n[CRITICAL ERROR] Cannot connect to MinIO or load data.")
    
    print("\n" + "=" * 70)
    print("🚀 Server starting on http://0.0.0.0:5000")
    print("=" * 70 + "\n")
    
    app.run(host='0.0.0.0', port=5000, debug=False, threaded=True)