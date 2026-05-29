import os
from pathlib import Path
from typing import Dict, Any

class Config:
    '''Base configuration class'''
    BASE_DIR = Path(__file__).resolve().parent.parent
    DATA_DIR = BASE_DIR / "data"
    RAW_DATA_DIR = DATA_DIR / "raw"
    BRONZE_DIR = DATA_DIR / "bronze"
    SILVER_DIR = DATA_DIR / "silver"
    GOLD_DIR = DATA_DIR / "gold"

    RAW_DATA_FILE = RAW_DATA_DIR / "retail_sales_raw.csv"
    BRONZE_OUTPUT = BRONZE_DIR / "retail_sales.parquet"
    SILVER_OUTPUT = SILVER_DIR / "retail_sales.parquet"
    
    # Gold layer outputs
    DAILY_METRICS = GOLD_DIR / "daily_sale_metrics.parquet"
    CATEGORY_METRICS = GOLD_DIR / "product_category_performances.parquet"
    CITY_METRICS = GOLD_DIR / "city_level_metrics.parquet"

    # Delta Lake paths (MinIO)
    BRONZE_DELTA_PATH = "s3a://warehouse/bronze"
    SILVER_DELTA_PATH = "s3a://warehouse/silver"
    GOLD_DAILY_DELTA_PATH = "s3a://warehouse/gold/daily_metrics"
    GOLD_CATEGORY_DELTA_PATH = "s3a://warehouse/gold/category_metrics"
    GOLD_CITY_DELTA_PATH = "s3a://warehouse/gold/city_metrics"
    WATERMARK_TABLE = "s3a://warehouse/_watermarks/retail_pipeline"

    # Merge keys for dedup/merge
    MERGE_KEYS = ["transaction_id", "order_date", "customer_id", "product_id"]
    
    # Spark configuration
    SPARK_APP_NAME = "SaleAnalytic-Pipeline"
    SPARK_LOG_LEVEL = "WARN"

    # 🚀 Giảm để test nhanh (5,000,000 được comment lại)
    DATA_GEN_RECORDS = 1000  # ← Giảm từ 5,000,000 xuống 10,000 để chạy nhanh
    DATA_GEN_SEED = 42
    
    @classmethod
    def ensure_directories(cls) -> None:
        '''Create all necessary data directories'''
        for directory in [cls.RAW_DATA_DIR, cls.BRONZE_DIR, cls.SILVER_DIR, cls.GOLD_DIR]:
            directory.mkdir(parents=True, exist_ok=True)

class DevelopmentConfig(Config):
    SPARK_MASTER = "spark://spark-master:7077"
    DEBUG = True

def get_config() -> Config:
    """Get configuration based on environment"""
    return DevelopmentConfig()
