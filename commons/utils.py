from pyspark.sql import SparkSession
from commons.config import get_config
from commons.logger import setup_logger

logger = setup_logger(__name__)


def get_spark_session(app_name: str = None) -> SparkSession:
    """
    Create or get Spark session with optimized configuration
    
    Args:
        app_name: Spark application name
    
    Returns:
        SparkSession instance
    """
    config = get_config()
    app_name = app_name or config.SPARK_APP_NAME
    
    spark = SparkSession.builder \
        .appName(app_name) \
        .master(config.SPARK_MASTER) \
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
            "io.delta:delta-spark_2.12:3.1.0"
        ) \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "admin123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        ) \
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ) \
        .config("spark.sql.shuffle.partitions", "50") \
        .config("spark.default.parallelism", "20") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel(config.SPARK_LOG_LEVEL)
    logger.info(f"Spark session created: {app_name}")

    return spark

def validate_dataframe(df, expected_columns: list = None) -> bool:
    """
    Validate DataFrame has expected columns
    
    Args:
        df: PySpark DataFrame
        expected_columns: List of expected column names
    
    Returns:
        Boolean indicating if validation passed
    """
    if expected_columns:
        missing_columns = set(expected_columns) - set(df.columns)
        if missing_columns:
            logger.error(f"Missing columns: {missing_columns}")
            return False
    
    logger.info(f"DataFrame validation passed. Row count: {df.count()}")
    return True

def log_dataframe_stats(df, name: str = "DataFrame") -> None:
    """
    Log basic statistics about a DataFrame
    
    Args:
        df: PySpark DataFrame
        name: Name to identify the DataFrame in logs
    """
    row_count = df.count()
    column_count = len(df.columns)
    logger.info(f"{name} stats - Rows: {row_count}, Columns: {column_count}")