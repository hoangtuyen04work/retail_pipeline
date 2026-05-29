from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
    DateType,
    TimestampType,
)
from delta.tables import DeltaTable
from commons.utils import get_spark_session, log_dataframe_stats, setup_logger
from commons.config import get_config
from commons.watermark import get_last_watermark, get_max_ingestion_time, upsert_watermark

def run_bronze_ingestion():
    logger = setup_logger(__name__)
    config = get_config()
    config.ensure_directories()

    logger.info("Starting bronze ingestion (MERGE/DEDUP MODE)...")

    try:
        spark = get_spark_session()

        if not config.RAW_DATA_FILE.exists():
            raise FileNotFoundError(f"Input file not found: {config.RAW_DATA_FILE}")
        
        bronze_schema = StructType([
            StructField("transaction_id", IntegerType(), True),
            StructField("order_date", DateType(), True),
            StructField("ship_date", DateType(), True),
            StructField("customer_id", StringType(), True),
            StructField("customer_age", IntegerType(), True),
            StructField("gender", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("product_category", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price", DoubleType(), True),
            StructField("discount_pct", DoubleType(), True),
            StructField("city", StringType(), True),
            StructField("state", StringType(), True),
            StructField("payment_type", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("ingestion_time", TimestampType(), True),
        ])

        logger.info(f"Reading from: {config.RAW_DATA_FILE}")
        raw_data = (
            spark.read.schema(bronze_schema)
            .option("header", True)
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .csv(str(config.RAW_DATA_FILE))
        )

        last_watermark = get_last_watermark(spark, config.WATERMARK_TABLE, "bronze")
        if last_watermark is not None:
            raw_data = raw_data.filter(col("ingestion_time") > last_watermark)

        bronze_df = (
            raw_data.dropDuplicates(config.MERGE_KEYS)
            .withColumn("ingested_at", current_timestamp())
        )

        if bronze_df.rdd.isEmpty():
            logger.info("No new bronze data after watermark filter.")
            return

        logger.info(f"Writing to: {config.BRONZE_DELTA_PATH}")
        if DeltaTable.isDeltaTable(spark, config.BRONZE_DELTA_PATH):
            target = DeltaTable.forPath(spark, config.BRONZE_DELTA_PATH)
            merge_condition = " AND ".join([f"t.{k} = s.{k}" for k in config.MERGE_KEYS])
            (
                target.alias("t")
                .merge(bronze_df.alias("s"), merge_condition)
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            bronze_df.write.format("delta").mode("overwrite").save(config.BRONZE_DELTA_PATH)

        max_ingestion_time = get_max_ingestion_time(bronze_df)
        if max_ingestion_time is not None:
            upsert_watermark(spark, config.WATERMARK_TABLE, "bronze", max_ingestion_time)

        log_dataframe_stats(bronze_df, "Bronze data (incremental batch)")
        logger.info("Bronze ingestion completed successfully")
    except Exception as e:
        logger.error(f"Error during bronze ingestion: {e}")
        raise

if __name__ == "__main__":
    run_bronze_ingestion()