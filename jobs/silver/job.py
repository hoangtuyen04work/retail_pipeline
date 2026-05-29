from delta.tables import DeltaTable
from commons.utils import get_spark_session, log_dataframe_stats, setup_logger
from commons.config import get_config
from commons.watermark import get_last_watermark, get_max_ingestion_time, upsert_watermark
from pyspark.sql.functions import lower, col, trim, when


def ensure_delta_table(spark, table_path: str) -> None:
    if DeltaTable.isDeltaTable(spark, table_path):
        return

    try:
        existing_df = spark.read.parquet(table_path)
    except Exception:
        return

    existing_df.write.format("delta").mode("overwrite").save(table_path)


def run_silver_transformation():
    logger = setup_logger(__name__)
    config = get_config()
    config.ensure_directories()

    logger.info("Starting silver transformation (MERGE/DEDUP MODE)...")

    try:
        spark = get_spark_session("SilverTransformation")
        logger.info(f"Reading from: {config.BRONZE_DELTA_PATH}")
        bronze_df = spark.read.format("delta").load(config.BRONZE_DELTA_PATH)

        last_watermark = get_last_watermark(spark, config.WATERMARK_TABLE, "silver")
        if last_watermark is not None:
            bronze_df = bronze_df.filter(col("ingestion_time") > last_watermark)

        if bronze_df.rdd.isEmpty():
            logger.info("No new silver data after watermark filter.")
            return

        log_dataframe_stats(bronze_df, "Bronze data")
        logger.info("Applying data quality rules...")

        silver_df = (bronze_df
            .filter(col("transaction_id").isNotNull())
            .dropDuplicates(config.MERGE_KEYS)
            .withColumn("ship_date",
                        when(col("ship_date") >= col("order_date"), col("ship_date"))
                        .otherwise(None))
            .filter(col("quantity") > 0)
            .withColumn("unit_price",
                        when(col("unit_price") > 0, col("unit_price"))
                        .otherwise(None))
            .withColumn("discount_pct",
                        when((col("discount_pct") > 0) & (col("discount_pct") < 100), col("discount_pct"))
                        .otherwise(None))
            .withColumn("customer_age",
                        when((col("customer_age") >= 15) & (col("customer_age") <= 100), col("customer_age"))
                        .otherwise(None))
            .withColumn("gender",
                        when(lower(trim(col("gender"))) == "male", "M")
                        .when(lower(trim(col("gender"))) == "female", "F")
                        .when(col("gender").isin("M", "F"), col("gender"))
                        .otherwise(None))
            .withColumn("payment_type",
                        when(col("payment_type").isin("Card", "UPI", "COD"), col("payment_type"))   
                        .otherwise(None))
            .withColumn("standardized_city", trim(lower(col("city"))))
        )

        log_dataframe_stats(silver_df, "Silver data (after transformation)")
        logger.info(f"Writing to: {config.SILVER_DELTA_PATH}")
        ensure_delta_table(spark, config.SILVER_DELTA_PATH)
        if DeltaTable.isDeltaTable(spark, config.SILVER_DELTA_PATH):
            target = DeltaTable.forPath(spark, config.SILVER_DELTA_PATH)
            merge_condition = " AND ".join([f"t.{k} = s.{k}" for k in config.MERGE_KEYS])
            (
                target.alias("t")
                .merge(silver_df.alias("s"), merge_condition)
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            silver_df.write.format("delta").mode("overwrite").save(config.SILVER_DELTA_PATH)

        max_ingestion_time = get_max_ingestion_time(silver_df)
        if max_ingestion_time is not None:
            upsert_watermark(spark, config.WATERMARK_TABLE, "silver", max_ingestion_time)

        log_dataframe_stats(silver_df, "Silver data (incremental batch)")
        logger.info("Silver transformation completed successfully")
    except Exception as e:
        logger.error(f"Error during silver transformation: {e}")
        raise


if __name__ == "__main__":
    run_silver_transformation()