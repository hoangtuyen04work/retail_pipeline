from delta.tables import DeltaTable
from pyspark.sql.functions import (
    count as _count,
    sum as _sum,
    col,
    lit,
    round,
    coalesce,
    current_date,
)
from commons.utils import get_spark_session, log_dataframe_stats, setup_logger
from commons.config import get_config
from commons.watermark import get_last_watermark, get_max_ingestion_time, upsert_watermark

def ensure_delta_table(spark, table_path: str) -> None:
    if DeltaTable.isDeltaTable(spark, table_path):
        return

    try:
        existing_df = spark.read.parquet(table_path)
    except Exception:
        return

    existing_df.write.format("delta").mode("overwrite").save(table_path)


def run_gold_analytics():
    logger = setup_logger(__name__)
    config = get_config()
    config.ensure_directories()
    logger.info("Starting gold layer analytics (MERGE/UPSERT MODE)...")

    try:
        spark = get_spark_session("GoldAnalytics")
        logger.info(f"Reading from: {config.SILVER_DELTA_PATH}")
        silver_df = spark.read.format("delta").load(config.SILVER_DELTA_PATH)

        last_watermark = get_last_watermark(spark, config.WATERMARK_TABLE, "gold")
        if last_watermark is not None:
            silver_df = silver_df.filter(col("ingestion_time") > last_watermark)

        if silver_df.rdd.isEmpty():
            logger.info("No new gold data after watermark filter.")
            return

        log_dataframe_stats(silver_df, "Silver data")
        
        logger.info("Calculating metrics...")
        gold_df = (silver_df.withColumn(
            "total_amount",
            round(
                col("quantity") *
                coalesce(col("unit_price"), lit(0)) *
                (1 - coalesce(col("discount_pct"), lit(0)) / 100)
            ))
        )

        logger.info("Aggregating daily metrics...")
        daily_metrics = (
            gold_df.groupBy(col("order_date"))
                .agg(
                    round(_sum("total_amount"), 2).alias("total_revenue"),
                    _count("transaction_id").alias("total_orders"),
                    round(_sum("total_amount") / _count("transaction_id"), 2).alias("avg_order_value")
                )
                .withColumn("updated_at", current_date())
                .orderBy("order_date")
        )

        logger.info("Aggregating category metrics...")
        category_metrics = (
            gold_df.groupBy(col("product_category"))
                .agg(
                    round(_sum("total_amount"), 2).alias("category_revenue"),
                    _sum("quantity").alias("total_units_sold"),
                    _count("transaction_id").alias("order_count")
                )
                .withColumn("updated_at", current_date())
                .orderBy(col("category_revenue").desc())
        )

        logger.info("Aggregating city metrics...")
        city_metrics = (
            gold_df.groupBy(col("city"))
                .agg(
                    round(_sum("total_amount"), 2).alias("city_revenue"),
                    _sum("quantity").alias("total_units_sold"),
                    _count("transaction_id").alias("order_count")
                )
                .withColumn("updated_at", current_date())
                .orderBy(col("city_revenue").desc())
        )

        logger.info(f"Writing daily metrics to: {config.GOLD_DAILY_DELTA_PATH}")
        ensure_delta_table(spark, config.GOLD_DAILY_DELTA_PATH)
        if DeltaTable.isDeltaTable(spark, config.GOLD_DAILY_DELTA_PATH):
            target = DeltaTable.forPath(spark, config.GOLD_DAILY_DELTA_PATH)
            (
                target.alias("t")
                .merge(daily_metrics.alias("s"), "t.order_date = s.order_date")
                .whenMatchedUpdate(
                    set={
                        "total_revenue": "t.total_revenue + s.total_revenue",
                        "total_orders": "t.total_orders + s.total_orders",
                        "avg_order_value": (
                            "round((t.total_revenue + s.total_revenue) / "
                            "(t.total_orders + s.total_orders), 2)"
                        ),
                        "updated_at": "s.updated_at",
                    }
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            daily_metrics.write.format("delta").mode("overwrite").save(config.GOLD_DAILY_DELTA_PATH)

        logger.info(f"Writing category metrics to: {config.GOLD_CATEGORY_DELTA_PATH}")
        ensure_delta_table(spark, config.GOLD_CATEGORY_DELTA_PATH)
        if DeltaTable.isDeltaTable(spark, config.GOLD_CATEGORY_DELTA_PATH):
            target = DeltaTable.forPath(spark, config.GOLD_CATEGORY_DELTA_PATH)
            (
                target.alias("t")
                .merge(category_metrics.alias("s"), "t.product_category = s.product_category")
                .whenMatchedUpdate(
                    set={
                        "category_revenue": "t.category_revenue + s.category_revenue",
                        "total_units_sold": "t.total_units_sold + s.total_units_sold",
                        "order_count": "t.order_count + s.order_count",
                        "updated_at": "s.updated_at",
                    }
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            category_metrics.write.format("delta").mode("overwrite").save(config.GOLD_CATEGORY_DELTA_PATH)

        logger.info(f"Writing city metrics to: {config.GOLD_CITY_DELTA_PATH}")
        ensure_delta_table(spark, config.GOLD_CITY_DELTA_PATH)
        if DeltaTable.isDeltaTable(spark, config.GOLD_CITY_DELTA_PATH):
            target = DeltaTable.forPath(spark, config.GOLD_CITY_DELTA_PATH)
            (
                target.alias("t")
                .merge(city_metrics.alias("s"), "t.city = s.city")
                .whenMatchedUpdate(
                    set={
                        "city_revenue": "t.city_revenue + s.city_revenue",
                        "total_units_sold": "t.total_units_sold + s.total_units_sold",
                        "order_count": "t.order_count + s.order_count",
                        "updated_at": "s.updated_at",
                    }
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            city_metrics.write.format("delta").mode("overwrite").save(config.GOLD_CITY_DELTA_PATH)

        max_ingestion_time = get_max_ingestion_time(silver_df)
        if max_ingestion_time is not None:
            upsert_watermark(spark, config.WATERMARK_TABLE, "gold", max_ingestion_time)

        log_dataframe_stats(daily_metrics, "Daily metrics (incremental batch)")
        log_dataframe_stats(category_metrics, "Category metrics (incremental batch)")
        log_dataframe_stats(city_metrics, "City metrics (incremental batch)")

        logger.info("Gold layer analytics completed successfully")
    except Exception as e:
        logger.error(f"Error during gold analytics: {e}")
        raise

if __name__ == "__main__":
    run_gold_analytics()