from typing import Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, max as _max
from delta.tables import DeltaTable


def get_last_watermark(spark: SparkSession, table_path: str, watermark_key: str) -> Optional[object]:
    if not DeltaTable.isDeltaTable(spark, table_path):
        return None

    df = (
        spark.read.format("delta")
        .load(table_path)
        .filter(col("watermark_key") == watermark_key)
        .select("last_ingestion_time")
        .orderBy(col("last_ingestion_time").desc())
    )

    first_row = df.first()
    if first_row is None:
        return None

    return first_row["last_ingestion_time"]


def upsert_watermark(
    spark: SparkSession, table_path: str, watermark_key: str, last_ingestion_time: object
) -> None:
    data = spark.createDataFrame(
        [(watermark_key, last_ingestion_time)],
        ["watermark_key", "last_ingestion_time"],
    ).withColumn("updated_at", current_timestamp())

    if not DeltaTable.isDeltaTable(spark, table_path):
        data.write.format("delta").mode("overwrite").save(table_path)
        return

    target = DeltaTable.forPath(spark, table_path)
    (
        target.alias("t")
        .merge(data.alias("s"), "t.watermark_key = s.watermark_key")
        .whenMatchedUpdate(
            set={
                "last_ingestion_time": "s.last_ingestion_time",
                "updated_at": "s.updated_at",
            }
        )
        .whenNotMatchedInsert(
            values={
                "watermark_key": "s.watermark_key",
                "last_ingestion_time": "s.last_ingestion_time",
                "updated_at": "s.updated_at",
            }
        )
        .execute()
    )


def get_max_ingestion_time(df: DataFrame, column_name: str = "ingestion_time") -> Optional[object]:
    row = df.agg(_max(col(column_name)).alias("max_time")).first()
    if row is None:
        return None
    return row["max_time"]
