from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.python import PythonOperator
from datetime import timedelta, datetime
import subprocess

default_args = {
    "owner": "data_engineering",
    "start_date": datetime(2026, 4, 15),
    "retries": 1,
    "retry_delay": timedelta(seconds=30)
}

# 👉 function generate data (không cần spark)
def generate_data_func():
    subprocess.run(["python", "/opt/airflow/data/data_generator.py"], check=True, cwd="/opt/airflow")

with DAG(
    dag_id="retail_sales_pipeline",
    default_args=default_args,
    schedule_interval=timedelta(minutes=5),
    catchup=False,
    tags=["retail", "sales", "etl"]
) as dag:
    spark_packages = "io.delta:delta-spark_2.12:3.1.0"
    spark_jars = (
        "/opt/spark/jars/hadoop-aws-3.3.4.jar,"
        "/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar"
    )

    # 🟦 Generate data
    generate_data = PythonOperator(
        task_id="generate_new_data",
        python_callable=generate_data_func
    )

    # 🟫 Bronze
    bronze = SparkSubmitOperator(
        task_id="bronze_ingestion",
        application="/opt/airflow/jobs/bronze/job.py",
        conn_id="spark_default",
        packages=spark_packages,
        jars=spark_jars,
    )

    # 🟪 Silver
    silver = SparkSubmitOperator(
        task_id="silver_transformation",
        application="/opt/airflow/jobs/silver/job.py",
        conn_id="spark_default",
        packages=spark_packages,
        jars=spark_jars,
    )

    # 🟨 Gold
    gold = SparkSubmitOperator(
        task_id="gold_aggregation",
        application="/opt/airflow/jobs/gold/job.py",
        conn_id="spark_default",
        packages=spark_packages,
        jars=spark_jars,
    )

    generate_data >> bronze >> silver >> gold