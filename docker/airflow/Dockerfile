FROM apache/airflow:2.10.4-python3.11

USER root

# Install Java and basic utilities for Spark submit
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    ca-certificates \
    wget \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# 👉 Copy Spark client (IMPORTANT)
COPY --from=apache/spark:3.5.0 /opt/spark /opt/spark
ENV PATH="/opt/spark/bin:${PATH}"

# Preload AWS S3A dependencies to avoid Maven/Ivy downloads at runtime
RUN mkdir -p /opt/spark/jars && \
    wget -q -P /opt/spark/jars \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    wget -q -P /opt/spark/jars \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Create logs folder
RUN mkdir -p /opt/airflow/logs

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /requirements.txt

ENV PYTHONPATH=/opt/airflow:/opt/airflow/jobs:/opt/airflow/commons
ENV AIRFLOW_CORE_DAGS_FOLDER=/opt/airflow/dags