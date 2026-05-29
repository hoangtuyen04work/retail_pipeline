FROM apache/spark:3.5.0

USER root

RUN mkdir -p /opt/spark/jars && \
    wget -P /opt/spark/jars \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    wget -P /opt/spark/jars \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Install python + pip
RUN apt-get update && apt-get install -y \
    gcc \
    librdkafka-dev \
    wget \
    build-essential \
    libssl-dev \
    zlib1g-dev \
    libncurses5-dev \
    libncursesw5-dev \
    libreadline-dev \
    libsqlite3-dev \
    libffi-dev \
    libbz2-dev \
    liblzma-dev \
    tk-dev \
    && rm -rf /var/lib/apt/lists/*

ARG PYTHON_VERSION=3.11.9
RUN wget -q https://www.python.org/ftp/python/${PYTHON_VERSION}/Python-${PYTHON_VERSION}.tgz \
    && tar -xzf Python-${PYTHON_VERSION}.tgz \
    && cd Python-${PYTHON_VERSION} \
    && ./configure --with-ensurepip=install \
    && make -j"$(nproc)" \
    && make altinstall \
    && cd / \
    && rm -rf Python-${PYTHON_VERSION} Python-${PYTHON_VERSION}.tgz
# Install dependencies
COPY requirements-spark.txt /requirements.txt
RUN python3.11 -m ensurepip \
    && python3.11 -m pip install --no-cache-dir -r /requirements.txt

# Copy jobs
COPY commons /opt/spark/commons
COPY jobs /opt/spark/jobs
ENV PYTHONPATH="/opt/spark:${PYTHONPATH}"
WORKDIR /opt/spark/jobs