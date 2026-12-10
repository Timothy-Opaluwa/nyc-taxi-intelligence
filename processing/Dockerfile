FROM python:3.12-slim-bookworm

LABEL project="nyc-taxi-intelligence"
LABEL component="spark-processing"
LABEL version="1.0.0"

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1
ENV PIP_DEFAULT_TIMEOUT=300
ENV PIP_RETRIES=10
ENV PIP_DISABLE_PIP_VERSION_CHECK=1

# Install Java and required system utilities
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    procps \
    curl \
    ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Java configuration
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Install pinned Python dependencies
RUN python -m pip install --no-cache-dir \
    pyspark==4.0.3 \
    google-cloud-storage==3.18.0 \
    google-crc32c==1.9.1 \
    python-dotenv==1.2.4 \
    pytest==9.2.0

# Pin cloud connector versions
ARG GCS_CONNECTOR_VERSION=2.2.33
ARG BIGQUERY_CONNECTOR_VERSION=0.46.2

# Download cloud connectors
RUN mkdir -p /opt/spark/jars && \
    curl --fail --location --retry 5 \
    "https://repo.maven.apache.org/maven2/com/google/cloud/bigdataoss/gcs-connector/hadoop3-${GCS_CONNECTOR_VERSION}/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}-shaded.jar" \
    --output "/opt/spark/jars/gcs-connector-hadoop3-${GCS_CONNECTOR_VERSION}-shaded.jar" && \
    curl --fail --location --retry 5 \
    "https://repo.maven.apache.org/maven2/com/google/cloud/spark/spark-4.0-bigquery/${BIGQUERY_CONNECTOR_VERSION}/spark-4.0-bigquery-${BIGQUERY_CONNECTOR_VERSION}.jar" \
    --output "/opt/spark/jars/spark-4.0-bigquery-${BIGQUERY_CONNECTOR_VERSION}.jar"

# PySpark configuration
ENV PYSPARK_PYTHON=/usr/local/bin/python
ENV PYSPARK_DRIVER_PYTHON=/usr/local/bin/python
ENV SPARK_LOCAL_IP=127.0.0.1

ENV SPARK_JARS_DIR=/opt/spark/jars
ENV PYTHONPATH=/app

WORKDIR /app

CMD ["python", "--version"]