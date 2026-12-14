FROM nyc-taxi-spark:1.0 AS spark-source

FROM apache/airflow:3.1.0-python3.12

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV SPARK_JARS_DIR=/opt/spark/jars

COPY --from=spark-source /opt/spark/jars /opt/spark/jars

RUN mkdir -p /opt/venvs \
    && chown -R airflow:0 /opt/venvs \
    && chmod -R g+rwX /opt/venvs

USER airflow

COPY --chown=airflow:0 requirements.txt /tmp/requirements-pipeline.txt
COPY --chown=airflow:0 requirements-dbt.txt /tmp/requirements-dbt.txt

RUN python -m venv /opt/venvs/pipeline \
    && /opt/venvs/pipeline/bin/pip install --no-cache-dir \
        -r /tmp/requirements-pipeline.txt \
        pyspark==4.0.3 \
    && /opt/venvs/pipeline/bin/pip check

RUN python -m venv /opt/venvs/dbt \
    && /opt/venvs/dbt/bin/pip install --no-cache-dir \
        -r /tmp/requirements-dbt.txt \
    && /opt/venvs/dbt/bin/pip check
