"""Reusable Spark session factory for NYC Taxi Intelligence."""

import os
from pathlib import Path

from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "NYC Taxi Intelligence",
    enable_gcs: bool = True,
    enable_bigquery: bool = False,
) -> SparkSession:
    """Create a resource-aware Spark session."""

    master = os.getenv("SPARK_MASTER", "local[4]")

    shuffle_partitions = os.getenv(
        "SPARK_SHUFFLE_PARTITIONS",
        "16",
    )

    parallelism = os.getenv(
        "SPARK_DEFAULT_PARALLELISM",
        "8",
    )

    jars_directory = Path(
        os.getenv("SPARK_JARS_DIR", "/opt/spark/jars")
    )

    jars = []

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config(
            "spark.sql.shuffle.partitions",
            shuffle_partitions,
        )
        .config(
            "spark.default.parallelism",
            parallelism,
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true",
        )
        .config(
            "spark.sql.adaptive.coalescePartitions.enabled",
            "true",
        )
        .config(
            "spark.sql.parquet.compression.codec",
            "snappy",
        )
        .config(
            "spark.sql.session.timeZone",
            "America/New_York",
        )
        .config(
            "spark.sql.ansi.enabled",
            "true",
        )
        .config(
            "spark.ui.enabled",
            "false",
        )
    )

    if enable_gcs:

        gcs_jar = (
            jars_directory
            / "gcs-connector-hadoop3-2.2.33-shaded.jar"
        )

        if not gcs_jar.is_file():
            raise FileNotFoundError(
                f"GCS connector not found: {gcs_jar}"
            )

        jars.append(str(gcs_jar))

        builder = (
            builder
            .config(
                "spark.hadoop.fs.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
            )
            .config(
                "spark.hadoop.fs.AbstractFileSystem.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
            )
            .config(
                "spark.hadoop.google.cloud.auth.type",
                "APPLICATION_DEFAULT",
            )
        )

        project_id = os.getenv("GOOGLE_CLOUD_PROJECT")

        if project_id:
            builder = builder.config(
                "spark.hadoop.fs.gs.project.id",
                project_id,
            )

    if enable_bigquery:

        bigquery_jar = (
            jars_directory
            / "spark-4.0-bigquery-0.46.2.jar"
        )

        if not bigquery_jar.is_file():
            raise FileNotFoundError(
                f"BigQuery connector not found: {bigquery_jar}"
            )

        jars.append(str(bigquery_jar))

    if jars:
        builder = builder.config(
            "spark.jars",
            ",".join(jars),
        )

    spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel(
        os.getenv("SPARK_LOG_LEVEL", "WARN")
    )

    return spark
