"""Shared fixtures for Spark transformation tests."""

import pytest

from datetime import datetime

from processing.spark_session import create_spark_session
from processing.quality_rules import load_quality_config


@pytest.fixture(scope="session")
def spark():

    session = create_spark_session(
        app_name="NYC Taxi Intelligence - Automated Tests",
        enable_gcs=False,
        enable_bigquery=False,
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def quality_config():

    return load_quality_config()


@pytest.fixture
def source_manifest():

    return {
        "filename": "yellow_tripdata_2024-01.parquet",
        "object_uri": (
            "gs://test-bucket/bronze/yellow/"
            "year=2024/month=01/"
            "yellow_tripdata_2024-01.parquet"
        ),
        "generation": "123456789",
        "sha256": "a" * 64,
        "run_id": "test-ingestion-run",
        "period": "2024-01",
        "row_count": 1,
    }


@pytest.fixture
def make_raw_dataframe(spark):

    schema = """
        VendorID INT,
        tpep_pickup_datetime TIMESTAMP_NTZ,
        tpep_dropoff_datetime TIMESTAMP_NTZ,
        passenger_count BIGINT,
        trip_distance DOUBLE,
        RatecodeID BIGINT,
        store_and_fwd_flag STRING,
        PULocationID INT,
        DOLocationID INT,
        payment_type BIGINT,
        fare_amount DOUBLE,
        extra DOUBLE,
        mta_tax DOUBLE,
        tip_amount DOUBLE,
        tolls_amount DOUBLE,
        improvement_surcharge DOUBLE,
        total_amount DOUBLE,
        congestion_surcharge DOUBLE,
        Airport_fee DOUBLE
    """

    default_record = {
        "VendorID": 2,
        "tpep_pickup_datetime": datetime(
            2024, 1, 15, 10, 0, 0
        ),
        "tpep_dropoff_datetime": datetime(
            2024, 1, 15, 10, 20, 0
        ),
        "passenger_count": 2,
        "trip_distance": 5.0,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 161,
        "DOLocationID": 237,
        "payment_type": 1,
        "fare_amount": 20.0,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 4.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 29.0,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    }

    def factory(*overrides):

        records = [
            {**default_record, **changes}
            for changes in overrides
        ]

        return spark.createDataFrame(
            records,
            schema=schema,
        )

    return factory
