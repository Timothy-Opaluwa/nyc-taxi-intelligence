"""Automated tests for Parquet data validation."""

import hashlib

from datetime import datetime
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.validator import (
    DataValidationError,
    calculate_sha256,
    validate_file
)


@pytest.fixture
def config():
    """Create isolated validation settings."""

    return SimpleNamespace(
        settings={
            "validation": {
                "minimum_file_size_bytes": 1024,
                "minimum_row_count": 1,
                "checksum_algorithm": "sha256",
                "required_columns": [
                    "VendorID",
                    "tpep_pickup_datetime",
                    "tpep_dropoff_datetime",
                    "passenger_count",
                    "trip_distance",
                    "PULocationID",
                    "DOLocationID",
                    "payment_type",
                    "fare_amount",
                    "tip_amount",
                    "total_amount"
                ]
            }
        }
    )


@pytest.fixture
def valid_table():
    """Create a small realistic taxi dataset."""

    return pa.table({
        "VendorID": pa.array(
            [1, 2, 1],
            type=pa.int32()
        ),
        "tpep_pickup_datetime": pa.array(
            [
                datetime(2024, 1, 1, 10, 0),
                datetime(2024, 1, 1, 11, 0),
                datetime(2024, 1, 1, 12, 0)
            ],
            type=pa.timestamp("us")
        ),
        "tpep_dropoff_datetime": pa.array(
            [
                datetime(2024, 1, 1, 10, 20),
                datetime(2024, 1, 1, 11, 30),
                datetime(2024, 1, 1, 12, 15)
            ],
            type=pa.timestamp("us")
        ),
        "passenger_count": [1, 2, 1],
        "trip_distance": [3.5, 5.2, 2.1],
        "PULocationID": [100, 101, 102],
        "DOLocationID": [200, 201, 202],
        "payment_type": [1, 2, 1],
        "fare_amount": [15.0, 25.0, 10.0],
        "tip_amount": [3.0, 0.0, 2.0],
        "total_amount": [18.0, 25.0, 12.0]
    })


@pytest.fixture
def valid_file(tmp_path, valid_table):
    """Write a valid temporary Parquet file."""

    path = tmp_path / "valid_taxi.parquet"

    pq.write_table(valid_table, path)

    return path


def test_valid_parquet_file(valid_file, config):

    result = validate_file(
        valid_file,
        config
    )

    assert result.filename == valid_file.name
    assert result.row_count == 3
    assert result.column_count == 11
    assert result.row_group_count == 1
    assert result.size_bytes == valid_file.stat().st_size


def test_sha256_calculation(valid_file):

    expected = hashlib.sha256(
        valid_file.read_bytes()
    ).hexdigest()

    assert calculate_sha256(valid_file) == expected


def test_validation_checksum(valid_file, config):

    result = validate_file(valid_file, config)

    assert len(result.sha256) == 64

    assert result.sha256 == calculate_sha256(
        valid_file
    )


def test_deterministic_checksum(valid_file):

    first = calculate_sha256(valid_file)
    second = calculate_sha256(valid_file)

    assert first == second


def test_checksum_changes_when_content_changes(
    tmp_path
):

    path = tmp_path / "checksum_test.bin"

    path.write_bytes(b"original content")

    first = calculate_sha256(path)

    path.write_bytes(b"modified content")

    second = calculate_sha256(path)

    assert first != second


def test_missing_file(tmp_path, config):

    path = tmp_path / "missing.parquet"

    with pytest.raises(
        (DataValidationError, FileNotFoundError)
    ):

        validate_file(path, config)


def test_invalid_extension(
    tmp_path,
    valid_table,
    config
):

    path = tmp_path / "taxi.txt"

    pq.write_table(valid_table, path)

    with pytest.raises(DataValidationError):

        validate_file(path, config)


def test_file_too_small(tmp_path, config):

    path = tmp_path / "small.parquet"

    path.write_bytes(b"PAR1PAR1")

    with pytest.raises(DataValidationError):

        validate_file(path, config)


def test_corrupted_parquet(tmp_path, config):

    path = tmp_path / "corrupted.parquet"

    path.write_bytes(b"X" * 2048)

    with pytest.raises(DataValidationError):

        validate_file(path, config)


def test_invalid_parquet_footer(
    tmp_path,
    valid_file,
    config
):

    path = tmp_path / "invalid_footer.parquet"

    content = valid_file.read_bytes()

    path.write_bytes(
        content[:-4] + b"XXXX"
    )

    with pytest.raises(DataValidationError):

        validate_file(path, config)


def test_empty_parquet(
    tmp_path,
    valid_table,
    config
):

    path = tmp_path / "empty.parquet"

    pq.write_table(
        valid_table.slice(0, 0),
        path
    )

    with pytest.raises(DataValidationError):

        validate_file(path, config)


@pytest.mark.parametrize(
    "missing_column",
    [
        "VendorID",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "passenger_count",
        "trip_distance",
        "PULocationID",
        "DOLocationID",
        "payment_type",
        "fare_amount",
        "tip_amount",
        "total_amount"
    ]
)
def test_missing_required_column(
    tmp_path,
    valid_table,
    config,
    missing_column
):

    path = tmp_path / "missing_column.parquet"

    modified_table = valid_table.drop(
        [missing_column]
    )

    pq.write_table(modified_table, path)

    with pytest.raises(DataValidationError):

        validate_file(path, config)


@pytest.mark.parametrize(
    "column_name",
    [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "trip_distance",
        "fare_amount",
        "tip_amount",
        "total_amount"
    ]
)
def test_invalid_column_type(
    tmp_path,
    valid_table,
    config,
    column_name
):

    path = tmp_path / "invalid_type.parquet"

    index = valid_table.schema.get_field_index(
        column_name
    )

    modified_table = valid_table.set_column(
        index,
        column_name,
        pa.array(["invalid", "invalid", "invalid"])
    )

    pq.write_table(modified_table, path)

    with pytest.raises(DataValidationError):

        validate_file(path, config)


def test_multiple_row_groups(
    tmp_path,
    valid_table,
    config
):

    path = tmp_path / "multiple_groups.parquet"

    pq.write_table(
        valid_table,
        path,
        row_group_size=1
    )

    result = validate_file(path, config)

    assert result.row_count == 3
    assert result.row_group_count == 3


def test_schema_metadata(valid_file, config):

    result = validate_file(valid_file, config)

    assert result.schema["VendorID"] == "int32"

    assert result.schema[
        "tpep_pickup_datetime"
    ] == "timestamp[us]"

    assert result.schema["fare_amount"] == "double"


def test_negative_financial_adjustments_preserved(
    tmp_path,
    valid_table,
    config
):

    path = tmp_path / "negative_fare.parquet"

    index = valid_table.schema.get_field_index(
        "fare_amount"
    )

    modified_table = valid_table.set_column(
        index,
        "fare_amount",
        pa.array([-15.0, 25.0, 10.0])
    )

    pq.write_table(modified_table, path)

    result = validate_file(path, config)

    assert result.row_count == 3


def test_additional_columns_allowed(
    tmp_path,
    valid_table,
    config
):

    path = tmp_path / "extra_column.parquet"

    modified_table = valid_table.append_column(
        "Airport_fee",
        pa.array([0.0, 1.75, 0.0])
    )

    pq.write_table(modified_table, path)

    result = validate_file(path, config)

    assert result.column_count == 12
    assert result.row_count == 3
    assert "Airport_fee" in result.schema