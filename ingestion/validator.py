"""Parquet integrity and schema validation."""

import hashlib
import logging
import time

from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.config import PipelineConfig, load_config
from ingestion.discovery import discover_files
from ingestion.downloader import download_file


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ValidationResult:
    """Validated source file metadata."""

    filename: str
    size_bytes: int
    sha256: str
    row_count: int
    column_count: int
    row_group_count: int
    schema: dict[str, str]
    duration_seconds: float


class DataValidationError(Exception):
    """Raised when a source file fails validation."""


def calculate_sha256(path: Path) -> str:
    """Calculate SHA-256 without loading the entire file."""

    checksum = hashlib.sha256()

    with path.open("rb") as file:

        for chunk in iter(
            lambda: file.read(1048576),
            b""
        ):

            checksum.update(chunk)

    return checksum.hexdigest()


def validate_parquet_magic_bytes(path: Path) -> None:
    """Check the standard Parquet header and footer."""

    with path.open("rb") as file:

        header = file.read(4)

        file.seek(-4, 2)

        footer = file.read(4)

    if header != b"PAR1" or footer != b"PAR1":

        raise DataValidationError(
            f"Invalid Parquet header or footer: {path.name}"
        )


def validate_column_types(schema: pa.Schema) -> None:
    """Validate essential NYC Taxi column types."""

    timestamp_columns = [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime"
    ]

    numeric_columns = [
        "VendorID",
        "passenger_count",
        "trip_distance",
        "PULocationID",
        "DOLocationID",
        "payment_type",
        "fare_amount",
        "tip_amount",
        "total_amount"
    ]

    for column in timestamp_columns:

        data_type = schema.field(column).type

        if not pa.types.is_timestamp(data_type):

            raise DataValidationError(
                f"Column {column} must be a timestamp. "
                f"Actual type: {data_type}"
            )

    for column in numeric_columns:

        data_type = schema.field(column).type

        is_numeric = (
            pa.types.is_integer(data_type)
            or pa.types.is_floating(data_type)
            or pa.types.is_decimal(data_type)
        )

        if not is_numeric:

            raise DataValidationError(
                f"Column {column} must be numeric. "
                f"Actual type: {data_type}"
            )


def validate_file(
    path: Path,
    config: PipelineConfig
) -> ValidationResult:
    """Validate file structure, readability and schema."""

    start_time = time.perf_counter()

    path = Path(path)

    settings = config.settings["validation"]

    if not path.is_file():

        raise DataValidationError(
            f"Source file does not exist: {path}"
        )

    if path.suffix.lower() != ".parquet":

        raise DataValidationError(
            f"Unsupported file format: {path.suffix}"
        )

    size_bytes = path.stat().st_size

    if size_bytes < max(
        12,
        settings["minimum_file_size_bytes"]
    ):

        raise DataValidationError(
            f"File is too small: {size_bytes} bytes."
        )

    validate_parquet_magic_bytes(path)

    try:

        with pq.ParquetFile(path) as parquet_file:

            metadata = parquet_file.metadata

            schema = parquet_file.schema_arrow

            row_count = metadata.num_rows

            column_count = len(schema.names)

            row_group_count = metadata.num_row_groups

            if row_count < settings["minimum_row_count"]:

                raise DataValidationError(
                    f"Insufficient rows: {row_count}"
                )

            if len(schema.names) != len(set(schema.names)):

                raise DataValidationError(
                    "Duplicate column names detected."
                )

            required_columns = set(
                settings["required_columns"]
            )

            actual_columns = set(schema.names)

            missing_columns = (
                required_columns - actual_columns
            )

            if missing_columns:

                raise DataValidationError(
                    f"Missing required columns: "
                    f"{sorted(missing_columns)}"
                )

            validate_column_types(schema)

            # Read all columns in bounded batches to detect
            # unreadable Parquet data pages.

            scanned_rows = 0

            for batch in parquet_file.iter_batches(
                batch_size=65536
            ):

                scanned_rows += batch.num_rows

            if scanned_rows != row_count:

                raise DataValidationError(
                    f"Row count mismatch: metadata={row_count}, "
                    f"scanned={scanned_rows}"
                )

            schema_details = {
                field.name: str(field.type)
                for field in schema
            }

    except DataValidationError:

        raise

    except (pa.ArrowException, OSError, ValueError) as error:

        raise DataValidationError(
            f"Unable to read Parquet file: {path.name}"
        ) from error

    if settings["checksum_algorithm"] != "sha256":

        raise DataValidationError(
            "Unsupported checksum algorithm."
        )

    sha256 = calculate_sha256(path)

    duration = round(
        time.perf_counter() - start_time,
        3
    )

    logger.info(
        "Validated %s: %s rows, %s columns",
        path.name,
        row_count,
        column_count
    )

    return ValidationResult(
        filename=path.name,
        size_bytes=size_bytes,
        sha256=sha256,
        row_count=row_count,
        column_count=column_count,
        row_group_count=row_group_count,
        schema=schema_details,
        duration_seconds=duration
    )


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    config = load_config()

    files = discover_files(
        start_year=2024,
        start_month=1,
        end_year=2024,
        end_month=1,
        base_url=config.settings["source"]["base_url"]
    )

    downloaded = download_file(files[0], config)

    result = validate_file(
        downloaded.path,
        config
    )

    print("=" * 70)
    print("NYC TAXI INTELLIGENCE - PARQUET VALIDATION")
    print("=" * 70)

    print(f"Filename: {result.filename}")
    print(f"Size bytes: {result.size_bytes:,}")
    print(f"Size MiB: {result.size_bytes / 1048576:.2f}")
    print(f"Rows: {result.row_count:,}")
    print(f"Columns: {result.column_count}")
    print(f"Row groups: {result.row_group_count}")
    print(f"SHA-256: {result.sha256}")
    print(f"Duration: {result.duration_seconds:.3f} seconds")

    print("-" * 70)
    print("PARQUET SCHEMA")
    print("-" * 70)

    for name, data_type in result.schema.items():

        print(f"{name:<30} {data_type}")

    print("=" * 70)
    print("VALIDATION STATUS: PASSED")
    print("=" * 70)