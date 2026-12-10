"""Monthly NYC Taxi source discovery."""

from dataclasses import dataclass

from ingestion.config import load_config


@dataclass(frozen=True)
class SourceFile:
    """Metadata describing an expected source file."""

    year: int
    month: int
    taxi_type: str
    filename: str
    source_url: str
    object_name: str
    manifest_name: str

    @property
    def period(self) -> str:
        return f"{self.year}-{self.month:02d}"


def discover_files(
    start_year: int,
    start_month: int,
    end_year: int,
    end_month: int,
    base_url: str,
    taxi_type: str = "yellow",
    bronze_prefix: str = "bronze",
    metadata_prefix: str = "metadata"
) -> list[SourceFile]:
    """Generate source metadata for an inclusive month range."""

    if not 1 <= start_month <= 12:
        raise ValueError(
            "Start month must be between 1 and 12."
        )

    if not 1 <= end_month <= 12:
        raise ValueError(
            "End month must be between 1 and 12."
        )

    if not 1 <= start_year <= 9999:
        raise ValueError("Invalid start year.")

    if not 1 <= end_year <= 9999:
        raise ValueError("Invalid end year.")

    if (start_year, start_month) > (
        end_year,
        end_month
    ):
        raise ValueError(
            "Start period cannot be after end period."
        )

    if taxi_type != "yellow":
        raise ValueError(
            "This pipeline currently supports yellow taxis only."
        )

    files = []

    year = start_year
    month = start_month

    while (year, month) <= (end_year, end_month):

        period = f"{year}-{month:02d}"

        filename = (
            f"{taxi_type}_tripdata_{period}.parquet"
        )

        source_url = (
            f"{base_url.rstrip('/')}/{filename}"
        )

        object_name = (
            f"{bronze_prefix.strip('/')}/"
            f"{taxi_type}/"
            f"year={year}/"
            f"month={month:02d}/"
            f"{filename}"
        )

        manifest_name = (
            f"{metadata_prefix.strip('/')}/"
            f"ingestion/"
            f"{taxi_type}/"
            f"{period}.json"
        )

        files.append(
            SourceFile(
                year=year,
                month=month,
                taxi_type=taxi_type,
                filename=filename,
                source_url=source_url,
                object_name=object_name,
                manifest_name=manifest_name
            )
        )

        if month == 12:
            year += 1
            month = 1
        else:
            month += 1

    return files


if __name__ == "__main__":

    config = load_config()

    source = config.settings["source"]
    storage = config.settings["storage"]

    files = discover_files(
        start_year=source["start_year"],
        start_month=source["start_month"],
        end_year=source["end_year"],
        end_month=source["end_month"],
        base_url=source["base_url"],
        taxi_type=source["taxi_type"],
        bronze_prefix=storage["bronze_prefix"],
        metadata_prefix=storage["metadata_prefix"]
    )

    print("=" * 60)
    print("NYC TAXI INTELLIGENCE - SOURCE DISCOVERY")
    print("=" * 60)

    local_count = 0

    for index, file in enumerate(files, start=1):

        local_exists = (
            config.local_data_dir / file.filename
        ).is_file()

        existing_exists = (
            config.existing_data_dir is not None
            and (
                config.existing_data_dir / file.filename
            ).is_file()
        )

        available_locally = (
            local_exists or existing_exists
        )

        if available_locally:
            local_count += 1

        status = (
            "LOCAL AVAILABLE"
            if available_locally
            else "LOCAL MISSING"
        )

        print(
            f"{index:02d}. "
            f"{file.filename} | {status}"
        )

    print("-" * 60)
    print(f"Expected source files: {len(files)}")
    print(f"Available locally: {local_count}")
    print(f"Missing locally: {len(files) - local_count}")

    print("=" * 60)
    print("Source discovery completed successfully.")