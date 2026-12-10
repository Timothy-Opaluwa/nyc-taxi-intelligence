"""Automated tests for monthly source discovery."""

import pytest

from ingestion.config import load_config
from ingestion.discovery import discover_files


@pytest.fixture
def discovery_settings():
    """Load source discovery configuration."""

    config = load_config()

    source = config.settings["source"]
    storage = config.settings["storage"]

    return {
        "base_url": source["base_url"],
        "taxi_type": source["taxi_type"],
        "bronze_prefix": storage["bronze_prefix"],
        "metadata_prefix": storage["metadata_prefix"]
    }


def discover(start_year, start_month,
             end_year, end_month, settings):
    """Discover files for a specified period."""

    return discover_files(
        start_year=start_year,
        start_month=start_month,
        end_year=end_year,
        end_month=end_month,
        **settings
    )


def test_single_month(discovery_settings):

    files = discover(
        2024, 1, 2024, 1,
        discovery_settings
    )

    assert len(files) == 1
    assert files[0].period == "2024-01"


def test_full_year(discovery_settings):

    files = discover(
        2024, 1, 2024, 12,
        discovery_settings
    )

    assert len(files) == 12
    assert files[0].period == "2024-01"
    assert files[-1].period == "2024-12"


def test_cross_year_discovery(discovery_settings):

    files = discover(
        2023, 11, 2024, 2,
        discovery_settings
    )

    periods = [file.period for file in files]

    assert periods == [
        "2023-11",
        "2023-12",
        "2024-01",
        "2024-02"
    ]


def test_filename_generation(discovery_settings):

    files = discover(
        2024, 2, 2024, 2,
        discovery_settings
    )

    assert files[0].filename == (
        "yellow_tripdata_2024-02.parquet"
    )


def test_source_url(discovery_settings):

    files = discover(
        2024, 1, 2024, 1,
        discovery_settings
    )

    assert files[0].source_url == (
        "https://d37ci6vzurychx.cloudfront.net/"
        "trip-data/yellow_tripdata_2024-01.parquet"
    )


def test_bronze_object_path(discovery_settings):

    files = discover(
        2024, 1, 2024, 1,
        discovery_settings
    )

    assert files[0].object_name == (
        "bronze/yellow/year=2024/month=01/"
        "yellow_tripdata_2024-01.parquet"
    )


def test_manifest_path(discovery_settings):

    files = discover(
        2024, 1, 2024, 1,
        discovery_settings
    )

    assert files[0].manifest_name == (
        "metadata/ingestion/yellow/2024-01.json"
    )


def test_unique_filenames(discovery_settings):

    files = discover(
        2024, 1, 2024, 12,
        discovery_settings
    )

    filenames = [file.filename for file in files]

    assert len(filenames) == len(set(filenames))


def test_unique_object_paths(discovery_settings):

    files = discover(
        2024, 1, 2024, 12,
        discovery_settings
    )

    paths = [file.object_name for file in files]

    assert len(paths) == len(set(paths))


def test_unique_manifest_paths(discovery_settings):

    files = discover(
        2024, 1, 2024, 12,
        discovery_settings
    )

    paths = [file.manifest_name for file in files]

    assert len(paths) == len(set(paths))


def test_chronological_order(discovery_settings):

    files = discover(
        2024, 1, 2024, 12,
        discovery_settings
    )

    periods = [file.period for file in files]

    assert periods == sorted(periods)


@pytest.mark.parametrize(
    "start_year,start_month,end_year,end_month",
    [
        (2024, 0, 2024, 12),
        (2024, 13, 2024, 12),
        (2024, 1, 2024, 13),
        (2024, 12, 2024, 1),
        (2025, 1, 2024, 12)
    ]
)
def test_invalid_periods(
    start_year,
    start_month,
    end_year,
    end_month,
    discovery_settings
):

    with pytest.raises(ValueError):

        discover(
            start_year,
            start_month,
            end_year,
            end_month,
            discovery_settings
        )