"""Automated tests for quality rules and silver transformations."""

from datetime import datetime
from decimal import Decimal

import pytest

from pyspark.sql.types import DecimalType

from processing.transform_silver import (
    COLUMN_MAPPING,
    add_record_fingerprint,
    prepare_classified_data,
    build_silver_dataframe,
    build_quarantine_dataframe,
)

from processing.profile_bronze import FINANCIAL_COLUMNS


@pytest.fixture
def classify(
    make_raw_dataframe,
    quality_config,
    source_manifest,
):

    def factory(*overrides):

        raw = make_raw_dataframe(*overrides)

        return prepare_classified_data(
            raw=raw,
            year=2024,
            month=1,
            manifest=source_manifest,
            config=quality_config,
        )

    return factory


@pytest.fixture
def normal_silver(classify, quality_config):

    return build_silver_dataframe(
        classify({}),
        quality_config,
    )


# --------------------------------------------------
# QUALITY CLASSIFICATION TESTS
# --------------------------------------------------


def test_normal_record_is_accepted(classify):

    row = classify({}).first()

    assert row.quality_status == "ACCEPTED"


@pytest.mark.parametrize(
    "changes,expected_warning",
    [
        (
            {"trip_distance": 0.0},
            "ZERO_DISTANCE",
        ),
        (
            {"passenger_count": None},
            "MISSING_OPTIONAL_FIELDS",
        ),
        (
            {"passenger_count": 0},
            "PASSENGER_COUNT_OUTSIDE_RANGE",
        ),
        (
            {"fare_amount": -20.0},
            "NEGATIVE_FINANCIAL_VALUE",
        ),
        (
            {"trip_distance": 150.0},
            "DISTANCE_OUTLIER",
        ),
        (
            {
                "tpep_dropoff_datetime": datetime(
                    2024, 1, 15, 10, 0, 0
                )
            },
            "ZERO_DURATION",
        ),
    ],
)
def test_flagged_records(
    classify,
    changes,
    expected_warning,
):

    row = classify(changes).first()

    assert row.quality_status == "FLAGGED"

    assert expected_warning in row.quality_warnings


def test_reversed_timestamp_is_rejected(classify):

    row = classify({
        "tpep_dropoff_datetime": datetime(
            2024, 1, 15, 9, 50, 0
        )
    }).first()

    assert row.quality_status == "REJECTED"

    assert (
        "DROPOFF_BEFORE_PICKUP"
        in row.rejection_reasons
    )


def test_rejected_record_metric_eligibility(classify):

    row = classify({
        "tpep_dropoff_datetime": datetime(
            2024, 1, 15, 9, 50, 0
        )
    }).first()

    assert not row.is_financial_metric_eligible
    assert not row.is_distance_metric_eligible
    assert not row.is_duration_metric_eligible
    assert not row.is_passenger_metric_eligible


# --------------------------------------------------
# FINGERPRINT TESTS
# --------------------------------------------------


def test_fingerprint_format(make_raw_dataframe):

    raw = make_raw_dataframe({})

    fingerprint = (
        add_record_fingerprint(raw)
        .first()
        .record_fingerprint
    )

    assert len(fingerprint) == 64

    assert all(
        character in "0123456789abcdef"
        for character in fingerprint
    )


def test_identical_records_have_same_fingerprint(
    make_raw_dataframe,
):

    raw = make_raw_dataframe({}, {})

    fingerprints = [
        row.record_fingerprint
        for row in add_record_fingerprint(raw)
        .select("record_fingerprint")
        .collect()
    ]

    assert len(fingerprints) == 2

    assert fingerprints[0] == fingerprints[1]


def test_changed_record_has_different_fingerprint(
    make_raw_dataframe,
):

    raw = make_raw_dataframe(
        {},
        {"fare_amount": 25.0},
    )

    fingerprints = [
        row.record_fingerprint
        for row in add_record_fingerprint(raw)
        .select("record_fingerprint")
        .collect()
    ]

    assert len(set(fingerprints)) == 2


def test_fingerprint_independent_of_column_order(
    make_raw_dataframe,
):

    raw = make_raw_dataframe({})

    reordered = raw.select(
        *reversed(raw.columns)
    )

    original_hash = (
        add_record_fingerprint(raw)
        .first()
        .record_fingerprint
    )

    reordered_hash = (
        add_record_fingerprint(reordered)
        .first()
        .record_fingerprint
    )

    assert original_hash == reordered_hash


# --------------------------------------------------
# SCHEMA AND FINANCIAL PRECISION TESTS
# --------------------------------------------------


def test_standardized_column_names(normal_silver):

    for original, standardized in COLUMN_MAPPING.items():

        assert original not in normal_silver.columns

        assert standardized in normal_silver.columns


def test_financial_decimal_types(
    normal_silver,
    quality_config,
):

    expected_type = DecimalType(
        quality_config["financial_precision"]["precision"],
        quality_config["financial_precision"]["scale"],
    )

    for original in FINANCIAL_COLUMNS:

        column = COLUMN_MAPPING.get(
            original,
            original,
        )

        assert (
            normal_silver.schema[column].dataType
            == expected_type
        )


def test_financial_values(normal_silver):

    row = normal_silver.first()

    assert row.fare_amount == Decimal("20.00")

    assert row.tip_amount == Decimal("4.00")

    assert row.total_amount == Decimal("29.00")


# --------------------------------------------------
# BUSINESS METRIC TESTS
# --------------------------------------------------


def test_trip_duration(normal_silver):

    row = normal_silver.first()

    assert row.trip_duration_seconds == 1200

    assert row.trip_duration_minutes == pytest.approx(
        20.0
    )


def test_average_speed(normal_silver):

    row = normal_silver.first()

    assert row.average_speed_mph == pytest.approx(
        15.0
    )


def test_fare_per_mile(normal_silver):

    row = normal_silver.first()

    assert row.fare_per_mile == Decimal("4.00")


def test_tip_percentage(normal_silver):

    row = normal_silver.first()

    assert row.tip_percentage == Decimal("20.00")


def test_calendar_fields(normal_silver):

    row = normal_silver.first()

    assert row.pickup_year == 2024
    assert row.pickup_month == 1
    assert row.pickup_hour == 10
    assert row.pickup_day_name == "Monday"
    assert row.is_weekend is False


def test_distance_category(normal_silver):

    row = normal_silver.first()

    assert row.distance_category == "MEDIUM"


# --------------------------------------------------
# METRIC ELIGIBILITY TESTS
# --------------------------------------------------


def test_zero_distance_metrics(
    classify,
    quality_config,
):

    silver = build_silver_dataframe(
        classify({"trip_distance": 0.0}),
        quality_config,
    )

    row = silver.first()

    assert not row.is_distance_metric_eligible

    assert row.eligible_trip_distance_miles is None

    assert row.fare_per_mile is None

    assert row.average_speed_mph is None

    assert row.distance_category == "NOT_ELIGIBLE"


def test_zero_duration_metrics(
    classify,
    quality_config,
):

    silver = build_silver_dataframe(
        classify({
            "tpep_dropoff_datetime": datetime(
                2024, 1, 15, 10, 0, 0
            )
        }),
        quality_config,
    )

    row = silver.first()

    assert not row.is_duration_metric_eligible

    assert row.trip_duration_seconds is None

    assert row.trip_duration_minutes is None

    assert row.average_speed_mph is None


def test_missing_passenger_count(
    classify,
    quality_config,
):

    silver = build_silver_dataframe(
        classify({"passenger_count": None}),
        quality_config,
    )

    row = silver.first()

    assert not row.is_passenger_metric_eligible

    assert row.eligible_passenger_count is None

    assert row.quality_status == "FLAGGED"


def test_negative_financial_adjustment_preserved(
    classify,
    quality_config,
):

    silver = build_silver_dataframe(
        classify({"fare_amount": -20.0}),
        quality_config,
    )

    row = silver.first()

    assert row.fare_amount == Decimal("-20.00")

    assert row.is_potential_financial_adjustment

    assert row.quality_status == "FLAGGED"

    assert row.fare_per_mile is None

    assert row.tip_percentage is None


# --------------------------------------------------
# LINEAGE AND QUARANTINE TESTS
# --------------------------------------------------


def test_source_lineage(
    normal_silver,
    source_manifest,
):

    row = normal_silver.first()

    assert row.source_period == "2024-01"

    assert (
        row.source_filename
        == source_manifest["filename"]
    )

    assert (
        row.source_generation
        == source_manifest["generation"]
    )

    assert (
        row.source_sha256
        == source_manifest["sha256"]
    )

    assert (
        row.source_object_uri
        == source_manifest["object_uri"]
    )

    assert (
        row.source_ingestion_run_id
        == source_manifest["run_id"]
    )


def test_quarantine_preserves_original_values(
    classify,
):

    invalid_dropoff = datetime(
        2024, 1, 15, 9, 50, 0
    )

    classified = classify({
        "tpep_dropoff_datetime": invalid_dropoff,
    })

    quarantine = build_quarantine_dataframe(
        classified
    )

    row = quarantine.first()

    assert row.VendorID == 2

    assert row.tpep_dropoff_datetime == invalid_dropoff

    assert row.fare_amount == 20.0

    assert row.quality_status == "REJECTED"


def test_silver_quarantine_reconciliation(
    classify,
    quality_config,
):

    classified = classify(
        {},
        {"trip_distance": 0.0},
        {
            "tpep_dropoff_datetime": datetime(
                2024, 1, 15, 9, 50, 0
            )
        },
    )

    silver = build_silver_dataframe(
        classified,
        quality_config,
    )

    quarantine = build_quarantine_dataframe(
        classified
    )

    assert classified.count() == 3

    assert silver.count() == 2

    assert quarantine.count() == 1

    statuses = {
        row.quality_status
        for row in silver
        .select("quality_status")
        .collect()
    }

    assert statuses == {
        "ACCEPTED",
        "FLAGGED",
    }
