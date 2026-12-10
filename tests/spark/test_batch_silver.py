"""Automated tests for incremental batch coordination."""

import pytest

from processing.batch_silver import (
    discover_periods,
    validate_month_result,
)

from processing.silver_pipeline import (
    parse_period,
    config_fingerprint,
)


@pytest.fixture
def valid_manifest():

    return {
        "status": "success",
        "period": "2024-01",
        "bronze_rows": 100,
        "accepted_rows": 90,
        "flagged_rows": 8,
        "rejected_rows": 2,
        "silver": {
            "row_count": 98,
            "file_count": 4,
            "size_bytes": 10000,
        },
        "quarantine": {
            "row_count": 2,
            "file_count": 1,
            "size_bytes": 500,
        },
    }


def test_discover_single_month():

    assert discover_periods(
        (2024, 1),
        (2024, 1),
    ) == [(2024, 1)]


def test_discover_full_year():

    periods = discover_periods(
        (2024, 1),
        (2024, 12),
    )

    assert len(periods) == 12

    assert periods[0] == (2024, 1)

    assert periods[-1] == (2024, 12)


def test_discover_across_year_boundary():

    assert discover_periods(
        (2024, 11),
        (2025, 2),
    ) == [
        (2024, 11),
        (2024, 12),
        (2025, 1),
        (2025, 2),
    ]


def test_reversed_period_range():

    with pytest.raises(ValueError):

        discover_periods(
            (2024, 12),
            (2024, 1),
        )


def test_parse_valid_period():

    assert parse_period(
        "2024-01"
    ) == (2024, 1)


@pytest.mark.parametrize(
    "value",
    [
        "2024-13",
        "2024-00",
        "2024",
        "January",
        "2024/01",
        "2024-1",
    ],
)
def test_parse_invalid_period(value):

    from argparse import ArgumentTypeError

    with pytest.raises(ArgumentTypeError):

        parse_period(value)


def test_valid_month_reconciliation(
    valid_manifest,
):

    result = validate_month_result(
        valid_manifest,
        "2024-01",
    )

    assert result["bronze_rows"] == 100

    assert result["silver_rows"] == 98

    assert result["quarantine_rows"] == 2


def test_unsuccessful_manifest(valid_manifest):

    valid_manifest["status"] = "failed"

    with pytest.raises(RuntimeError):

        validate_month_result(
            valid_manifest,
            "2024-01",
        )


def test_manifest_period_mismatch(valid_manifest):

    with pytest.raises(RuntimeError):

        validate_month_result(
            valid_manifest,
            "2024-02",
        )


def test_silver_reconciliation_failure(
    valid_manifest,
):

    valid_manifest["silver"]["row_count"] = 97

    with pytest.raises(RuntimeError):

        validate_month_result(
            valid_manifest,
            "2024-01",
        )


def test_quarantine_reconciliation_failure(
    valid_manifest,
):

    valid_manifest["quarantine"]["row_count"] = 3

    with pytest.raises(RuntimeError):

        validate_month_result(
            valid_manifest,
            "2024-01",
        )


def test_bronze_reconciliation_failure(
    valid_manifest,
):

    valid_manifest["bronze_rows"] = 101

    with pytest.raises(RuntimeError):

        validate_month_result(
            valid_manifest,
            "2024-01",
        )


@pytest.mark.parametrize(
    "invalid_count",
    [-1, "100", True, None, 100.5],
)
def test_invalid_manifest_row_counts(
    valid_manifest,
    invalid_count,
):

    valid_manifest["bronze_rows"] = invalid_count

    with pytest.raises(RuntimeError):

        validate_month_result(
            valid_manifest,
            "2024-01",
        )


def test_configuration_hash_is_deterministic():

    config = {
        "version": "1.0.0",
        "threshold": 100,
    }

    assert (
        config_fingerprint(config)
        == config_fingerprint(config)
    )


def test_configuration_hash_ignores_key_order():

    first = {
        "version": "1.0.0",
        "threshold": 100,
    }

    second = {
        "threshold": 100,
        "version": "1.0.0",
    }

    assert (
        config_fingerprint(first)
        == config_fingerprint(second)
    )


def test_configuration_change_changes_hash():

    first = {"threshold": 100}

    second = {"threshold": 200}

    assert (
        config_fingerprint(first)
        != config_fingerprint(second)
    )
