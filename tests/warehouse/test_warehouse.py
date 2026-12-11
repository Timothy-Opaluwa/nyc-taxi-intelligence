"""Cloud-independent regression tests for the warehouse."""

import csv

import pytest

from warehouse.schema_mapper import (
    map_spark_schema,
    schema_fingerprint,
)

from warehouse.source_manifest import (
    parse_period,
    manifest_fingerprint,
)

from warehouse.batch_publish import discover_periods

from warehouse.load_reference import (
    read_reference_file,
    validate_records,
    records_match,
    schema_signature,
    SCHEMA,
)

from warehouse.benchmark_queries import (
    build_queries,
    percentage_reduction,
)

from warehouse.benchmark_clustering import (
    build_queries as build_clustering_queries,
    percentage_reduction as clustering_reduction,
)


# =========================================================
# SCHEMA MAPPING TESTS
# =========================================================


def spark_schema(data_type):

    return {
        "type": "struct",
        "fields": [
            {
                "name": "test_column",
                "type": data_type,
                "nullable": True,
                "metadata": {},
            }
        ],
    }


@pytest.mark.parametrize(
    "spark_type,expected_type",
    [
        ("integer", "INTEGER"),
        ("long", "INTEGER"),
        ("double", "FLOAT"),
        ("string", "STRING"),
        ("boolean", "BOOLEAN"),
        ("date", "DATE"),
        ("timestamp", "TIMESTAMP"),
        ("timestamp_ntz", "DATETIME"),
        ("decimal(18,2)", "NUMERIC"),
        ("decimal(38,10)", "BIGNUMERIC"),
        ("binary", "BYTES"),
    ],
)
def test_schema_type_mapping(
    spark_type,
    expected_type,
):

    result = map_spark_schema(
        spark_schema(spark_type)
    )

    assert len(result) == 1

    assert result[0].field_type == expected_type


def test_array_mapping():

    result = map_spark_schema(
        spark_schema({
            "type": "array",
            "elementType": "string",
            "containsNull": True,
        })
    )

    assert result[0].field_type == "STRING"

    assert result[0].mode == "REPEATED"


def test_unsupported_schema_type():

    with pytest.raises(ValueError):

        map_spark_schema(
            spark_schema("unsupported_type")
        )


def test_schema_fingerprint_is_deterministic():

    schema = map_spark_schema(
        spark_schema("string")
    )

    assert schema_fingerprint(schema) == (
        schema_fingerprint(schema)
    )

    assert len(schema_fingerprint(schema)) == 64


def test_schema_fingerprint_detects_changes():

    first = map_spark_schema(
        spark_schema("string")
    )

    second = map_spark_schema(
        spark_schema("integer")
    )

    assert schema_fingerprint(first) != (
        schema_fingerprint(second)
    )


# =========================================================
# SOURCE MANIFEST TESTS
# =========================================================


@pytest.mark.parametrize(
    "period",
    [
        "2024-01",
        "2024-06",
        "2024-12",
        "2025-01",
    ],
)
def test_valid_source_period(period):

    assert parse_period(period) == period


@pytest.mark.parametrize(
    "period",
    [
        "2024-00",
        "2024-13",
        "2024-1",
        "invalid",
        "",
    ],
)
def test_invalid_source_period(period):

    with pytest.raises((ValueError, RuntimeError)):

        parse_period(period)


def test_manifest_fingerprint_order_independent():

    first = {
        "period": "2024-01",
        "rows": 100,
    }

    second = {
        "rows": 100,
        "period": "2024-01",
    }

    assert manifest_fingerprint(first) == (
        manifest_fingerprint(second)
    )


def test_manifest_fingerprint_detects_changes():

    first = {"rows": 100}

    second = {"rows": 101}

    assert manifest_fingerprint(first) != (
        manifest_fingerprint(second)
    )


# =========================================================
# BATCH PERIOD DISCOVERY TESTS
# =========================================================


def test_single_month_batch():

    assert discover_periods(
        "2024-01",
        "2024-01",
    ) == ["2024-01"]


def test_multiple_month_batch():

    assert discover_periods(
        "2024-01",
        "2024-03",
    ) == [
        "2024-01",
        "2024-02",
        "2024-03",
    ]


def test_annual_batch():

    periods = discover_periods(
        "2024-01",
        "2024-12",
    )

    assert len(periods) == 12

    assert periods[0] == "2024-01"

    assert periods[-1] == "2024-12"


def test_batch_crosses_year_boundary():

    assert discover_periods(
        "2024-11",
        "2025-02",
    ) == [
        "2024-11",
        "2024-12",
        "2025-01",
        "2025-02",
    ]


def test_reversed_batch_periods():

    with pytest.raises((ValueError, RuntimeError)):

        discover_periods(
            "2024-12",
            "2024-01",
        )


# =========================================================
# REFERENCE DATA TESTS
# =========================================================


@pytest.fixture
def valid_reference_records():

    return [
        {
            "location_id": location_id,
            "borough": "Test Borough",
            "zone": f"Zone {location_id}",
            "service_zone": "Yellow Zone",
        }
        for location_id in range(1, 266)
    ]


def test_valid_reference_records(
    valid_reference_records,
):

    validate_records(valid_reference_records)


def test_reference_duplicate_ids(
    valid_reference_records,
):

    valid_reference_records[-1]["location_id"] = 1

    with pytest.raises(ValueError):

        validate_records(valid_reference_records)


def test_reference_missing_record(
    valid_reference_records,
):

    valid_reference_records.pop()

    with pytest.raises(ValueError):

        validate_records(valid_reference_records)


def test_reference_invalid_location_id(
    valid_reference_records,
):

    valid_reference_records[-1]["location_id"] = 999

    with pytest.raises(ValueError):

        validate_records(valid_reference_records)


@pytest.mark.parametrize(
    "field",
    ["borough", "zone"],
)
def test_reference_missing_required_value(
    valid_reference_records,
    field,
):

    valid_reference_records[0][field] = ""

    with pytest.raises(ValueError):

        validate_records(valid_reference_records)


def test_reference_records_match(
    valid_reference_records,
):

    assert records_match(
        valid_reference_records,
        list(reversed(valid_reference_records)),
    )


def test_reference_records_detect_changes(
    valid_reference_records,
):

    changed = [
        dict(record)
        for record in valid_reference_records
    ]

    changed[0]["zone"] = "Changed Zone"

    assert not records_match(
        valid_reference_records,
        changed,
    )


def test_reference_records_detect_missing_rows(
    valid_reference_records,
):

    assert not records_match(
        valid_reference_records,
        valid_reference_records[:-1],
    )


def test_reference_schema():

    signature = schema_signature(SCHEMA)

    assert len(signature) == 4

    assert signature[0] == (
        "location_id",
        "INTEGER",
        "REQUIRED",
    )


def test_read_reference_csv(tmp_path):

    path = tmp_path / "taxi_zones.csv"

    with path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as file:

        writer = csv.writer(file)

        writer.writerow([
            "LocationID",
            "Borough",
            "Zone",
            "service_zone",
        ])

        for location_id in range(1, 266):

            writer.writerow([
                location_id,
                "Test Borough",
                f"Zone {location_id}",
                "Yellow Zone",
            ])

    records, fingerprint = read_reference_file(path)

    assert len(records) == 265

    assert len(fingerprint) == 64

    assert records[0]["location_id"] == 1


def test_reference_csv_invalid_header(tmp_path):

    path = tmp_path / "invalid.csv"

    path.write_text(
        "wrong_column\n123\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError):

        read_reference_file(path)


def test_reference_csv_missing_file(tmp_path):

    with pytest.raises(FileNotFoundError):

        read_reference_file(
            tmp_path / "missing.csv"
        )


# =========================================================
# QUERY OPTIMIZATION TESTS
# =========================================================


@pytest.mark.parametrize(
    "baseline,current,expected",
    [
        (100, 100, 0.0),
        (100, 50, 50.0),
        (100, 0, 100.0),
        (1000, 10, 99.0),
        (100, 200, -100.0),
    ],
)
def test_percentage_reduction(
    baseline,
    current,
    expected,
):

    assert percentage_reduction(
        baseline,
        current,
    ) == expected

    assert clustering_reduction(
        baseline,
        current,
    ) == expected


def test_zero_baseline():

    assert percentage_reduction(0, 0) == 0.0

    assert clustering_reduction(0, 0) is None


def test_benchmark_query_count():

    queries = build_queries(
        "test-project.warehouse.trips"
    )

    assert len(queries) == 4


def test_benchmark_partition_filters():

    queries = build_queries(
        "test-project.warehouse.trips"
    )

    for scenario in queries:

        assert "WHERE pickup_date" in scenario["sql"]


def test_benchmark_column_selection():

    queries = build_queries(
        "test-project.warehouse.trips"
    )

    assert "SELECT *" in queries[0]["sql"]

    assert "SELECT *" not in queries[2]["sql"]


def test_benchmark_cluster_filter():

    queries = build_queries(
        "test-project.warehouse.trips"
    )

    assert (
        "pickup_location_id = 132"
        in queries[3]["sql"]
    )


def test_clustering_query_count():

    queries = build_clustering_queries(
        "test-project.warehouse.trips"
    )

    assert len(queries) == 2


def test_clustering_query_filter():

    queries = build_clustering_queries(
        "test-project.warehouse.trips"
    )

    assert (
        "pickup_location_id = 132"
        not in queries[0]["sql"]
    )

    assert (
        "pickup_location_id = 132"
        in queries[1]["sql"]
    )
