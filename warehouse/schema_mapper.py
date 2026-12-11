"""Convert Spark schema definitions into BigQuery schemas."""

import hashlib
import json
import re

from google.cloud import bigquery


class SchemaMappingError(ValueError):
    """Raised when a source schema cannot be mapped."""


SIMPLE_TYPE_MAPPING = {
    "byte": "INTEGER",
    "short": "INTEGER",
    "integer": "INTEGER",
    "long": "INTEGER",
    "float": "FLOAT",
    "double": "FLOAT",
    "string": "STRING",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "timestamp_ntz": "DATETIME",
    "binary": "BYTES",
}


DECIMAL_PATTERN = re.compile(
    r"decimal\((\d+),\s*(\d+)\)"
)


COLUMN_NAME_PATTERN = re.compile(
    r"[A-Za-z_][A-Za-z0-9_]{0,299}"
)


def map_scalar_type(spark_type):

    if not isinstance(spark_type, str):

        raise SchemaMappingError(
            f"Expected scalar type: {spark_type}"
        )

    spark_type = spark_type.strip().lower()

    if spark_type in SIMPLE_TYPE_MAPPING:

        return SIMPLE_TYPE_MAPPING[spark_type]

    decimal_match = DECIMAL_PATTERN.fullmatch(
        spark_type
    )

    if decimal_match:

        precision = int(decimal_match.group(1))
        scale = int(decimal_match.group(2))

        if (
            precision < 1
            or scale < 0
            or scale > precision
        ):

            raise SchemaMappingError(
                f"Invalid decimal type: {spark_type}"
            )

        integer_digits = precision - scale

        if scale <= 9 and integer_digits <= 29:

            return "NUMERIC"

        if scale <= 38 and integer_digits <= 38:

            return "BIGNUMERIC"

        raise SchemaMappingError(
            f"Unsupported decimal precision: "
            f"{spark_type}"
        )

    raise SchemaMappingError(
        f"Unsupported Spark data type: {spark_type}"
    )


def map_field(field):

    name = field["name"]

    spark_type = field["type"]

    if not isinstance(name, str):

        raise SchemaMappingError(
            "Column name must be a string"
        )

    if not COLUMN_NAME_PATTERN.fullmatch(name):

        raise SchemaMappingError(
            f"Invalid column name: {name}"
        )

    if isinstance(spark_type, str):

        return bigquery.SchemaField(
            name=name,
            field_type=map_scalar_type(
                spark_type
            ),
            mode="NULLABLE",
        )

    if not isinstance(spark_type, dict):

        raise SchemaMappingError(
            f"Invalid data type for {name}"
        )

    complex_type = spark_type.get("type")

    if complex_type == "array":

        element_type = spark_type.get(
            "elementType"
        )

        if not isinstance(element_type, str):

            raise SchemaMappingError(
                f"Unsupported array element "
                f"type for {name}: {element_type}"
            )

        return bigquery.SchemaField(
            name=name,
            field_type=map_scalar_type(
                element_type
            ),
            mode="REPEATED",
        )

    raise SchemaMappingError(
        f"Unsupported complex type for "
        f"{name}: {spark_type}"
    )


def map_spark_schema(spark_schema):

    if not isinstance(spark_schema, dict):

        raise SchemaMappingError(
            "Spark schema must be a dictionary"
        )

    if spark_schema.get("type") != "struct":

        raise SchemaMappingError(
            "Expected a Spark struct schema"
        )

    fields = spark_schema.get("fields")

    if not isinstance(fields, list) or not fields:

        raise SchemaMappingError(
            "Spark schema contains no fields"
        )

    bigquery_schema = []

    seen_names = set()

    for field in fields:

        mapped_field = map_field(field)

        normalized_name = (
            mapped_field.name.lower()
        )

        if normalized_name in seen_names:

            raise SchemaMappingError(
                f"Duplicate column name: "
                f"{mapped_field.name}"
            )

        seen_names.add(normalized_name)

        bigquery_schema.append(
            mapped_field
        )

    return bigquery_schema


def schema_to_dict(schema):

    return [
        field.to_api_repr()
        for field in schema
    ]


def schema_fingerprint(schema):

    canonical_schema = json.dumps(
        schema_to_dict(schema),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )

    return hashlib.sha256(
        canonical_schema.encode("utf-8")
    ).hexdigest()


def validate_required_fields(schema):

    required_fields = {
        "pickup_date": ("DATE", "NULLABLE"),
        "pickup_datetime": (
            "DATETIME", "NULLABLE"
        ),
        "dropoff_datetime": (
            "DATETIME", "NULLABLE"
        ),
        "source_period": (
            "STRING", "NULLABLE"
        ),
        "record_fingerprint": (
            "STRING", "NULLABLE"
        ),
        "quality_status": (
            "STRING", "NULLABLE"
        ),
        "fare_amount": (
            "NUMERIC", "NULLABLE"
        ),
        "total_amount": (
            "NUMERIC", "NULLABLE"
        ),
        "quality_warnings": (
            "STRING", "REPEATED"
        ),
        "rejection_reasons": (
            "STRING", "REPEATED"
        ),
        "pickup_location_id": (
            "INTEGER", "NULLABLE"
        ),
        "dropoff_location_id": (
            "INTEGER", "NULLABLE"
        ),
        "vendor_id": (
            "INTEGER", "NULLABLE"
        ),
        "payment_type_id": (
            "INTEGER", "NULLABLE"
        ),
    }

    schema_lookup = {
        field.name: (
            field.field_type.upper(),
            field.mode.upper(),
        )
        for field in schema
    }

    for name, expected in required_fields.items():

        actual = schema_lookup.get(name)

        if actual != expected:

            raise SchemaMappingError(
                f"Invalid warehouse field {name}: "
                f"expected {expected}, "
                f"received {actual}"
            )

    return True
