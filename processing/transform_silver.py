"""Reusable silver-layer transformations for NYC Taxi Intelligence."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.profile_bronze import FINANCIAL_COLUMNS
from processing.quality_rules import apply_quality_rules


TRANSFORMATION_VERSION = "1.0.0"


COLUMN_MAPPING = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "RatecodeID": "rate_code_id",
    "PULocationID": "pickup_location_id",
    "DOLocationID": "dropoff_location_id",
    "Airport_fee": "airport_fee",
    "trip_distance": "trip_distance_miles",
    "payment_type": "payment_type_id",
}


def add_record_fingerprint(df: DataFrame) -> DataFrame:
    """Generate a deterministic fingerprint of source values."""

    source_columns = sorted(df.columns)

    canonical_record = F.to_json(
        F.struct(
            *[
                F.col(column).alias(column)
                for column in source_columns
            ]
        ),
        options={
            "ignoreNullFields": "false",
            "timestampNTZFormat":
                "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
        },
    )

    return df.withColumn(
        "record_fingerprint",
        F.sha2(canonical_record, 256),
    )


def add_lineage(
    df: DataFrame,
    manifest: dict,
) -> DataFrame:
    """Attach source metadata for traceability."""

    return (
        df
        .withColumn(
            "source_filename",
            F.lit(manifest["filename"]),
        )
        .withColumn(
            "source_object_uri",
            F.lit(manifest["object_uri"]),
        )
        .withColumn(
            "source_generation",
            F.lit(
                str(manifest["generation"])
            ),
        )
        .withColumn(
            "source_sha256",
            F.lit(manifest["sha256"]),
        )
        .withColumn(
            "source_ingestion_run_id",
            F.lit(manifest["run_id"]),
        )
        .withColumn(
            "transformation_version",
            F.lit(TRANSFORMATION_VERSION),
        )
    )


def standardize_columns(
    df: DataFrame,
    config: dict,
) -> DataFrame:
    """Standardize source column names and financial types."""

    result = df

    for original, standardized in COLUMN_MAPPING.items():

        result = result.withColumnRenamed(
            original,
            standardized,
        )

    precision = config[
        "financial_precision"
    ]["precision"]

    scale = config[
        "financial_precision"
    ]["scale"]

    decimal_type = f"decimal({precision},{scale})"

    for original in FINANCIAL_COLUMNS:

        standardized = COLUMN_MAPPING.get(
            original,
            original,
        )

        result = result.withColumn(
            standardized,
            F.col(standardized).cast(decimal_type),
        )

    return result


def add_business_metrics(
    df: DataFrame,
) -> DataFrame:
    """Create reusable analytical fields."""

    pickup = F.col("pickup_datetime")
    dropoff = F.col("dropoff_datetime")

    distance = F.col("trip_distance_miles")
    duration = F.col("wall_clock_duration_seconds")

    fare = F.col("fare_amount")
    tip = F.col("tip_amount")
    total = F.col("total_amount")

    financial_eligible = F.col(
        "is_financial_metric_eligible"
    )

    distance_eligible = F.col(
        "is_distance_metric_eligible"
    )

    duration_eligible = F.col(
        "is_duration_metric_eligible"
    )

    passenger_eligible = F.col(
        "is_passenger_metric_eligible"
    )

    result = (
        df
        .withColumn(
            "pickup_date",
            F.to_date(pickup),
        )
        .withColumn(
            "dropoff_date",
            F.to_date(dropoff),
        )
        .withColumn(
            "pickup_year",
            F.year(pickup),
        )
        .withColumn(
            "pickup_month",
            F.month(pickup),
        )
        .withColumn(
            "pickup_hour",
            F.hour(pickup),
        )
        .withColumn(
            "pickup_day_of_week",
            F.dayofweek(pickup),
        )
        .withColumn(
            "pickup_day_name",
            F.date_format(pickup, "EEEE"),
        )
        .withColumn(
            "is_weekend",
            F.dayofweek(pickup).isin(1, 7),
        )
        .withColumn(
            "trip_duration_seconds",
            F.when(
                duration_eligible,
                duration,
            ),
        )
        .withColumn(
            "trip_duration_minutes",
            F.when(
                duration_eligible,
                F.round(duration / 60.0, 2),
            ),
        )
        .withColumn(
            "average_speed_mph",
            F.when(
                distance_eligible
                & duration_eligible,
                F.round(
                    F.try_divide(
                        distance * 3600.0,
                        duration,
                    ),
                    2,
                ),
            ),
        )
        .withColumn(
            "fare_per_mile",
            F.when(
                financial_eligible
                & distance_eligible
                & (fare > 0),
                F.round(
                    F.try_divide(fare, distance),
                    2,
                ).cast("decimal(18,2)"),
            ),
        )
        .withColumn(
            "tip_percentage",
            F.when(
                financial_eligible
                & (fare > 0)
                & (tip >= 0),
                F.round(
                    F.try_divide(tip * 100, fare),
                    2,
                ).cast("decimal(18,2)"),
            ),
        )
        .withColumn(
            "is_potential_financial_adjustment",
            F.array_contains(
                "quality_warnings",
                "NEGATIVE_FINANCIAL_VALUE",
            ),
        )
        .withColumn(
            "eligible_fare_amount",
            F.when(
                financial_eligible,
                fare,
            ),
        )
        .withColumn(
            "eligible_total_amount",
            F.when(
                financial_eligible,
                total,
            ),
        )
        .withColumn(
            "eligible_trip_distance_miles",
            F.when(
                distance_eligible,
                distance,
            ),
        )
        .withColumn(
            "eligible_passenger_count",
            F.when(
                passenger_eligible,
                F.col("passenger_count"),
            ),
        )
        .withColumn(
            "distance_category",
            F.when(
                ~distance_eligible,
                F.lit("NOT_ELIGIBLE"),
            )
            .when(
                distance < 2,
                F.lit("SHORT"),
            )
            .when(
                distance < 10,
                F.lit("MEDIUM"),
            )
            .when(
                distance < 30,
                F.lit("LONG"),
            )
            .otherwise(
                F.lit("VERY_LONG")
            ),
        )
    )

    return result


def prepare_classified_data(
    raw: DataFrame,
    year: int,
    month: int,
    manifest: dict,
    config: dict,
) -> DataFrame:
    """Apply fingerprints, quality rules and source lineage."""

    fingerprinted = add_record_fingerprint(raw)

    classified = apply_quality_rules(
        fingerprinted,
        year=year,
        month=month,
        config=config,
    )

    return add_lineage(
        classified,
        manifest,
    )


def build_silver_dataframe(
    classified: DataFrame,
    config: dict,
) -> DataFrame:
    """Transform accepted and flagged records."""

    retained = classified.filter(
        F.col("quality_status").isin(
            "ACCEPTED",
            "FLAGGED",
        )
    )

    standardized = standardize_columns(
        retained,
        config,
    )

    return add_business_metrics(
        standardized
    )


def build_quarantine_dataframe(
    classified: DataFrame,
) -> DataFrame:
    """Preserve rejected source records and their reasons."""

    return classified.filter(
        F.col("quality_status") == "REJECTED"
    )
