"""Reusable Spark data quality engine for NYC Taxi Intelligence."""

import json

from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, FloatType

from processing.profile_bronze import FINANCIAL_COLUMNS


PROJECT_ROOT = Path(__file__).resolve().parents[1]

QUALITY_CONFIG_PATH = (
    PROJECT_ROOT
    / "config"
    / "quality_rules.json"
)


def load_quality_config():
    """Load the versioned data quality policy."""

    with QUALITY_CONFIG_PATH.open(
        "r",
        encoding="utf-8-sig",
    ) as file:

        return json.load(file)


def any_condition(conditions):
    """Combine boolean expressions with null-safe OR."""

    return reduce(
        lambda left, right: left | right,
        [
            F.coalesce(condition, F.lit(False))
            for condition in conditions
        ],
        F.lit(False),
    )


def all_condition(conditions):
    """Combine boolean expressions with null-safe AND."""

    return reduce(
        lambda left, right: left & right,
        [
            F.coalesce(condition, F.lit(False))
            for condition in conditions
        ],
        F.lit(True),
    )


def build_reason_array(rules):
    """Build an array containing triggered quality reasons."""

    expressions = [
        F.when(
            F.coalesce(condition, F.lit(False)),
            F.lit(reason),
        )
        for reason, condition in rules.items()
    ]

    return F.filter(
        F.array(*expressions),
        lambda value: value.isNotNull(),
    )


def apply_quality_rules(
    df: DataFrame,
    year: int,
    month: int,
    config: dict,
) -> DataFrame:
    """Classify source records without deleting any rows."""

    thresholds = config["thresholds"]

    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")

    distance = F.col("trip_distance")
    passenger = F.col("passenger_count")

    fare = F.col("fare_amount")
    total = F.col("total_amount")

    pickup_location = F.col("PULocationID")
    dropoff_location = F.col("DOLocationID")

    wall_clock_duration = F.timestamp_diff(
        "SECOND",
        pickup,
        dropoff,
    )

    # Identify timestamps within the ambiguous fallback hour.
    pickup_dst_ambiguous = (
        F.to_date(pickup).cast("string").isin(
            *config["dst_fallback_dates"]
        )
        & (F.hour(pickup) == 1)
    )

    dropoff_dst_ambiguous = (
        F.to_date(dropoff).cast("string").isin(
            *config["dst_fallback_dates"]
        )
        & (F.hour(dropoff) == 1)
    )

    dst_ambiguous = any_condition([
        pickup_dst_ambiguous,
        dropoff_dst_ambiguous,
    ])

    possible_dst_reversal = all_condition([
        dropoff < pickup,
        pickup_dst_ambiguous,
        dropoff_dst_ambiguous,
        F.to_date(pickup) == F.to_date(dropoff),
    ])

    # Flag trips crossing the fallback or spring-forward
    # transition dates. These are conservative date-based
    # checks, not reconstructed UTC durations.
    transition_dates = [
        "2024-03-10",
        *config["dst_fallback_dates"],
    ]

    transition_day = any_condition([
        F.to_date(pickup).cast("string").isin(
            *transition_dates
        ),
        F.to_date(dropoff).cast("string").isin(
            *transition_dates
        ),
    ])

    # Identify non-finite floating-point values.
    nonfinite_conditions = []

    for field in df.schema.fields:

        if isinstance(
            field.dataType,
            (DoubleType, FloatType),
        ):

            column = F.col(field.name)

            nonfinite_conditions.append(
                F.isnan(column)
                | (
                    F.abs(column)
                    == F.lit(float("inf"))
                )
            )

    nonfinite_numeric = any_condition(
        nonfinite_conditions
    )

    missing_optional = any_condition([
        F.col(column).isNull()
        for column in config["optional_columns"]
    ])

    negative_financial = any_condition([
        F.col(column) < 0
        for column in FINANCIAL_COLUMNS
    ])

    minimum_location = thresholds[
        "minimum_location_id"
    ]

    maximum_location = thresholds[
        "maximum_location_id"
    ]

    invalid_location = any_condition([
        ~pickup_location.between(
            minimum_location,
            maximum_location,
        ),
        ~dropoff_location.between(
            minimum_location,
            maximum_location,
        ),
    ])

    # Verify that financial values can be represented
    # using the configured decimal type.
    precision = config["financial_precision"]["precision"]
    scale = config["financial_precision"]["scale"]

    decimal_type = f"decimal({precision},{scale})"

    financial_cast_failure = any_condition([
        F.col(column).isNotNull()
        & F.col(column).try_cast(decimal_type).isNull()
        for column in FINANCIAL_COLUMNS
    ])

    # Critical quality rules.
    rejection_rules = {

        "MISSING_TIMESTAMP": any_condition([
            pickup.isNull(),
            dropoff.isNull(),
        ]),

        "MISSING_LOCATION": any_condition([
            pickup_location.isNull(),
            dropoff_location.isNull(),
        ]),

        "INVALID_LOCATION": invalid_location,

        "MISSING_DISTANCE": distance.isNull(),

        "NEGATIVE_DISTANCE": distance < 0,

        "NONFINITE_NUMERIC": nonfinite_numeric,

        "MISSING_ESSENTIAL_FINANCIAL_VALUE":
            any_condition([
                fare.isNull(),
                total.isNull(),
            ]),

        "FINANCIAL_DECIMAL_OVERFLOW":
            financial_cast_failure,

        "DROPOFF_BEFORE_PICKUP":
            (dropoff < pickup)
            & ~possible_dst_reversal,
    }

    # Noncritical quality rules.
    warning_rules = {

        "MISSING_OPTIONAL_FIELDS": missing_optional,

        "NEGATIVE_FINANCIAL_VALUE":
            negative_financial,

        "ZERO_DISTANCE": distance == 0,

        "ZERO_DURATION": dropoff == pickup,

        "PASSENGER_COUNT_OUTSIDE_RANGE":
            ~passenger.between(
                thresholds["minimum_passenger_count"],
                thresholds["maximum_passenger_count"],
            ),

        "DISTANCE_OUTLIER":
            distance
            > thresholds["maximum_trip_distance_miles"],

        "DURATION_OUTLIER":
            wall_clock_duration
            > thresholds["maximum_trip_duration_seconds"],

        "FARE_OUTLIER":
            F.abs(fare)
            > thresholds["maximum_absolute_fare_amount"],

        "TOTAL_AMOUNT_OUTLIER":
            F.abs(total)
            > thresholds["maximum_absolute_total_amount"],

        "POSSIBLE_DST_REVERSAL":
            possible_dst_reversal,

        "DST_AMBIGUOUS_TIMESTAMP":
            dst_ambiguous,

        "DST_TRANSITION_DAY":
            transition_day,

        "PICKUP_OUTSIDE_SOURCE_MONTH":
            (F.year(pickup) != year)
            | (F.month(pickup) != month),
    }

    result = (
        df
        .withColumn(
            "rejection_reasons",
            build_reason_array(rejection_rules),
        )
        .withColumn(
            "quality_warnings",
            build_reason_array(warning_rules),
        )
        .withColumn(
            "quality_status",
            F.when(
                F.size("rejection_reasons") > 0,
                F.lit("REJECTED"),
            )
            .when(
                F.size("quality_warnings") > 0,
                F.lit("FLAGGED"),
            )
            .otherwise(F.lit("ACCEPTED")),
        )
        .withColumn(
            "wall_clock_duration_seconds",
            wall_clock_duration,
        )
        .withColumn(
            "dst_ambiguous",
            dst_ambiguous,
        )
        .withColumn(
            "source_year",
            F.lit(year),
        )
        .withColumn(
            "source_month",
            F.lit(month),
        )
        .withColumn(
            "source_period",
            F.lit(f"{year}-{month:02d}"),
        )
        .withColumn(
            "quality_policy_version",
            F.lit(config["policy_version"]),
        )
    )

    # Eligibility for downstream business metrics.
    # A flagged record may still be useful for some metrics.
    not_rejected = (
        F.col("quality_status") != "REJECTED"
    )

    result = (
        result
        .withColumn(
            "is_financial_metric_eligible",
            all_condition([
                not_rejected,
                F.abs(fare)
                <= thresholds[
                    "maximum_absolute_fare_amount"
                ],
                F.abs(total)
                <= thresholds[
                    "maximum_absolute_total_amount"
                ],
            ]),
        )
        .withColumn(
            "is_distance_metric_eligible",
            all_condition([
                not_rejected,
                distance > 0,
                distance
                <= thresholds[
                    "maximum_trip_distance_miles"
                ],
            ]),
        )
        .withColumn(
            "is_duration_metric_eligible",
            all_condition([
                not_rejected,
                ~transition_day,
                ~dst_ambiguous,
                wall_clock_duration > 0,
                wall_clock_duration
                <= thresholds[
                    "maximum_trip_duration_seconds"
                ],
            ]),
        )
        .withColumn(
            "is_passenger_metric_eligible",
            all_condition([
                not_rejected,
                passenger.between(
                    thresholds[
                        "minimum_passenger_count"
                    ],
                    thresholds[
                        "maximum_passenger_count"
                    ],
                ),
            ]),
        )
        .withColumn(
            "is_source_month_aligned",
            all_condition([
                F.year(pickup) == year,
                F.month(pickup) == month,
            ]),
        )
    )

    return result
