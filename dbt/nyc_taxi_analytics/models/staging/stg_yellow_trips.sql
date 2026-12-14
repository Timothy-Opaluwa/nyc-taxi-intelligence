
-- NYC Taxi Intelligence
-- Staging model for published yellow taxi trip records
-- Grain: one record per published silver trip record
-- Intentional duplicates and quality exceptions are preserved

with source_data as (

    select

        -- Trip identifiers and attributes
        vendor_id,
        pickup_datetime,
        dropoff_datetime,
        passenger_count,
        trip_distance_miles,
        rate_code_id,
        store_and_fwd_flag,
        pickup_location_id,
        dropoff_location_id,
        payment_type_id,

        -- Financial attributes
        fare_amount,
        extra,
        mta_tax,
        tip_amount,
        tolls_amount,
        improvement_surcharge,
        total_amount,
        congestion_surcharge,
        airport_fee,

        -- Data quality attributes
        record_fingerprint,
        rejection_reasons,
        quality_warnings,
        quality_status,
        wall_clock_duration_seconds,
        dst_ambiguous,

        -- Source reporting period
        source_year,
        source_month,
        source_period,
        quality_policy_version,

        -- Metric eligibility indicators
        is_financial_metric_eligible,
        is_distance_metric_eligible,
        is_duration_metric_eligible,
        is_passenger_metric_eligible,
        is_source_month_aligned,

        -- Source lineage
        source_filename,
        source_object_uri,
        source_generation,
        source_sha256,
        source_ingestion_run_id,
        transformation_version,

        -- Date and time attributes
        pickup_date,
        dropoff_date,
        pickup_year,
        pickup_month,
        pickup_hour,
        pickup_day_of_week,
        pickup_day_name,
        is_weekend,

        -- Derived trip metrics
        trip_duration_seconds,
        trip_duration_minutes,
        average_speed_mph,
        fare_per_mile,
        tip_percentage,

        -- Financial adjustments
        is_potential_financial_adjustment,

        -- Eligible analytical metrics
        eligible_fare_amount,
        eligible_total_amount,
        eligible_trip_distance_miles,
        eligible_passenger_count,

        -- Trip classification
        distance_category

    from {{ source(
        'nyc_taxi_warehouse',
        'silver_yellow_trips'
    ) }}

    where (
        pickup_date between
            date '0001-01-01'
            and date '9999-12-31'
        or pickup_date is null
    )

)

select *
from source_data
