-- NYC Taxi Intelligence
-- Central analytical trip fact table
-- Grain: one row per published silver trip record

{% set start_date = var('fact_start_date') %}
{% set end_date = var('fact_end_date') %}

{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'pickup_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        cluster_by=[
            'pickup_location_id',
            'dropoff_location_id',
            'payment_type_id'
        ],
        require_partition_filter=true,
        full_refresh=false,
        on_schema_change='fail'
    )
}}

with trips as (

    select *

    from {{ ref('int_trip_metrics') }}

    where pickup_date >= date '{{ start_date }}'
      and pickup_date < date '{{ end_date }}'

)

select

    -- Record identity and source period
    record_fingerprint,
    source_period,
    vendor_id,
    rate_code_id,

    -- Date and time
    pickup_date,
    dropoff_date,
    pickup_datetime,
    dropoff_datetime,
    pickup_hour,
    pickup_time_band,
    day_type,
    is_reporting_year_2024,

    -- Geographical identifiers
    pickup_location_id,
    dropoff_location_id,

    -- Payment identifiers
    payment_type_id as source_payment_type_id,

    case
        when payment_type_id between 0 and 6
            then payment_type_id
        else -1
    end as payment_type_id,

    -- Original trip measurements
    passenger_count,
    trip_distance_miles,
    trip_duration_minutes,
    average_speed_mph,
    distance_category,

    -- Original financial measurements
    fare_amount,
    tip_amount,
    tolls_amount,
    total_amount,

    -- Eligible analytical measurements
    eligible_fare_amount,
    eligible_total_amount,
    eligible_tip_amount,
    eligible_trip_distance_miles,
    eligible_duration_minutes,
    eligible_passenger_count,

    -- Data quality indicators
    quality_status,
    is_financial_metric_eligible,
    is_distance_metric_eligible,
    is_duration_metric_eligible,
    is_passenger_metric_eligible,
    is_source_month_aligned,
    is_potential_financial_adjustment,
    dst_ambiguous,

    -- Additive business metrics
    trip_record_count,
    accepted_record_count,
    flagged_record_count,
    financial_eligible_count,
    distance_eligible_count,
    duration_eligible_count,
    passenger_eligible_count

from trips
