-- NYC Taxi Intelligence
-- Trip performance mart

{% set start_date = var('mart_start_date', '2024-01-01') %}
{% set end_date = var('mart_end_date', '2024-01-08') %}

{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'pickup_date',
            'data_type': 'date',
            'granularity': 'day'
        },
        cluster_by=['pickup_hour', 'payment_type_id'],
        full_refresh=false
    )
}}

with trip_metrics as (

    select

        pickup_date,
        pickup_hour,
        pickup_time_band,
        day_type,
        payment_type_id,
        distance_category,

        sum(trip_record_count)
            as total_trip_records,

        sum(accepted_record_count)
            as accepted_records,

        sum(flagged_record_count)
            as flagged_records,

        sum(financial_eligible_count)
            as financial_eligible_records,

        count(eligible_fare_amount)
            as recorded_eligible_fares,

        count(eligible_total_amount)
            as recorded_eligible_trip_charges,

        count(eligible_tip_amount)
            as recorded_eligible_tips,

        count(eligible_trip_distance_miles)
            as recorded_eligible_distances,

        count(eligible_duration_minutes)
            as recorded_eligible_durations,

        count(eligible_passenger_count)
            as recorded_eligible_passenger_counts,

        sum(eligible_fare_amount)
            as total_fare_amount,

        sum(eligible_total_amount)
            as total_trip_charge_amount,

        sum(eligible_tip_amount)
            as total_recorded_tip_amount,

        sum(eligible_trip_distance_miles)
            as total_trip_distance_miles,

        sum(eligible_duration_minutes)
            as total_trip_duration_minutes,

        sum(eligible_passenger_count)
            as total_recorded_passengers

    from {{ ref('fct_taxi_trips') }}

    where pickup_date >= date '{{ start_date }}'
      and pickup_date < date '{{ end_date }}'
      and is_reporting_year_2024 = true

    group by
        pickup_date,
        pickup_hour,
        pickup_time_band,
        day_type,
        payment_type_id,
        distance_category

),

payments as (

    select
        payment_type_id,
        payment_method

    from {{ ref('dim_payment') }}

)

select

    metrics.*,

    coalesce(payments.payment_method, 'Unmapped')
        as payment_method,

    safe_divide(
        total_fare_amount,
        recorded_eligible_fares
    ) as average_fare_amount,

    safe_divide(
        total_trip_charge_amount,
        recorded_eligible_trip_charges
    ) as average_trip_charge_amount,

    safe_divide(
        total_recorded_tip_amount,
        recorded_eligible_tips
    ) as average_recorded_tip_amount,

    safe_divide(
        total_trip_distance_miles,
        recorded_eligible_distances
    ) as average_trip_distance_miles,

    safe_divide(
        total_trip_duration_minutes,
        recorded_eligible_durations
    ) as average_trip_duration_minutes,

    safe_divide(
        total_recorded_passengers,
        recorded_eligible_passenger_counts
    ) as average_passenger_count,

    round(
        100 * safe_divide(
            flagged_records,
            total_trip_records
        ),
        2
    ) as flagged_record_percentage

from trip_metrics as metrics

left join payments
    on metrics.payment_type_id = payments.payment_type_id
