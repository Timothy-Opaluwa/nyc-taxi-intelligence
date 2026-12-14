-- NYC Taxi Intelligence
-- Daily revenue and trip performance mart
-- Grain: one row per pickup date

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
        full_refresh=false
    )
}}

with daily_metrics as (

    select

        pickup_date,

        sum(trip_record_count) as total_trip_records,

        sum(accepted_record_count) as accepted_records,

        sum(flagged_record_count) as flagged_records,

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

        sum(eligible_trip_distance_miles)
            as total_trip_distance_miles,

        sum(eligible_duration_minutes)
            as total_trip_duration_minutes,

        sum(eligible_passenger_count)
            as total_recorded_passengers,

        sum(eligible_fare_amount)
            as total_fare_amount,

        sum(eligible_total_amount)
            as total_trip_charge_amount,

        sum(eligible_tip_amount)
            as total_recorded_tip_amount,

        avg(eligible_fare_amount)
            as average_fare_amount,

        avg(eligible_total_amount)
            as average_trip_charge_amount,

        avg(eligible_tip_amount)
            as average_recorded_tip_amount,

        avg(eligible_trip_distance_miles)
            as average_trip_distance_miles,

        avg(eligible_duration_minutes)
            as average_trip_duration_minutes,

        avg(eligible_passenger_count)
            as average_passenger_count

    from {{ ref('fct_taxi_trips') }}

    where pickup_date >= date '{{ start_date }}'
      and pickup_date < date '{{ end_date }}'
      and is_reporting_year_2024 = true

    group by pickup_date

)

select

    *,

    round(
        100 * safe_divide(
            flagged_records,
            total_trip_records
        ),
        2
    ) as flagged_record_percentage,

    round(
        100 * safe_divide(
            financial_eligible_records,
            total_trip_records
        ),
        2
    ) as financial_eligibility_percentage

from daily_metrics
