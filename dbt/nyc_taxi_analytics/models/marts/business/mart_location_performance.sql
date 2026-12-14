-- NYC Taxi Intelligence
-- Location performance mart
-- Grain: one row per pickup date per pickup location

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
        cluster_by=['pickup_location_id'],
        full_refresh=false
    )
}}

with location_metrics as (

    select

        pickup_date,

        pickup_location_id,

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

        sum(eligible_fare_amount)
            as total_fare_amount,

        sum(eligible_total_amount)
            as total_trip_charge_amount,

        sum(eligible_tip_amount)
            as total_recorded_tip_amount,

        sum(eligible_trip_distance_miles)
            as total_trip_distance_miles,

        sum(eligible_duration_minutes)
            as total_trip_duration_minutes

    from {{ ref('fct_taxi_trips') }}

    where pickup_date >= date '{{ start_date }}'
      and pickup_date < date '{{ end_date }}'
      and is_reporting_year_2024 = true

    group by
        pickup_date,
        pickup_location_id

),

locations as (

    select
        location_id,
        borough,
        zone,
        service_zone,
        location_name

    from {{ ref('dim_locations') }}

)

select

    metrics.*,

    coalesce(locations.borough, 'Unmapped')
        as borough,

    coalesce(locations.zone, 'Unmapped')
        as zone,

    locations.service_zone,

    coalesce(locations.location_name, 'Unmapped')
        as location_name,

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

    round(
        100 * safe_divide(
            flagged_records,
            total_trip_records
        ),
        2
    ) as flagged_record_percentage

from location_metrics as metrics

left join locations
    on metrics.pickup_location_id = locations.location_id
