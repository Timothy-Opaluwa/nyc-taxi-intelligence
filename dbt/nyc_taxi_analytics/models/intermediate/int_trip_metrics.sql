-- NYC Taxi Intelligence
-- Intermediate model for reusable trip-level business metrics
-- Grain: one record per published silver trip record

with trips as (

    select *
    from {{ ref('stg_yellow_trips') }}

),

trip_metrics as (

    select

        trips.*,

        -- Additive record counts
        1 as trip_record_count,

        case
            when quality_status = 'ACCEPTED' then 1
            else 0
        end as accepted_record_count,

        case
            when quality_status = 'FLAGGED' then 1
            else 0
        end as flagged_record_count,

        -- Metric eligibility counts
        case
            when is_financial_metric_eligible then 1
            else 0
        end as financial_eligible_count,

        case
            when is_distance_metric_eligible then 1
            else 0
        end as distance_eligible_count,

        case
            when is_duration_metric_eligible then 1
            else 0
        end as duration_eligible_count,

        case
            when is_passenger_metric_eligible then 1
            else 0
        end as passenger_eligible_count,

        -- Eligible analytical measurements
        case
            when is_financial_metric_eligible
            then tip_amount
        end as eligible_tip_amount,

        case
            when is_duration_metric_eligible
            then trip_duration_minutes
        end as eligible_duration_minutes,

        -- Pickup time classification
        case
            when pickup_hour between 0 and 5
                then 'Overnight'
            when pickup_hour between 6 and 9
                then 'Morning Rush'
            when pickup_hour between 10 and 15
                then 'Midday'
            when pickup_hour between 16 and 19
                then 'Evening Rush'
            when pickup_hour between 20 and 23
                then 'Late Evening'
            else 'Unknown'
        end as pickup_time_band,

        -- Weekday and weekend classification
        case
            when is_weekend = true then 'Weekend'
            when is_weekend = false then 'Weekday'
            else 'Unknown'
        end as day_type,

        -- Business reporting scope
        case
            when pickup_date >= date '2024-01-01'
             and pickup_date < date '2025-01-01'
                then true
            else false
        end as is_reporting_year_2024

    from trips

)

select *
from trip_metrics
