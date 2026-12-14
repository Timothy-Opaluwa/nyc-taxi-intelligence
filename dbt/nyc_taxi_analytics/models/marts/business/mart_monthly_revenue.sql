-- NYC Taxi Intelligence
-- Monthly revenue and trip performance mart
-- Grain: one row per calendar month

with monthly_metrics as (

    select

        date_trunc(pickup_date, month) as month_start_date,

        count(*) as reporting_days,

        sum(total_trip_records) as total_trip_records,

        sum(accepted_records) as accepted_records,

        sum(flagged_records) as flagged_records,

        sum(financial_eligible_records)
            as financial_eligible_records,

        sum(recorded_eligible_fares)
            as recorded_eligible_fares,

        sum(recorded_eligible_trip_charges)
            as recorded_eligible_trip_charges,

        sum(recorded_eligible_tips)
            as recorded_eligible_tips,

        sum(recorded_eligible_distances)
            as recorded_eligible_distances,

        sum(recorded_eligible_durations)
            as recorded_eligible_durations,

        sum(recorded_eligible_passenger_counts)
            as recorded_eligible_passenger_counts,

        sum(total_fare_amount)
            as total_fare_amount,

        sum(total_trip_charge_amount)
            as total_trip_charge_amount,

        sum(total_recorded_tip_amount)
            as total_recorded_tip_amount,

        sum(total_trip_distance_miles)
            as total_trip_distance_miles,

        sum(total_trip_duration_minutes)
            as total_trip_duration_minutes,

        sum(total_recorded_passengers)
            as total_recorded_passengers

    from {{ ref('mart_daily_revenue') }}

    group by month_start_date

),

monthly_kpis as (

    select

        *,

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

        safe_divide(
            total_trip_records,
            reporting_days
        ) as average_daily_trip_records,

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

    from monthly_metrics

),

monthly_trends as (

    select

        *,

        lag(total_trip_records) over (
            order by month_start_date
        ) as previous_month_trip_records,

        lag(total_trip_charge_amount) over (
            order by month_start_date
        ) as previous_month_trip_charges

    from monthly_kpis

)

select

    *,

    extract(year from month_start_date)
        as reporting_year,

    extract(month from month_start_date)
        as month_number,

    format_date('%B', month_start_date)
        as month_name,

    round(
        100 * safe_divide(
            total_trip_records - previous_month_trip_records,
            previous_month_trip_records
        ),
        2
    ) as trip_volume_mom_growth_percentage,

    round(
        100 * safe_divide(
            total_trip_charge_amount - previous_month_trip_charges,
            previous_month_trip_charges
        ),
        2
    ) as trip_charges_mom_growth_percentage

from monthly_trends
