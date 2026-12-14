-- NYC Taxi Intelligence
-- Calendar date dimension
-- Grain: one row per calendar date

with calendar as (

    select date_day

    from unnest(
        generate_date_array(
            date '2000-01-01',
            date '2030-12-31',
            interval 1 day
        )
    ) as date_day

)

select

    date_day,

    cast(
        format_date('%Y%m%d', date_day)
        as int64
    ) as date_key,

    extract(year from date_day) as year,

    extract(quarter from date_day) as quarter,

    extract(month from date_day) as month_number,

    format_date('%B', date_day) as month_name,

    format_date('%Y-%m', date_day) as year_month,

    extract(isoyear from date_day) as iso_year,

    extract(isoweek from date_day) as iso_week,

    extract(day from date_day) as day_of_month,

    extract(dayofweek from date_day) as day_of_week,

    format_date('%A', date_day) as day_name,

    extract(dayofweek from date_day) in (1, 7)
        as is_weekend,

    date_trunc(date_day, month) as month_start_date,

    date_trunc(date_day, quarter) as quarter_start_date,

    date_trunc(date_day, week(monday)) as week_start_date,

    extract(year from date_day) = 2024
        as is_reporting_year_2024

from calendar
