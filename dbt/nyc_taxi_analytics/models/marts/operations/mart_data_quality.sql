-- NYC Taxi Intelligence
-- Monthly data quality monitoring mart

with monthly_quality as (

    select

        date_trunc(pickup_date, month)
            as month_start_date,

        count(*) as reporting_days,

        sum(total_trip_records)
            as total_trip_records,

        sum(accepted_records)
            as accepted_records,

        sum(flagged_records)
            as flagged_records,

        sum(financial_eligible_records)
            as financial_eligible_records,

        sum(recorded_eligible_distances)
            as recorded_eligible_distances,

        sum(recorded_eligible_durations)
            as recorded_eligible_durations,

        sum(recorded_eligible_passenger_counts)
            as recorded_eligible_passenger_counts

    from {{ ref('mart_daily_revenue') }}

    group by month_start_date

),

publication_quality as (

    select

        parse_date('%Y-%m', source_period)
            as month_start_date,

        sum(expected_rows)
            as source_expected_records,

        sum(inserted_rows)
            as source_published_records,

        sum(accepted_rows)
            as source_accepted_records,

        sum(flagged_rows)
            as source_flagged_records,

        sum(outside_source_month_rows)
            as source_month_mismatch_records

    from {{ ref('stg_publication_audit') }}

    where status = 'SUCCESS'
      and source_period between '2024-01' and '2024-12'

    group by month_start_date

)

select

    quality.*,

    round(
        100 * safe_divide(
            accepted_records,
            total_trip_records
        ),
        2
    ) as acceptance_percentage,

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
    ) as financial_eligibility_percentage,

    round(
        100 * safe_divide(
            recorded_eligible_distances,
            total_trip_records
        ),
        2
    ) as eligible_distance_coverage_percentage,

    round(
        100 * safe_divide(
            recorded_eligible_durations,
            total_trip_records
        ),
        2
    ) as eligible_duration_coverage_percentage,

    round(
        100 * safe_divide(
            recorded_eligible_passenger_counts,
            total_trip_records
        ),
        2
    ) as eligible_passenger_coverage_percentage,

    publication.source_expected_records,
    publication.source_published_records,
    publication.source_accepted_records,
    publication.source_flagged_records,
    publication.source_month_mismatch_records,

    round(
        100 * safe_divide(
            publication.source_month_mismatch_records,
            publication.source_published_records
        ),
        4
    ) as source_month_mismatch_percentage

from monthly_quality as quality

left join publication_quality as publication
    on quality.month_start_date = publication.month_start_date
