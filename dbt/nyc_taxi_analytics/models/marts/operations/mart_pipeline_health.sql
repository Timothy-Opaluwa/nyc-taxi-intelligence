-- NYC Taxi Intelligence
-- Monthly pipeline publication health

with expected_months as (

    select

        month_start_date,

        format_date('%Y-%m', month_start_date)
            as source_period

    from unnest(
        generate_date_array(
            date '2024-01-01',
            date '2024-12-01',
            interval 1 month
        )
    ) as month_start_date

),

publication_metrics as (

    select

        source_period,

        count(*) as publication_records,

        countif(status = 'SUCCESS')
            as successful_publications,

        countif(status is null or status != 'SUCCESS')
            as unsuccessful_publications,

        sum(
            case when status = 'SUCCESS'
                then expected_rows
            end
        ) as expected_records,

        sum(
            case when status = 'SUCCESS'
                then inserted_rows
            end
        ) as published_records,

        sum(
            case when status = 'SUCCESS'
                then deleted_rows
            end
        ) as deleted_records,

        max(
            case when status = 'SUCCESS'
                then published_at
            end
        ) as latest_successful_publication_at

    from {{ ref('stg_publication_audit') }}

    where source_period between '2024-01' and '2024-12'

    group by source_period

)

select

    months.month_start_date,
    months.source_period,

    coalesce(publications.publication_records, 0)
        as publication_records,

    coalesce(publications.successful_publications, 0)
        as successful_publications,

    coalesce(publications.unsuccessful_publications, 0)
        as unsuccessful_publications,

    publications.expected_records,
    publications.published_records,
    publications.deleted_records,

    publications.expected_records
        - publications.published_records
        as record_count_difference,

    round(
        100 * safe_divide(
            publications.published_records,
            publications.expected_records
        ),
        2
    ) as publication_completeness_percentage,

    publications.latest_successful_publication_at,

    case

        when publications.publication_records is null
            then 'MISSING'

        when publications.successful_publications = 0
            then 'NO_SUCCESSFUL_PUBLICATION'

        when publications.successful_publications > 1
            then 'REVIEW_MULTIPLE_PUBLICATIONS'

        when publications.expected_records is null
          or publications.published_records is null
            then 'REVIEW_MISSING_COUNTS'

        when publications.expected_records
            != publications.published_records
            then 'COUNT_MISMATCH'

        when publications.unsuccessful_publications > 0
            then 'REVIEW_UNSUCCESSFUL_PUBLICATIONS'

        else 'HEALTHY'

    end as pipeline_health_status

from expected_months as months

left join publication_metrics as publications
    on months.source_period = publications.source_period
