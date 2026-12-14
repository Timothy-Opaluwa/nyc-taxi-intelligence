
-- NYC Taxi Intelligence
-- Staging model for warehouse publication audit data
-- Grain: one record per warehouse publication

with source_data as (

    select
        publication_id,
        source_period,
        processing_run_id,
        manifest_sha256,
        schema_sha256,
        staging_table_id,
        load_job_id,
        publication_job_id,
        expected_rows,
        deleted_rows,
        inserted_rows,
        accepted_rows,
        flagged_rows,
        outside_source_month_rows,
        minimum_pickup_date,
        maximum_pickup_date,
        status,
        published_at

    from {{ source(
        'nyc_taxi_warehouse',
        'warehouse_publication_audit'
    ) }}

)

select
    publication_id,
    source_period,
    processing_run_id,
    manifest_sha256,
    schema_sha256,
    staging_table_id,
    load_job_id,
    publication_job_id,
    expected_rows,
    deleted_rows,
    inserted_rows,
    accepted_rows,
    flagged_rows,
    outside_source_month_rows,
    minimum_pickup_date,
    maximum_pickup_date,
    status,
    published_at

from source_data
