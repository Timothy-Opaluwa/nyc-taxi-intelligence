
-- NYC Taxi Intelligence
-- Partition-aware staging quality validation
-- Returns records that violate the published data contract

{{ config(
    severity='error',
    tags=['staging_quality', 'partition_aware']
) }}

with selected_trips as (

    select
        pickup_date,
        pickup_datetime,
        dropoff_datetime,
        quality_status,
        record_fingerprint,
        source_period,
        source_filename,
        source_object_uri,
        source_generation,
        source_sha256,
        source_ingestion_run_id,
        transformation_version,
        rejection_reasons

    from {{ ref('stg_yellow_trips') }}

    where pickup_date >= date '{{ var(
        "quality_start_date", "2024-12-12"
    ) }}'

      and pickup_date < date '{{ var(
        "quality_end_date", "2024-12-19"
    ) }}'

),

violations as (

    select
        pickup_date,
        record_fingerprint,
        source_period,

        array(

            select reason

            from unnest([

                if(
                    quality_status is null
                    or quality_status not in (
                        'ACCEPTED', 'FLAGGED'
                    ),
                    'INVALID_QUALITY_STATUS',
                    null
                ),

                if(
                    pickup_datetime is null,
                    'MISSING_PICKUP_TIMESTAMP',
                    null
                ),

                if(
                    dropoff_datetime is null,
                    'MISSING_DROPOFF_TIMESTAMP',
                    null
                ),

                if(
                    pickup_date != date(pickup_datetime),
                    'INCONSISTENT_PICKUP_DATE',
                    null
                ),

                if(
                    nullif(trim(record_fingerprint), '') is null,
                    'MISSING_RECORD_FINGERPRINT',
                    null
                ),

                if(
                    nullif(trim(source_period), '') is null,
                    'MISSING_SOURCE_PERIOD',
                    null
                ),

                if(
                    nullif(trim(source_filename), '') is null
                    or nullif(trim(source_object_uri), '') is null
                    or nullif(trim(source_generation), '') is null
                    or nullif(trim(source_sha256), '') is null
                    or nullif(trim(source_ingestion_run_id), '') is null
                    or nullif(trim(transformation_version), '') is null,
                    'MISSING_SOURCE_LINEAGE',
                    null
                ),

                if(
                    array_length(rejection_reasons) > 0,
                    'UNEXPECTED_REJECTION_REASONS',
                    null
                )

            ]) as reason

            where reason is not null

        ) as violation_reasons

    from selected_trips

)

select
    pickup_date,
    record_fingerprint,
    source_period,
    violation_reasons

from violations

where array_length(violation_reasons) > 0
