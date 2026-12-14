
-- NYC Taxi Intelligence
-- Staging model for geographical reference data
-- Grain: one record per taxi zone

with source_data as (

    select
        location_id,
        borough,
        zone,
        service_zone

    from {{ source(
        'nyc_taxi_warehouse',
        'ref_taxi_zones'
    ) }}

),

standardized as (

    select
        location_id,
        trim(borough) as borough,
        trim(zone) as zone,
        trim(service_zone) as service_zone

    from source_data

)

select
    location_id,
    borough,
    zone,
    service_zone

from standardized
