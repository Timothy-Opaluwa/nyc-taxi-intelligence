-- NYC Taxi Intelligence
-- Taxi location dimension
-- Grain: one row per taxi location ID

select

    location_id,

    borough,

    zone,

    service_zone,

    concat(borough, ' - ', zone)
        as location_name

from {{ ref('stg_taxi_zones') }}
