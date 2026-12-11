-- Staging: one row per hourly weather observation, one row per source ingestion.
with source as (

    select ingestion_id, city_slug, fetched_at, payload
    from {{ source('raw', 'weather_payloads') }}

),

unpacked as (

    select
        ingestion_id,
        city_slug,
        fetched_at,
        unnest(json_extract(payload, '$.hourly.time')::varchar[])              as observed_at_raw,
        unnest(json_extract(payload, '$.hourly.temperature_2m')::double[])      as temperature_c,
        unnest(json_extract(payload, '$.hourly.relative_humidity_2m')::double[]) as relative_humidity_pct,
        unnest(json_extract(payload, '$.hourly.precipitation')::double[])       as precipitation_mm,
        unnest(json_extract(payload, '$.hourly.wind_speed_10m')::double[])      as wind_speed_kmh,
        unnest(json_extract(payload, '$.hourly.wind_direction_10m')::double[])  as wind_direction_deg,
        unnest(json_extract(payload, '$.hourly.surface_pressure')::double[])    as surface_pressure_hpa,
        unnest(json_extract(payload, '$.hourly.cloud_cover')::double[])         as cloud_cover_pct
    from source

)

select
    ingestion_id,
    city_slug,
    fetched_at,
    cast(strptime(observed_at_raw, '%Y-%m-%dT%H:%M') as timestamp) as observed_at_utc,
    temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    wind_speed_kmh,
    wind_direction_deg,
    surface_pressure_hpa,
    cloud_cover_pct
from unpacked
