-- Staging: one row per hourly reading, still one row per source ingestion.
-- The source is a JSON document; this model is the only place that knows the
-- shape of that document. Units are in the column names (ugm3, aqi index).
with source as (

    select ingestion_id, city_slug, fetched_at, payload
    from {{ source('raw', 'air_quality_payloads') }}

),

unpacked as (

    select
        ingestion_id,
        city_slug,
        fetched_at,
        unnest(json_extract(payload, '$.hourly.time')::varchar[])          as observed_at_raw,
        unnest(json_extract(payload, '$.hourly.pm2_5')::double[])          as pm2_5_ugm3,
        unnest(json_extract(payload, '$.hourly.pm10')::double[])           as pm10_ugm3,
        unnest(json_extract(payload, '$.hourly.carbon_monoxide')::double[]) as carbon_monoxide_ugm3,
        unnest(json_extract(payload, '$.hourly.nitrogen_dioxide')::double[]) as nitrogen_dioxide_ugm3,
        unnest(json_extract(payload, '$.hourly.sulphur_dioxide')::double[]) as sulphur_dioxide_ugm3,
        unnest(json_extract(payload, '$.hourly.ozone')::double[])          as ozone_ugm3,
        unnest(json_extract(payload, '$.hourly.european_aqi')::double[])   as european_aqi,
        unnest(json_extract(payload, '$.hourly.us_aqi')::double[])         as us_aqi
    from source

)

select
    ingestion_id,
    city_slug,
    fetched_at,
    cast(strptime(observed_at_raw, '%Y-%m-%dT%H:%M') as timestamp) as observed_at_utc,
    pm2_5_ugm3,
    pm10_ugm3,
    carbon_monoxide_ugm3,
    nitrogen_dioxide_ugm3,
    sulphur_dioxide_ugm3,
    ozone_ugm3,
    european_aqi,
    us_aqi
from unpacked
