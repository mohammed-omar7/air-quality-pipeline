-- Intermediate: one row per city per hour, joining the two sources.
--
-- The API re-serves a rolling 30-day window, so the same city-hour arrives again
-- on every run, sometimes with a revised value. Staging keeps every arrival;
-- here we keep one row per (city, hour): the most recently fetched one. That is
-- the whole reason the raw layer can stay append-only.
with aq as (

    select * from {{ ref('stg_air_quality__hourly') }}

),

aq_latest as (

    select *
    from aq
    qualify row_number() over (
        partition by city_slug, observed_at_utc
        order by fetched_at desc, ingestion_id desc
    ) = 1

),

weather as (

    select * from {{ ref('stg_weather__hourly') }}

),

weather_latest as (

    select *
    from weather
    qualify row_number() over (
        partition by city_slug, observed_at_utc
        order by fetched_at desc, ingestion_id desc
    ) = 1

),

joined as (

    select
        coalesce(a.city_slug, w.city_slug)                  as city_slug,
        coalesce(a.observed_at_utc, w.observed_at_utc)      as observed_at_utc,
        a.ingestion_id                                      as air_quality_ingestion_id,
        w.ingestion_id                                      as weather_ingestion_id,
        a.pm2_5_ugm3,
        a.pm10_ugm3,
        a.carbon_monoxide_ugm3,
        a.nitrogen_dioxide_ugm3,
        a.sulphur_dioxide_ugm3,
        a.ozone_ugm3,
        a.european_aqi,
        a.us_aqi,
        w.temperature_c,
        w.relative_humidity_pct,
        w.precipitation_mm,
        w.wind_speed_kmh,
        w.wind_direction_deg,
        w.surface_pressure_hpa,
        w.cloud_cover_pct,
        a.observed_at_utc is not null                       as has_air_quality,
        w.observed_at_utc is not null                       as has_weather
    from aq_latest a
    full outer join weather_latest w
        on  a.city_slug = w.city_slug
        and a.observed_at_utc = w.observed_at_utc

)

select * from joined
