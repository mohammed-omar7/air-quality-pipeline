-- Fact table: grain = one row per city per hour.
-- Incremental: each run appends the recent window and replaces any city-hour it
-- already had, so a revised value overwrites the old one instead of duplicating it.
{{ config(
    materialized='incremental',
    unique_key=['city_key', 'observed_at_utc'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
) }}

with observations as (

    select * from {{ ref('int_city_hourly_observations') }}

    {% if is_incremental() %}
    -- two days of overlap: the source revises recent hours, so re-read them
    where observed_at_utc >= (
        select coalesce(max(observed_at_utc), timestamp '1970-01-01') - interval 2 day
        from {{ this }}
    )
    {% endif %}

),

enriched as (

    select
        c.city_key,
        cast(strftime(cast(o.observed_at_utc as date), '%Y%m%d') as integer) as date_key,
        o.observed_at_utc,
        o.pm2_5_ugm3,
        o.pm10_ugm3,
        o.carbon_monoxide_ugm3,
        o.nitrogen_dioxide_ugm3,
        o.sulphur_dioxide_ugm3,
        o.ozone_ugm3,
        o.european_aqi,
        o.us_aqi,
        o.temperature_c,
        o.relative_humidity_pct,
        o.precipitation_mm,
        o.wind_speed_kmh,
        o.wind_direction_deg,
        o.surface_pressure_hpa,
        o.cloud_cover_pct,
        o.has_air_quality,
        o.has_weather,
        o.air_quality_ingestion_id,
        o.weather_ingestion_id
    from observations o
    inner join {{ ref('dim_city') }} c on c.city_slug = o.city_slug

)

select * from enriched
