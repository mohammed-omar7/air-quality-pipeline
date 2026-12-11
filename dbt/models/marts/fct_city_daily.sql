-- Fact table: grain = one row per city per day. Built from the hourly fact,
-- because a daily average must be reproducible from one place, not recomputed
-- differently by every consumer.
{{ config(
    materialized='incremental',
    unique_key=['city_key', 'date_key'],
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
) }}

with hourly as (

    select * from {{ ref('fct_city_hourly') }}

    {% if is_incremental() %}
    where date_key >= (select coalesce(max(date_key), 0) - 3 from {{ this }})
    {% endif %}

),

daily as (

    select
        city_key,
        date_key,
        cast(date_trunc('day', observed_at_utc) as date) as observation_date,
        count(*)                                          as hours_observed,
        avg(pm2_5_ugm3)                                   as avg_pm2_5_ugm3,
        max(pm2_5_ugm3)                                   as max_pm2_5_ugm3,
        avg(pm10_ugm3)                                    as avg_pm10_ugm3,
        max(pm10_ugm3)                                    as max_pm10_ugm3,
        avg(ozone_ugm3)                                   as avg_ozone_ugm3,
        avg(temperature_c)                                as avg_temperature_c,
        avg(relative_humidity_pct)                        as avg_relative_humidity_pct,
        sum(precipitation_mm)                             as total_precipitation_mm,
        avg(wind_speed_kmh)                               as avg_wind_speed_kmh,
        max(us_aqi)                                       as max_us_aqi,
        avg(european_aqi)                                 as avg_european_aqi
    from hourly
    group by 1, 2, 3

),

banded as (

    select
        *,
        case
            when avg_pm2_5_ugm3 is null      then 'unknown'
            when avg_pm2_5_ugm3 <= 15        then 'guideline'      -- WHO 2021 24h guideline
            when avg_pm2_5_ugm3 <= 25        then 'interim_4'
            when avg_pm2_5_ugm3 <= 37.5      then 'interim_3'
            when avg_pm2_5_ugm3 <= 50        then 'interim_2'
            when avg_pm2_5_ugm3 <= 75        then 'interim_1'
            else 'above_interim_1'
        end                                               as pm2_5_band,
        coalesce(avg_pm2_5_ugm3 > 15, false)               as exceeds_who_guideline
    from daily

)

select * from banded
