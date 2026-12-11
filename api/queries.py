"""Every SQL statement the API runs, in one file.

The API only reads the marts layer. It never touches raw or staging, so a
schema change upstream cannot silently break the endpoints: dbt tests catch it.
"""
from __future__ import annotations

import duckdb


def fetch(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> list[dict]:
    """Run a query and return rows as dicts keyed by column name."""
    cursor = con.execute(sql, params or [])
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


HEALTH = """
select
    (select count(*) from marts.dim_city)                                   as cities,
    (select count(*) from marts.fct_city_hourly)                            as hourly_rows,
    (select count(*) from marts.fct_city_daily)                             as daily_rows,
    (select max(observed_at_utc) from marts.fct_city_hourly)                as latest_observation_utc
"""

CITIES = """
select city_key, city_slug, city_name, country_code, latitude, longitude, timezone
from marts.dim_city
order by city_key
"""

CITY_BY_SLUG = """
select city_key, city_slug, city_name, country_code, latitude, longitude, timezone
from marts.dim_city
where lower(city_slug) = lower(?)
"""

LATEST_READING = """
select
    c.city_slug,
    c.city_name,
    f.observed_at_utc,
    f.pm2_5_ugm3,
    f.pm10_ugm3,
    f.us_aqi,
    f.european_aqi,
    f.ozone_ugm3,
    f.temperature_c,
    f.relative_humidity_pct,
    f.wind_speed_kmh
from marts.fct_city_hourly f
join marts.dim_city c on c.city_key = f.city_key
where f.city_key = ?
  and f.has_air_quality
order by f.observed_at_utc desc
limit 1
"""

DAILY_SERIES = """
with anchor as (
    select max(observation_date) as last_day
    from marts.fct_city_daily
    where city_key = ?
)
select
    c.city_slug,
    d.observation_date,
    d.hours_observed,
    round(d.avg_pm2_5_ugm3, 2)  as avg_pm2_5_ugm3,
    round(d.max_pm2_5_ugm3, 2)  as max_pm2_5_ugm3,
    round(d.avg_pm10_ugm3, 2)   as avg_pm10_ugm3,
    round(d.avg_temperature_c, 1) as avg_temperature_c,
    round(d.total_precipitation_mm, 2) as total_precipitation_mm,
    d.pm2_5_band,
    d.exceeds_who_guideline
from marts.fct_city_daily d
join marts.dim_city c on c.city_key = d.city_key
cross join anchor
where d.city_key = ?
  and d.observation_date > anchor.last_day - cast(? as integer)
order by d.observation_date
"""

RANKING = """
with anchor as (
    select max(observation_date) as last_day from marts.fct_city_daily
),
windowed as (
    select d.*
    from marts.fct_city_daily d
    cross join anchor
    where d.observation_date > anchor.last_day - cast(? as integer)
),
per_city as (
    select
        c.city_slug,
        c.city_name,
        count(*)                                                          as days_observed,
        round(avg(w.avg_pm2_5_ugm3), 2)                                   as avg_pm2_5_ugm3,
        round(max(w.max_pm2_5_ugm3), 2)                                   as max_pm2_5_ugm3,
        sum(case when w.exceeds_who_guideline then 1 else 0 end)          as days_above_who_guideline,
        round(100.0 * sum(case when w.exceeds_who_guideline then 1 else 0 end) / count(*), 1)
                                                                          as pct_days_above_guideline
    from windowed w
    join marts.dim_city c on c.city_key = w.city_key
    group by 1, 2
)
select
    row_number() over (order by avg_pm2_5_ugm3 desc) as rank,
    city_slug,
    city_name,
    days_observed,
    avg_pm2_5_ugm3,
    max_pm2_5_ugm3,
    days_above_who_guideline,
    pct_days_above_guideline
from per_city
order by rank
"""
