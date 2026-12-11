-- Date dimension: one row per calendar day covered by the data.
-- Generated from the data's own range so it can never be out of step with the facts.
with bounds as (

    select
        min(cast(observed_at_utc as date)) as first_day,
        max(cast(observed_at_utc as date)) as last_day
    from {{ ref('int_city_hourly_observations') }}

),

days as (

    select unnest(generate_series(first_day, last_day, interval 1 day))::date as date_day
    from bounds

)

select
    cast(strftime(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    extract(year from date_day)::integer          as year,
    extract(month from date_day)::integer         as month,
    extract(day from date_day)::integer           as day_of_month,
    strftime(date_day, '%A')                      as day_name,
    extract(isodow from date_day)::integer        as day_of_week_iso,
    extract(isodow from date_day) >= 6            as is_weekend
from days
