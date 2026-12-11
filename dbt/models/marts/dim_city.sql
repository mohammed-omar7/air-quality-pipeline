-- Dimension: one row per city, the descriptive context every fact joins to.
with cities as (

    select
        city_key,
        city_slug,
        city_name,
        country_code,
        latitude,
        longitude,
        timezone
    from {{ ref('cities') }}

)

select * from cities
