-- Snapshot (SCD type 2): keeps every version of a city's attributes.
-- The city list is small and stable, but coordinates and names do get corrected.
-- With this snapshot you can answer "which coordinate did we collect at in
-- November?" instead of silently overwriting the answer.
{% snapshot cities_snapshot %}

{{ config(
    target_schema='snapshots',
    unique_key='city_slug',
    strategy='check',
    check_cols='all'
) }}

select
    city_key,
    city_slug,
    city_name,
    country_code,
    latitude,
    longitude,
    timezone
from {{ ref('cities') }}

{% endsnapshot %}
