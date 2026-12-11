# Data dictionary

Every table the pipeline creates, in the order data flows through them. All
timestamps are UTC and have no timezone suffix in storage (`TIMESTAMP`, not
`TIMESTAMPTZ`); the source returns UTC because every request sets `timezone=UTC`.

---

## Raw layer (written by `python -m aqpipe.load`)

### `raw.ingestions` — registry of landed files

One row per landed file. Insert-only. This is the audit trail: what we fetched,
when, from which URL, and a hash of the bytes.

| Column | Type | Description |
|---|---|---|
| `ingestion_id` | VARCHAR (PK) | `<utc timestamp>__<source>__<city>`, e.g. `20261211T233725Z__air_quality__cairo` |
| `source` | VARCHAR | `air_quality` or `weather` |
| `city_slug` | VARCHAR | Natural key of the city, matches `dim_city.city_slug` |
| `endpoint` | VARCHAR | Endpoint without query string |
| `request_url` | VARCHAR | Full request URL, including the coordinates and series requested |
| `fetched_at` | TIMESTAMP | When the HTTP response was received (UTC) |
| `file_path` | VARCHAR | Path of the landed file, relative to the repo root |
| `sha256` | VARCHAR | Hash of the file bytes, re-checked at load time |
| `byte_size` | BIGINT | Size of the landed file |
| `row_count` | INTEGER | Hourly rows in the payload as received |

### `raw.air_quality_payloads` / `raw.weather_payloads`

One row per landed file per city: the JSON document exactly as received, plus
enough context to find it again.

| Column | Type | Description |
|---|---|---|
| `ingestion_id` | VARCHAR | Links back to `raw.ingestions` |
| `city_slug` | VARCHAR | City the document belongs to |
| `fetched_at` | TIMESTAMP | Fetch time, same as the registry row |
| `file_path` | VARCHAR | Where the original bytes live |
| `payload` | JSON | The whole response body |

---

## Staging (views, schema `staging`)

One row per hourly reading **per ingestion**. The same city-hour appears once per
run that returned it, because staging does not deduplicate: that happens in
intermediate.

### `staging.stg_air_quality__hourly`

| Column | Type | Unit | Description |
|---|---|---|---|
| `ingestion_id` | VARCHAR | | Which landing this row came from |
| `city_slug` | VARCHAR | | City |
| `fetched_at` | TIMESTAMP | | When the payload was fetched |
| `observed_at_utc` | TIMESTAMP | UTC | Hour the reading is for |
| `pm2_5_ugm3` | DOUBLE | µg/m³ | Fine particulate matter, diameter ≤ 2.5 µm |
| `pm10_ugm3` | DOUBLE | µg/m³ | Particulate matter, diameter ≤ 10 µm |
| `carbon_monoxide_ugm3` | DOUBLE | µg/m³ | CO |
| `nitrogen_dioxide_ugm3` | DOUBLE | µg/m³ | NO₂ |
| `sulphur_dioxide_ugm3` | DOUBLE | µg/m³ | SO₂ |
| `ozone_ugm3` | DOUBLE | µg/m³ | O₃ |
| `european_aqi` | DOUBLE | index | European AQI (open-ended above 100) |
| `us_aqi` | DOUBLE | index | US AQI (open-ended above 500) |

### `staging.stg_weather__hourly`

| Column | Type | Unit | Description |
|---|---|---|---|
| `ingestion_id` | VARCHAR | | Which landing this row came from |
| `city_slug` | VARCHAR | | City |
| `fetched_at` | TIMESTAMP | | When the payload was fetched |
| `observed_at_utc` | TIMESTAMP | UTC | Hour the observation is for |
| `temperature_c` | DOUBLE | °C | Air temperature at 2 m |
| `relative_humidity_pct` | DOUBLE | % | Relative humidity at 2 m |
| `precipitation_mm` | DOUBLE | mm | Precipitation in the hour |
| `wind_speed_kmh` | DOUBLE | km/h | Wind speed at 10 m |
| `wind_direction_deg` | DOUBLE | degrees | Wind direction at 10 m (0 = from the north) |
| `surface_pressure_hpa` | DOUBLE | hPa | Surface pressure |
| `cloud_cover_pct` | DOUBLE | % | Total cloud cover |

---

## Intermediate (view, schema `intermediate`)

### `intermediate.int_city_hourly_observations`

One row per **city per hour**. Duplicates across ingestions are removed by keeping
the most recently fetched row for each `(city_slug, observed_at_utc)`; that is how
a revised upstream value replaces an older one without ever editing a raw file.

| Column | Type | Description |
|---|---|---|
| `city_slug` | VARCHAR | City |
| `observed_at_utc` | TIMESTAMP | Hour |
| `air_quality_ingestion_id` | VARCHAR | Landing kept for the air-quality values (NULL if none) |
| `weather_ingestion_id` | VARCHAR | Landing kept for the weather values (NULL if none) |
| `pm2_5_ugm3` … `us_aqi` | DOUBLE | Air-quality measures, as in staging |
| `temperature_c` … `cloud_cover_pct` | DOUBLE | Weather measures, as in staging |
| `has_air_quality` | BOOLEAN | This hour had an air-quality row |
| `has_weather` | BOOLEAN | This hour had a weather row |

---

## Marts (tables, schema `marts`)

### `marts.dim_city` — dimension

| Column | Type | Description |
|---|---|---|
| `city_key` | INTEGER (PK) | Surrogate key, carried in `dbt/seeds/cities.csv` |
| `city_slug` | VARCHAR (unique) | Natural key used by config and the API, e.g. `cairo` |
| `city_name` | VARCHAR | Display name |
| `country_code` | VARCHAR | ISO 3166-1 alpha-2 (`EG`, `SA`, `AE`) |
| `latitude` | DOUBLE | Collection coordinate |
| `longitude` | DOUBLE | Collection coordinate |
| `timezone` | VARCHAR | IANA zone of the city (for presentation only; storage is UTC) |

### `marts.dim_date` — dimension

| Column | Type | Description |
|---|---|---|
| `date_key` | INTEGER (PK) | `yyyymmdd`, e.g. `20261210` |
| `date_day` | DATE | Calendar day |
| `year` | INTEGER | Year |
| `month` | INTEGER | Month (1-12) |
| `day_of_month` | INTEGER | Day (1-31) |
| `day_name` | VARCHAR | `Monday` … `Sunday` |
| `day_of_week_iso` | INTEGER | 1 = Monday … 7 = Sunday |
| `is_weekend` | BOOLEAN | Saturday or Sunday |

### `marts.fct_city_hourly` — fact, grain: one row per city per hour

Incremental, `unique_key = (city_key, observed_at_utc)`, `delete+insert`, so a
re-run replaces the rows it recomputes instead of appending duplicates.

| Column | Type | Description |
|---|---|---|
| `city_key` | INTEGER (FK → `dim_city`) | City |
| `date_key` | INTEGER (FK → `dim_date`) | Calendar day of the observation |
| `observed_at_utc` | TIMESTAMP | Hour (part of the grain) |
| `pm2_5_ugm3` … `us_aqi` | DOUBLE | Air-quality measures and AQI indices |
| `temperature_c` … `cloud_cover_pct` | DOUBLE | Weather measures |
| `has_air_quality` | BOOLEAN | Air-quality values present for this hour |
| `has_weather` | BOOLEAN | Weather values present for this hour |
| `air_quality_ingestion_id` | VARCHAR | Lineage: which landing supplied the air-quality values |
| `weather_ingestion_id` | VARCHAR | Lineage: which landing supplied the weather values |

### `marts.fct_city_daily` — fact, grain: one row per city per day

Incremental, `unique_key = (city_key, date_key)`.

| Column | Type | Description |
|---|---|---|
| `city_key` | INTEGER (FK → `dim_city`) | City |
| `date_key` | INTEGER (FK → `dim_date`) | Day (part of the grain) |
| `observation_date` | DATE | Same day, as a date |
| `hours_observed` | INTEGER | Hourly rows behind this day (24 for a complete day) |
| `avg_pm2_5_ugm3` | DOUBLE | Mean hourly PM2.5 |
| `max_pm2_5_ugm3` | DOUBLE | Highest hourly PM2.5 |
| `avg_pm10_ugm3` | DOUBLE | Mean hourly PM10 |
| `max_pm10_ugm3` | DOUBLE | Highest hourly PM10 |
| `avg_ozone_ugm3` | DOUBLE | Mean hourly ozone |
| `avg_temperature_c` | DOUBLE | Mean temperature |
| `avg_relative_humidity_pct` | DOUBLE | Mean relative humidity |
| `total_precipitation_mm` | DOUBLE | Sum of hourly precipitation |
| `avg_wind_speed_kmh` | DOUBLE | Mean wind speed |
| `max_us_aqi` | DOUBLE | Highest hourly US AQI |
| `avg_european_aqi` | DOUBLE | Mean European AQI |
| `pm2_5_band` | VARCHAR | WHO 24-hour PM2.5 band (see below) |
| `exceeds_who_guideline` | BOOLEAN | Daily mean PM2.5 > 15 µg/m³ |

`pm2_5_band` values, against the WHO 2021 air-quality guideline and its interim
targets for 24-hour PM2.5:

| Value | Condition |
|---|---|
| `guideline` | ≤ 15 µg/m³ |
| `interim_4` | ≤ 25 |
| `interim_3` | ≤ 37.5 |
| `interim_2` | ≤ 50 |
| `interim_1` | ≤ 75 |
| `above_interim_1` | > 75 |
| `unknown` | No PM2.5 values for the day |

---

## Snapshot (schema `snapshots`)

### `snapshots.cities_snapshot`

SCD type 2 over `dim_city`, strategy `check` on all columns. dbt adds
`dbt_valid_from`, `dbt_valid_to` (NULL for the current version) and
`dbt_scd_id`. Use it to ask which coordinates were in use on a given date
instead of silently overwriting the old answer.

---

## Reference file

`dbt/seeds/cities.csv` — the city list, seeded into `main.cities` and read by the
ingest step. Columns: `city_key`, `city_slug`, `city_name`, `country_code`,
`latitude`, `longitude`, `timezone`. Adding a city is one row plus a pipeline
run; nothing else hardcodes the list.
