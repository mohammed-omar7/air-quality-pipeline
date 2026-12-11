# Air quality data platform

An end-to-end data pipeline over a real public dataset: hourly air-quality and
weather readings for four cities (Cairo, Alexandria, Riyadh, Dubai), collected
from the Open-Meteo API, validated, modelled in dbt, and served through a
FastAPI service. It runs on a laptop, in about 30 seconds, with one command.

The point of the project is the shape of the pipeline, not the size of the data:
raw landing that is never edited, a quality gate that fails loudly, a dimensional
model with tested keys, and an API that answers a question someone would ask.

---

## What the data says

Four cities, 30 days (2026-11-11 to 2026-12-10), 2,880 city-hours. Daily mean
PM2.5 and the number of days above the WHO 24-hour guideline (15 µg/m³):

| City       | Days | Mean PM2.5 (µg/m³) | Max hourly PM2.5 | Max hourly PM10 | Days over WHO guideline |
|------------|------|--------------------|------------------|-----------------|--------------------------|
| Riyadh     | 30   | 180.6              | 601.6            | 3,270.8         | 30                       |
| Dubai      | 30   | 35.0               | 90.8             | 156.0           | 29                       |
| Cairo      | 30   | 26.7               | 164.4            | 217.9           | 29                       |
| Alexandria | 30   | 10.3               | 40.5             | 77.6            | 5                        |

The Riyadh numbers are a dust event, not a bug: on 2026-12-01 the daily mean
PM2.5 was 445.6 µg/m³ and PM10 peaked at 3,270.8 µg/m³, which pushed the US AQI
to 2,986. That single day is why the quality gate's first version was wrong: it
rejected any PM10 above 2,000 and stopped the pipeline on real data. The bounds
were widened after checking the values against the upstream response, which is
the correct order of operations: investigate the value, then change the rule.

Cairo's latest reading in the run (2026-12-10 23:00 UTC): PM2.5 90.9 µg/m³,
US AQI 153, temperature 10.6 °C, wind 2.9 km/h.

---

## Architecture

```mermaid
flowchart LR
    A[Open-Meteo API<br/>air quality + weather] -->|HTTP, no key| B[ingest<br/>land JSON + manifest]
    B --> C[(data/raw<br/>immutable files)]
    C --> D[validate<br/>Pydantic: shape + bounds]
    D --> E[load<br/>append-only inserts]
    E --> F[(DuckDB<br/>raw schema)]
    F --> G[staging<br/>parse JSON]
    G --> H[intermediate<br/>one row per city-hour]
    H --> I[marts<br/>dim_city, dim_date<br/>fct_city_hourly, fct_city_daily]
    I --> J[FastAPI<br/>5 endpoints]
    K[Prefect flow<br/>daily 04:30 UTC] -.-> B
    K -.-> D
    K -.-> E
    K -.-> I
```

| Layer | Where | Materialised as | What it holds |
|---|---|---|---|
| Raw files | `data/raw/` | JSON on disk + `manifest.jsonl` | Exactly what the API returned, plus a record of when |
| Raw tables | `raw.*` in DuckDB | Tables, insert-only | The same JSON, addressable with SQL |
| Staging | `dbt/models/staging` | Views | One row per hourly reading, typed and renamed |
| Intermediate | `dbt/models/intermediate` | View | One row per city-hour, both sources joined |
| Marts | `dbt/models/marts` | Tables (2 incremental) | Star schema: 2 dimensions, 2 facts |
| Snapshot | `dbt/snapshots` | Table | SCD2 history of the city dimension |
| Service | `api/` | FastAPI app | Read-only endpoints over the marts |

---

## How to run it

```bash
make setup       # venv + dependencies (about 45 s)
make pipeline    # ingest -> validate -> load -> dbt run -> dbt snapshot -> dbt test
make api         # http://127.0.0.1:8000/docs
make test        # 19 pytest tests
```

`make pipeline` on a clean checkout prints, in order: 8 landed files, 8
validation summaries, the load counts, `dbt run` (7 models), `dbt snapshot`
(1), `dbt test` (32 data tests), then a summary read back from the warehouse:

```
Riyadh       avg PM2.5   180.6 ug/m3   days over WHO guideline: 30
Dubai        avg PM2.5    35.0 ug/m3   days over WHO guideline: 29
Cairo        avg PM2.5    26.7 ug/m3   days over WHO guideline: 29
Alexandria   avg PM2.5    10.3 ug/m3   days over WHO guideline: 5
```

With Docker (same commands, packaged):

```bash
docker compose run --rm pipeline   # one full run
docker compose up api              # the API on port 8000
```

DuckDB allows a single writer, so the API is started only after the pipeline
run finishes. That constraint is why the Postgres target in `dbt/profiles.yml`
is a one-line switch: with Postgres, the API can read while the pipeline writes.

---

## Decisions, and why

| Decision | Why | The alternative |
|---|---|---|
| Open-Meteo, no API key | Anyone can clone the repo and run it in one command. A key would mean "works on my machine" | A sensor network or a paid feed would be more "real" but not reproducible by a reviewer |
| Land raw JSON files, never edit them | Replay without the network, and a permanent audit trail of what we actually received | Loading straight into the warehouse loses the payload and any way to re-derive it |
| A manifest file per landing | The file list, hashes and fetch times survive independently of the database | A table-only manifest can be dropped with the database |
| Pydantic for the quality gate | The contract is code, the error message is specific, and it runs before anything is written | Great Expectations is heavier for one endpoint; its value shows up with many sources |
| DuckDB | One file, no server, real SQL, fast enough on a laptop | Postgres in Docker works too; the dbt profile swap is two lines |
| dbt for the model | Tests, docs, lineage and incremental logic without hand-written orchestration | Hand-written SQL scripts have no lineage and no tests |
| Prefect, not Airflow | Airflow needs a scheduler, a database and a webserver to do what one Python process does here | Airflow is the right call once there are many teams and long backfills |
| Snapshot with `check` strategy | The city list has no reliable `updated_at`, so compare all columns instead | A timestamp strategy needs an upstream column we do not have |
| API reads the marts, never raw | A schema change in raw cannot silently break a response; dbt tests catch it first | Querying raw from the API would put parsing logic in two places |

---

## The data model

Star schema, two facts at two grains:

```
dim_city (city_key) ──┐
dim_date (date_key) ──┤
                      ├── fct_city_hourly   grain: one row per city per hour
                      └── fct_city_daily    grain: one row per city per day
```

- `dim_city`: one row per city, surrogate key from the seed, natural key
  `city_slug`. Descriptive only, no measures.
- `dim_date`: generated from the data's own date range, so it cannot drift from
  the facts. `date_key` is `yyyymmdd`.
- `fct_city_hourly`: the grain the source actually delivers. Pollutants, AQI
  indices and weather measures for one city in one hour. Incremental with
  `unique_key=['city_key','observed_at_utc']`, so a revised hour replaces the
  old row instead of duplicating it.
- `fct_city_daily`: rolled up from the hourly fact, not recomputed from staging,
  so there is one definition of "daily mean". Adds the WHO band and the
  guideline flag.
- `snapshots.cities_snapshot`: SCD2 on `dim_city`, so a corrected coordinate
  keeps its history instead of overwriting it.

Why two facts: daily averages answer "how bad was last month", hourly answers
"when did it peak and what was the wind doing". Pre-aggregating one into the
other in the same table would force every consumer to know which rows are which.

---

## Quality: what fails, and what happens

Two gates, deliberately in different places.

**Before the warehouse** (`src/aqpipe/validate.py`): the payload must have the
documented shape (Pydantic), at least 24 hourly rows, a clean hourly sequence, no
missing series, and values inside physical bounds. A failure raises with the
ingestion id, the series, the timestamp and the value, and the flow stops before
`load`. Nothing partial is written.

```
DataQualityError: 20261211T233730Z__air_quality__riyadh: series 'pm10' value
2086.2 at 2026-11-11T18:00 is outside the physical range [0, 10000]
```

**After the warehouse** (dbt): 32 data tests, four of them singular tests:

- grain uniqueness on `fct_city_hourly` (one row per city-hour)
- physical bounds on PM2.5 and PM10 in the fact table
- no observations in the future
- every complete day has 24 hourly rows per city

Plus the standard schema tests: `unique` and `not_null` on every key,
`relationships` from both facts to both dimensions, `accepted_values` on
`country_code` and on `pm2_5_band`.

---

## The API

Read-only, five endpoints, Pydantic response models, `days` bounded 1-90, unknown
city returns 404 with the list of cities that do exist.

| Endpoint | Answers |
|---|---|
| `GET /health` | Is the warehouse there, how many rows, how fresh |
| `GET /cities` | Which cities exist |
| `GET /air-quality/latest?city=cairo` | The newest hourly reading for a city |
| `GET /air-quality/daily?city=cairo&days=7` | Daily series, with the WHO band per day |
| `GET /air-quality/ranking?days=30` | Cities ranked by mean PM2.5, with days over the guideline |

```json
GET /air-quality/ranking?days=30
[{"rank": 1, "city_slug": "riyadh", "city_name": "Riyadh", "days_observed": 30,
  "avg_pm2_5_ugm3": 180.64, "max_pm2_5_ugm3": 601.6,
  "days_above_who_guideline": 30, "pct_days_above_guideline": 100.0}, ...]
```

---

## Orchestration

`flows/daily_pipeline.py` is one Prefect flow of nine tasks: ingest, validate,
load, dbt seed, dbt run, dbt snapshot, dbt test, summarise. A failure stops the
run at the task that failed, with its logs. Ingest retries twice with a 60-second
delay, because a network blip should not fail a day of data.

```bash
make pipeline    # run once now
make schedule    # serve on a daily 04:30 UTC schedule
```

---

## Repository layout

```
.
├── api/                     FastAPI app, SQL queries, API tests
├── config/sources.yml       Which endpoints, which series, how far back
├── dbt/
│   ├── seeds/cities.csv     The city list: one source of truth for ingest and dbt
│   ├── models/staging/      Parse the raw JSON
│   ├── models/intermediate/ One row per city-hour, latest ingestion wins
│   ├── models/marts/        Dimensions, facts, schema tests
│   ├── snapshots/           SCD2 city history
│   ├── tests/               Singular tests (grain, bounds, completeness)
│   └── profiles.yml         DuckDB now, Postgres in two lines
├── docs/data_dictionary.md  Every table and column
├── flows/daily_pipeline.py  The Prefect flow
├── src/aqpipe/              ingest, validate, load, config, db
├── tests/                   Unit tests for ingest and the quality gate
├── Makefile                 Every command in one place
├── Dockerfile, docker-compose.yml
└── requirements.txt         Pinned; see the note about FastAPI and Prefect
```

---

## Known limitations

- **The source is modelled data, not sensors.** Open-Meteo serves CAMS
  interpolated concentrations for a coordinate. Fine for building and testing a
  pipeline; a health study would need station data.
- **30 days is a rolling window, not history.** Each run re-collects the last 30
  days. Because the raw layer is append-only, older payloads survive on disk, but
  there is no backfill command yet for a longer archive.
- **DuckDB is single-writer.** The API opens read-only and the compose file
  orders the services, but a long-running API plus a long-running pipeline would
  contend. Postgres removes the problem.
- **No alerting.** A failed flow is visible in the Prefect UI and in the exit
  code; nothing pages anyone. The honest production version adds a notification
  on flow failure.
- **Secrets: there are none.** That is a property of the source, not of the
  design. The Postgres profile reads its password from the environment and
  nothing is committed.

What I would change at 1000x the data: Postgres or a warehouse instead of a
single DuckDB file, partitioned raw landing by date (already the folder shape),
incremental models keyed on the natural grain (already the case), and a
streaming ingest instead of a 30-day re-pull.
