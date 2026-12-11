"""FastAPI service over the marts layer.

Run it with:  uvicorn api.main:app --reload
Interactive docs: http://127.0.0.1:8000/docs

The service is read-only. It opens the DuckDB file read-only per request, so it
can run while the pipeline writes, and it never mutates the warehouse.
"""
from __future__ import annotations

import os
from datetime import date, datetime
from pathlib import Path
from typing import Iterator

import duckdb
import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from api import queries
from aqpipe import config

app = FastAPI(
    title="Air Quality API",
    version="1.0.0",
    description="Read-only API over the dbt marts: cities, latest readings, daily series and a city ranking.",
)


def db_path() -> Path:
    """Resolved per request so tests and containers can point at another file."""
    return Path(os.getenv("AQPIPE_DB_PATH", config.REPO_ROOT / "data" / "warehouse.duckdb"))


def get_connection() -> Iterator[duckdb.DuckDBPyConnection]:
    path = db_path()
    if not path.exists():
        raise HTTPException(
            status_code=503,
            detail=f"warehouse not found at {path}. Run `make pipeline` first.",
        )
    con = duckdb.connect(str(path), read_only=True)
    try:
        yield con
    finally:
        con.close()


class Health(BaseModel):
    status: str
    warehouse: str
    cities: int
    hourly_rows: int
    daily_rows: int
    latest_observation_utc: datetime | None


class City(BaseModel):
    city_key: int
    city_slug: str
    city_name: str
    country_code: str
    latitude: float
    longitude: float
    timezone: str


class LatestReading(BaseModel):
    city_slug: str
    city_name: str
    observed_at_utc: datetime
    pm2_5_ugm3: float | None
    pm10_ugm3: float | None
    us_aqi: float | None
    european_aqi: float | None
    ozone_ugm3: float | None
    temperature_c: float | None
    relative_humidity_pct: float | None
    wind_speed_kmh: float | None


class DailyRow(BaseModel):
    city_slug: str
    observation_date: date
    hours_observed: int
    avg_pm2_5_ugm3: float | None
    max_pm2_5_ugm3: float | None
    avg_pm10_ugm3: float | None
    avg_temperature_c: float | None
    total_precipitation_mm: float | None
    pm2_5_band: str
    exceeds_who_guideline: bool


class CityRanking(BaseModel):
    rank: int
    city_slug: str
    city_name: str
    days_observed: int
    avg_pm2_5_ugm3: float | None
    max_pm2_5_ugm3: float | None
    days_above_who_guideline: int
    pct_days_above_guideline: float


def resolve_city(con: duckdb.DuckDBPyConnection, city: str) -> dict:
    """Look up a city by slug, or 404 with the list of slugs that do exist."""
    rows = queries.fetch(con, queries.CITY_BY_SLUG, [city])
    if rows:
        return rows[0]
    known = ", ".join(row["city_slug"] for row in queries.fetch(con, queries.CITIES))
    raise HTTPException(status_code=404, detail=f"unknown city '{city}'. Known cities: {known}")


@app.get("/health", response_model=Health, summary="Service and warehouse health")
def health(con: duckdb.DuckDBPyConnection = Depends(get_connection)) -> Health:
    row = queries.fetch(con, queries.HEALTH)[0]
    return Health(status="ok", warehouse=str(db_path()), **row)


@app.get("/cities", response_model=list[City], summary="Cities in the warehouse")
def cities(con: duckdb.DuckDBPyConnection = Depends(get_connection)) -> list[City]:
    return [City(**row) for row in queries.fetch(con, queries.CITIES)]


@app.get("/air-quality/latest", response_model=LatestReading, summary="Most recent hourly reading for a city")
def latest_reading(
    city: str = Query(..., min_length=2, max_length=40, pattern=r"^[a-zA-Z0-9_-]+$",
                      description="City slug, e.g. cairo"),
    con: duckdb.DuckDBPyConnection = Depends(get_connection),
) -> LatestReading:
    resolved = resolve_city(con, city)
    rows = queries.fetch(con, queries.LATEST_READING, [resolved["city_key"]])
    if not rows:
        raise HTTPException(status_code=404, detail=f"no air-quality readings stored for '{city}'")
    return LatestReading(**rows[0])


@app.get("/air-quality/daily", response_model=list[DailyRow], summary="Daily air-quality series for a city")
def daily_series(
    city: str = Query(..., min_length=2, max_length=40, pattern=r"^[a-zA-Z0-9_-]+$"),
    days: int = Query(7, ge=1, le=90, description="How many days back from the newest day in the data"),
    con: duckdb.DuckDBPyConnection = Depends(get_connection),
) -> list[DailyRow]:
    resolved = resolve_city(con, city)
    rows = queries.fetch(con, queries.DAILY_SERIES, [resolved["city_key"], resolved["city_key"], days])
    return [DailyRow(**row) for row in rows]


@app.get("/air-quality/ranking", response_model=list[CityRanking], summary="Cities ranked by average PM2.5")
def ranking(
    days: int = Query(30, ge=1, le=90, description="Window in days back from the newest day in the data"),
    con: duckdb.DuckDBPyConnection = Depends(get_connection),
) -> list[CityRanking]:
    rows = queries.fetch(con, queries.RANKING, [days])
    return [CityRanking(**row) for row in rows]


if __name__ == "__main__":
    uvicorn.run("api.main:app", host="127.0.0.1", port=8000, reload=False)
