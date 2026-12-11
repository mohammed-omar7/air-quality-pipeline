"""A throwaway warehouse so the API tests do not depend on a real pipeline run."""
from __future__ import annotations

import duckdb
import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(tmp_path, monkeypatch):
    db = tmp_path / "test_warehouse.duckdb"
    con = duckdb.connect(str(db))
    con.execute("create schema marts")
    con.execute("""
        create table marts.dim_city (
            city_key integer, city_slug varchar, city_name varchar, country_code varchar,
            latitude double, longitude double, timezone varchar)
    """)
    con.execute("""
        create table marts.fct_city_hourly (
            city_key integer, date_key integer, observed_at_utc timestamp,
            pm2_5_ugm3 double, pm10_ugm3 double, us_aqi double, european_aqi double,
            ozone_ugm3 double, temperature_c double, relative_humidity_pct double,
            wind_speed_kmh double, has_air_quality boolean)
    """)
    con.execute("""
        create table marts.fct_city_daily (
            city_key integer, date_key integer, observation_date date, hours_observed integer,
            avg_pm2_5_ugm3 double, max_pm2_5_ugm3 double, avg_pm10_ugm3 double,
            avg_temperature_c double, total_precipitation_mm double,
            pm2_5_band varchar, exceeds_who_guideline boolean)
    """)
    con.executemany(
        "insert into marts.dim_city values (?, ?, ?, ?, ?, ?, ?)",
        [
            (1, "cairo", "Cairo", "EG", 30.0444, 31.2357, "Africa/Cairo"),
            (2, "alexandria", "Alexandria", "EG", 31.2001, 29.9187, "Africa/Cairo"),
        ],
    )
    con.executemany(
        "insert into marts.fct_city_hourly values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (1, 20261210, "2026-12-10 21:00:00", 20.0, 40.0, 70.0, 45.0, 5.0, 15.0, 60.0, 8.0, True),
            (1, 20261210, "2026-12-10 22:00:00", 25.0, 50.0, 80.0, 50.0, 6.0, 14.0, 62.0, 7.0, True),
            (2, 20261210, "2026-12-10 22:00:00", 8.0, 16.0, 40.0, 30.0, 4.0, 18.0, 55.0, 12.0, True),
        ],
    )
    con.executemany(
        "insert into marts.fct_city_daily values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (1, 20261209, "2026-12-09", 24, 30.0, 90.0, 60.0, 15.0, 0.0, "interim_3", True),
            (1, 20261210, "2026-12-10", 24, 22.5, 80.0, 45.0, 14.5, 0.0, "interim_4", True),
            (2, 20261210, "2026-12-10", 24, 8.0, 20.0, 16.0, 18.0, 0.0, "guideline", False),
        ],
    )
    con.close()

    monkeypatch.setenv("AQPIPE_DB_PATH", str(db))
    from api.main import app

    with TestClient(app) as test_client:
        yield test_client
