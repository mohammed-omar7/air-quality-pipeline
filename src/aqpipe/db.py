"""DuckDB connection helpers and the raw-layer DDL.

The raw layer is append-only: we only ever INSERT into it. Nothing in this
project updates or deletes a raw row, which is what makes a replay safe.
"""
from __future__ import annotations

from pathlib import Path

import duckdb

from . import config

RAW_DDL = """
create schema if not exists raw;

-- One row per landed file: the registry that makes the raw layer auditable.
create table if not exists raw.ingestions (
    ingestion_id varchar primary key,
    source       varchar not null,
    city_slug    varchar not null,
    endpoint     varchar not null,
    request_url  varchar not null,
    fetched_at   timestamp not null,
    file_path    varchar not null,
    sha256       varchar not null,
    byte_size    bigint  not null,
    row_count    integer not null
);

create table if not exists raw.air_quality_payloads (
    ingestion_id varchar not null,
    city_slug    varchar not null,
    fetched_at   timestamp not null,
    file_path    varchar not null,
    payload      json not null
);

create table if not exists raw.weather_payloads (
    ingestion_id varchar not null,
    city_slug    varchar not null,
    fetched_at   timestamp not null,
    file_path    varchar not null,
    payload      json not null
);
"""

PAYLOAD_TABLE = {
    "air_quality": "raw.air_quality_payloads",
    "weather": "raw.weather_payloads",
}


def connect(read_only: bool = False, path: str | Path | None = None) -> duckdb.DuckDBPyConnection:
    db_path = Path(path or config.DB_PATH)
    if read_only:
        return duckdb.connect(str(db_path), read_only=True)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path))


def ensure_raw_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(RAW_DDL)
