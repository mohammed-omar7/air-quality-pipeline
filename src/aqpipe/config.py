"""Settings and the two reference files the pipeline reads.

Every path can be moved with an environment variable, which is what the Docker
image and the tests use.
"""
from __future__ import annotations

import csv
import os
from datetime import datetime, timezone
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = Path(os.getenv("AQPIPE_DATA_DIR", REPO_ROOT / "data"))
RAW_DIR = DATA_DIR / "raw"
MANIFEST_PATH = RAW_DIR / "manifest.jsonl"
DB_PATH = Path(os.getenv("AQPIPE_DB_PATH", DATA_DIR / "warehouse.duckdb"))

SOURCES_FILE = Path(os.getenv("AQPIPE_SOURCES_FILE", REPO_ROOT / "config" / "sources.yml"))
CITIES_CSV = Path(os.getenv("AQPIPE_CITIES_CSV", REPO_ROOT / "dbt" / "seeds" / "cities.csv"))


def utc_now() -> datetime:
    """Timezone-aware UTC now. Every timestamp in this project is UTC."""
    return datetime.now(timezone.utc)


def load_sources() -> dict:
    with open(SOURCES_FILE, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def load_cities() -> list[dict]:
    """The city list lives in dbt/seeds/cities.csv: one source of truth for
    collection and for the dimension table."""
    with open(CITIES_CSV, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))
