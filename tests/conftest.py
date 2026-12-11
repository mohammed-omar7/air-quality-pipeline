"""Shared helpers for the pipeline unit tests."""
from __future__ import annotations

import json
from datetime import datetime, timedelta

import pytest

from aqpipe import config

AQ_SERIES = [
    "pm2_5", "pm10", "carbon_monoxide", "nitrogen_dioxide",
    "sulphur_dioxide", "ozone", "european_aqi", "us_aqi",
]


def build_payload(hours: int = 24, start: str = "2026-12-01T00:00", series: list[str] | None = None) -> dict:
    first = datetime.fromisoformat(start)
    times = [(first + timedelta(hours=i)).isoformat(timespec="minutes") for i in range(hours)]
    series = series if series is not None else AQ_SERIES
    return {
        "latitude": 30.0,
        "longitude": 31.2,
        "hourly": {"time": times, **{name: [10.0] * hours for name in series}},
    }


@pytest.fixture()
def land_file(tmp_path, monkeypatch):
    """Write a payload into a throwaway repo root and return a manifest record."""
    monkeypatch.setattr(config, "REPO_ROOT", tmp_path)

    def _land(payload: dict, name: str = "payload.json") -> dict:
        path = tmp_path / "data" / "raw" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload), encoding="utf-8")
        return {"ingestion_id": "test-ingestion", "file_path": f"data/raw/{name}"}

    return _land
