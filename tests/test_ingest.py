"""Ingestion: the request we build, and the fact that landing never overwrites."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone

from aqpipe import config, ingest


def test_request_carries_the_collection_window():
    cfg = config.load_sources()
    city = config.load_cities()[0]
    url, params = ingest.build_request("air_quality", cfg["sources"]["air_quality"], city, cfg["project"])
    assert url.startswith("https://air-quality-api.open-meteo.com/v1/air-quality?")
    assert params["past_days"] == 30
    assert params["forecast_days"] == 0
    assert params["timezone"] == "UTC"
    assert "pm2_5" in params["hourly"]


def test_landing_writes_a_file_and_a_manifest_line(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "data" / "raw")
    monkeypatch.setattr(config, "MANIFEST_PATH", tmp_path / "data" / "raw" / "manifest.jsonl")
    city = {"city_slug": "cairo"}
    payload = {"hourly": {"time": ["2026-12-01T00:00", "2026-12-01T01:00"]}}

    record = ingest.land("air_quality", city, "https://example.test/v1?x=1", payload, datetime(2026, 12, 2, 3, 4, 5, tzinfo=timezone.utc))

    landed = tmp_path / record["file_path"]
    assert landed.exists()
    assert json.loads(landed.read_text()) == payload
    assert record["sha256"] == hashlib.sha256(landed.read_bytes()).hexdigest()
    assert record["row_count"] == 2
    assert record["endpoint"] == "https://example.test/v1"
    manifest = (tmp_path / "data" / "raw" / "manifest.jsonl").read_text().splitlines()
    assert len(manifest) == 1
    assert json.loads(manifest[0])["ingestion_id"] == record["ingestion_id"]


def test_a_second_run_lands_a_second_file_and_never_edits_the_first(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "data" / "raw")
    monkeypatch.setattr(config, "MANIFEST_PATH", tmp_path / "data" / "raw" / "manifest.jsonl")
    city = {"city_slug": "cairo"}
    first = ingest.land("weather", city, "https://example.test/v1", {"hourly": {"time": ["a"]}},
                        datetime(2026, 12, 2, 3, 0, tzinfo=timezone.utc))
    second = ingest.land("weather", city, "https://example.test/v1", {"hourly": {"time": ["b"]}},
                         datetime(2026, 12, 2, 4, 0, tzinfo=timezone.utc))

    assert first["file_path"] != second["file_path"]
    assert len((tmp_path / "data" / "raw" / "manifest.jsonl").read_text().splitlines()) == 2
    assert json.loads((tmp_path / first["file_path"]).read_text())["hourly"]["time"] == ["a"]
