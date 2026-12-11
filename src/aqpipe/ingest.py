"""Ingest: fetch each source for each city and land the payload untouched.

The raw layer is a set of files plus an append-only manifest. We never edit a
landed file and never overwrite one: every run writes a new file with a new
ingestion id. That is what lets us replay a day of history without the network.

    python -m aqpipe.ingest [--source air_quality] [--city cairo]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path
from urllib.parse import urlencode

import requests

from . import config


class IngestError(RuntimeError):
    """Raised when a source cannot be fetched or the response is not usable."""


def build_request(source_key: str, source: dict, city: dict, project: dict) -> tuple[str, dict]:
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "hourly": ",".join(source["hourly"]),
        "past_days": project["past_days"],
        "forecast_days": 0,
        "timezone": source["timezone"],
    }
    return f"{source['endpoint']}?{urlencode(params)}", params


def fetch_json(url: str, project: dict) -> dict:
    """GET a JSON document, retrying on network errors and 5xx responses."""
    timeout = project["request_timeout_seconds"]
    attempts = project["max_retries"]
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            response = requests.get(url, timeout=timeout)
            if response.status_code >= 500:
                raise IngestError(f"upstream returned {response.status_code}")
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError, IngestError) as exc:
            last_error = exc
            if attempt < attempts:
                time.sleep(project["retry_backoff_seconds"] * attempt)
    raise IngestError(f"giving up after {attempts} attempts: {last_error}")


def land(source_key: str, city: dict, request_url: str, payload: dict, fetched_at) -> dict:
    """Write the payload to disk exactly as received and append a manifest line."""
    ingestion_id = f"{fetched_at.strftime('%Y%m%dT%H%M%SZ')}__{source_key}__{city['city_slug']}"
    directory = config.RAW_DIR / f"source={source_key}" / f"dt={fetched_at:%Y-%m-%d}"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{ingestion_id}.json"

    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    tmp = path.with_suffix(".json.tmp")
    tmp.write_bytes(body)
    tmp.replace(path)  # atomic: a half-written file never becomes visible

    record = {
        "ingestion_id": ingestion_id,
        "source": source_key,
        "city_slug": city["city_slug"],
        "endpoint": request_url.split("?")[0],
        "request_url": request_url,
        "fetched_at": fetched_at.isoformat(),
        "file_path": str(path.relative_to(config.REPO_ROOT)),
        "sha256": hashlib.sha256(body).hexdigest(),
        "byte_size": len(body),
        "row_count": len(payload.get("hourly", {}).get("time", [])),
    }
    with open(config.MANIFEST_PATH, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")
    return record


def run_ingest(sources: list[str] | None = None, cities: list[str] | None = None) -> list[dict]:
    cfg = config.load_sources()
    project = cfg["project"]
    all_cities = config.load_cities()
    wanted_cities = [c for c in all_cities if not cities or c["city_slug"] in cities]
    wanted_sources = {k: v for k, v in cfg["sources"].items() if not sources or k in sources}
    if not wanted_sources or not wanted_cities:
        raise IngestError(f"nothing to do: sources={sources} cities={cities}")

    records = []
    for source_key, source in wanted_sources.items():
        for city in wanted_cities:
            url, _ = build_request(source_key, source, city, project)
            payload = fetch_json(url, project)
            fetched_at = config.utc_now()
            record = land(source_key, city, url, payload, fetched_at)
            records.append(record)
            print(f"landed {record['ingestion_id']}  rows={record['row_count']}  {record['byte_size']}B")
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch upstream data and land it raw.")
    parser.add_argument("--source", action="append", help="limit to one source (repeatable)")
    parser.add_argument("--city", action="append", help="limit to one city slug (repeatable)")
    args = parser.parse_args()
    records = run_ingest(args.source, args.city)
    print(f"\n{len(records)} files landed, {sum(r['row_count'] for r in records)} hourly rows requested")


if __name__ == "__main__":
    main()
