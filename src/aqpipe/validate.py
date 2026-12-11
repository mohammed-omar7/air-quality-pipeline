"""Quality gate on the raw landing.

Every landed file is checked against the source contract (shape) and against
physical bounds (values) before a single row reaches the warehouse. A failure
raises with the ingestion id, the field and the offending value, and the
pipeline stops: it does not skip the file and it does not load half of it.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta

from pydantic import BaseModel, ConfigDict, ValidationError

from . import config

MIN_HOURS = 24  # a 30-day request that returns less than a day of data is broken

# Physical sanity bounds per series: (min, max). A value outside these is not
# a small problem, it is a broken upstream response or a changed unit.
BOUNDS: dict[str, tuple[float, float]] = {
    "pm2_5": (0, 3000),   # Riyadh dust events are real; these are physical limits, not comfort limits
    "pm10": (0, 10000),
    "carbon_monoxide": (0, 50000),
    "nitrogen_dioxide": (0, 2000),
    "sulphur_dioxide": (0, 2000),
    "ozone": (0, 1000),
    # AQI indices are open-ended above 500 during extreme dust events; a Riyadh
    # hour in this dataset reached US AQI 2986.
    "european_aqi": (0, 5000),
    "us_aqi": (0, 5000),
    "temperature_2m": (-60, 60),
    "relative_humidity_2m": (0, 100),
    "precipitation": (0, 500),
    "wind_speed_10m": (0, 400),
    "wind_direction_10m": (0, 360),
    "surface_pressure": (800, 1100),
    "cloud_cover": (0, 100),
}


class DataQualityError(RuntimeError):
    """Raised when a landed file does not pass the quality gate."""


class HourlyBlock(BaseModel):
    model_config = ConfigDict(extra="allow")
    time: list[str]


class RawPayload(BaseModel):
    model_config = ConfigDict(extra="allow")
    latitude: float
    longitude: float
    hourly: HourlyBlock


def validate_file(record: dict, expected_series: list[str]) -> dict:
    """Check one landed file. Returns a small summary, raises DataQualityError."""
    where = record["ingestion_id"]
    path = config.REPO_ROOT / record["file_path"]
    if not path.exists():
        raise DataQualityError(f"{where}: landed file is missing at {path}")

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise DataQualityError(f"{where}: landed file is not valid JSON: {exc}") from exc

    try:
        doc = RawPayload.model_validate(payload)
    except ValidationError as exc:
        raise DataQualityError(f"{where}: payload does not match the source contract:\n{exc}") from exc

    hourly = doc.hourly
    n = len(hourly.time)
    if n < MIN_HOURS:
        raise DataQualityError(f"{where}: only {n} hourly rows returned, expected at least {MIN_HOURS}")

    try:
        times = [datetime.fromisoformat(t) for t in hourly.time]
    except ValueError as exc:
        raise DataQualityError(f"{where}: hourly timestamps are not ISO 8601: {exc}") from exc
    if any(later - earlier != timedelta(hours=1) for earlier, later in zip(times, times[1:])):
        raise DataQualityError(f"{where}: hourly timestamps are not a clean hourly sequence")

    extra = hourly.model_extra or {}
    missing = [s for s in expected_series if s not in extra]
    if missing:
        raise DataQualityError(f"{where}: source contract changed, missing series: {', '.join(missing)}")

    checked = 0
    for series in expected_series:
        values = extra[series]
        if len(values) != n:
            raise DataQualityError(
                f"{where}: series '{series}' has {len(values)} values for {n} timestamps"
            )
        low, high = BOUNDS[series]
        present = 0
        for i, value in enumerate(values):
            if value is None:
                continue
            if not isinstance(value, (int, float)):
                raise DataQualityError(f"{where}: series '{series}' has a non-numeric value {value!r}")
            if not low <= value <= high:
                raise DataQualityError(
                    f"{where}: series '{series}' value {value} at {hourly.time[i]} is outside "
                    f"the physical range [{low}, {high}]"
                )
            present += 1
        if present == 0:
            raise DataQualityError(f"{where}: series '{series}' is entirely null")
        checked += present

    return {
        "ingestion_id": where,
        "hours": n,
        "series": len(expected_series),
        "values_checked": checked,
        "first_hour": times[0].isoformat(),
        "last_hour": times[-1].isoformat(),
    }


def validate_records(records: list[dict]) -> list[dict]:
    """Validate every record for the source it came from. Raises on the first failure."""
    cfg = config.load_sources()["sources"]
    summaries = []
    for record in records:
        expected = cfg[record["source"]]["hourly"]
        summary = validate_file(record, expected)
        summaries.append(summary)
        print(f"valid  {summary['ingestion_id']}  hours={summary['hours']}  values={summary['values_checked']}")
    return summaries
