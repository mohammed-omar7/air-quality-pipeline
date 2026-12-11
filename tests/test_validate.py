"""The quality gate has to fail loudly, on the right reason, for the right file."""
from __future__ import annotations

import pytest

from aqpipe.validate import DataQualityError, validate_file
from tests.conftest import AQ_SERIES, build_payload


def test_a_good_payload_passes(land_file):
    summary = validate_file(land_file(build_payload()), AQ_SERIES)
    assert summary["hours"] == 24
    assert summary["values_checked"] == 24 * len(AQ_SERIES)


def test_an_impossible_value_fails_and_names_the_series(land_file):
    payload = build_payload()
    payload["hourly"]["pm2_5"][5] = -3.0
    with pytest.raises(DataQualityError, match=r"pm2_5.*outside"):
        validate_file(land_file(payload), AQ_SERIES)


def test_too_few_hours_fails(land_file):
    with pytest.raises(DataQualityError, match="at least 24"):
        validate_file(land_file(build_payload(hours=23)), AQ_SERIES)


def test_a_missing_series_fails_as_a_contract_change(land_file):
    payload = build_payload()
    del payload["hourly"]["ozone"]
    with pytest.raises(DataQualityError, match="missing series: ozone"):
        validate_file(land_file(payload), AQ_SERIES)


def test_a_short_series_fails(land_file):
    payload = build_payload()
    payload["hourly"]["pm10"] = [1.0] * 10
    with pytest.raises(DataQualityError, match="10 values for 24 timestamps"):
        validate_file(land_file(payload), AQ_SERIES)


def test_a_gap_in_the_hours_fails(land_file):
    payload = build_payload()
    payload["hourly"]["time"][3] = payload["hourly"]["time"][4]
    with pytest.raises(DataQualityError, match="clean hourly sequence"):
        validate_file(land_file(payload), AQ_SERIES)


def test_an_all_null_series_fails(land_file):
    payload = build_payload()
    payload["hourly"]["pm2_5"] = [None] * 24
    with pytest.raises(DataQualityError, match="entirely null"):
        validate_file(land_file(payload), AQ_SERIES)


def test_a_missing_file_fails(land_file):
    record = land_file(build_payload())
    record["file_path"] = "data/raw/not_there.json"
    with pytest.raises(DataQualityError, match="landed file is missing"):
        validate_file(record, AQ_SERIES)
