"""API contract tests: status codes, shapes and the validation rules that matter."""
from __future__ import annotations


def test_health_reports_warehouse_counts(client):
    body = client.get("/health").json()
    assert body["status"] == "ok"
    assert body["cities"] == 2
    assert body["hourly_rows"] == 3
    assert body["daily_rows"] == 3
    assert body["latest_observation_utc"] == "2026-12-10T22:00:00"


def test_cities_returns_every_city(client):
    body = client.get("/cities").json()
    assert [city["city_slug"] for city in body] == ["cairo", "alexandria"]


def test_latest_returns_the_newest_reading(client):
    body = client.get("/air-quality/latest", params={"city": "cairo"}).json()
    assert body["observed_at_utc"] == "2026-12-10T22:00:00"
    assert body["pm2_5_ugm3"] == 25.0


def test_unknown_city_is_404_and_lists_known_slugs(client):
    response = client.get("/air-quality/latest", params={"city": "paris"})
    assert response.status_code == 404
    assert "cairo" in response.json()["detail"]


def test_daily_window_respects_days(client):
    one_day = client.get("/air-quality/daily", params={"city": "cairo", "days": 1}).json()
    assert [row["observation_date"] for row in one_day] == ["2026-12-10"]
    two_days = client.get("/air-quality/daily", params={"city": "cairo", "days": 2}).json()
    assert len(two_days) == 2


def test_days_outside_the_allowed_range_is_rejected(client):
    assert client.get("/air-quality/daily", params={"city": "cairo", "days": 0}).status_code == 422
    assert client.get("/air-quality/daily", params={"city": "cairo", "days": 91}).status_code == 422


def test_ranking_is_ordered_by_pm2_5(client):
    body = client.get("/air-quality/ranking", params={"days": 30}).json()
    assert [row["city_slug"] for row in body] == ["cairo", "alexandria"]
    assert body[0]["rank"] == 1
    assert body[0]["days_above_who_guideline"] == 2
    assert body[1]["days_above_who_guideline"] == 0


def test_missing_warehouse_is_503(client, monkeypatch, tmp_path):
    monkeypatch.setenv("AQPIPE_DB_PATH", str(tmp_path / "nope.duckdb"))
    response = client.get("/health")
    assert response.status_code == 503
    assert "make pipeline" in response.json()["detail"]
