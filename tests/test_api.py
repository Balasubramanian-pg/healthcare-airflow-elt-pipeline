"""Contract tests for the FastAPI serving layer backing Vercel frontends."""

from __future__ import annotations

from fastapi.testclient import TestClient

from healthcare_elt.api.app import create_app


def test_health_and_pipeline_metadata_endpoints(populated_warehouse) -> None:
    _, run_id = populated_warehouse
    client = TestClient(create_app())

    assert client.get("/healthz").status_code == 200
    assert client.get("/readyz").status_code == 200

    meta = client.get("/api/v1/meta/pipeline")
    assert meta.status_code == 200
    body = meta.json()
    assert body["run_id"] == run_id
    assert body["quality_passed"] is True
    assert body["has_synthetic_data"] is True
    assert body["canonical_total_hospice_discharges"] == 316339
    assert "X-Request-ID" in meta.headers


def test_hospice_endpoints_and_vercel_cors(populated_warehouse) -> None:
    client = TestClient(create_app())

    trends = client.get(
        "/api/v1/hospice/trends",
        headers={"Origin": "https://preview-abc123.vercel.app"},
    )
    assert trends.status_code == 200
    assert trends.headers.get("access-control-allow-origin") == "https://preview-abc123.vercel.app"
    assert "max-age=300" in trends.headers.get("cache-control", "")
    assert sum(row["total_discharges"] for row in trends.json()) == 316339

    counties = client.get("/api/v1/hospice/counties?search=los&limit=5")
    assert counties.status_code == 200
    payload = counties.json()
    assert payload["total"] >= 1
    assert any("Los Angeles" in row["county_name"] for row in payload["items"])

    recon = client.get("/api/v1/hospice/reconciliation")
    assert recon.status_code == 200
    assert all(row["is_reconciled"] for row in recon.json())


def test_fda_cdc_surveillance_endpoints(populated_warehouse) -> None:
    client = TestClient(create_app())

    rx = client.get("/api/v1/fda/reactions?limit=10")
    assert rx.status_code == 200
    assert rx.json()["total"] >= 3

    events = client.get("/api/v1/fda/events?serious_only=true&drug=lisinopril")
    assert events.status_code == 200
    assert events.json()["total"] == 1

    recalls = client.get("/api/v1/fda/recalls/summary")
    assert recalls.status_code == 200
    assert recalls.json()[0]["classification"] == "Class I"

    cdc_topics = client.get("/api/v1/cdc/topics")
    assert cdc_topics.status_code == 200
    assert len(cdc_topics.json()) == 2

    surv = client.get("/api/v1/surveillance/daily")
    assert surv.status_code == 200
    assert len(surv.json()) == 2


def test_api_key_guard_enforced_when_configured(populated_warehouse, monkeypatch) -> None:
    from healthcare_elt.config import get_settings

    monkeypatch.setenv("API_KEY", "super-secret-token")
    get_settings.cache_clear()
    try:
        client = TestClient(create_app())
        assert client.get("/api/v1/hospice/trends").status_code == 401
        assert (
            client.get("/api/v1/hospice/trends", headers={"X-API-Key": "wrong"}).status_code == 401
        )
        ok = client.get("/api/v1/hospice/trends", headers={"X-API-Key": "super-secret-token"})
        assert ok.status_code == 200
    finally:
        get_settings.cache_clear()


def test_readyz_returns_503_when_snapshot_missing(test_settings) -> None:
    client = TestClient(create_app())
    assert client.get("/readyz").status_code == 503
    assert client.get("/api/v1/hospice/trends").status_code == 503
