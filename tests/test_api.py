"""HTTP API tests via FastAPI's TestClient (real UDP sample sources)."""

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from app.sources import SampleSource


@pytest.fixture
def client():
    primary = SampleSource("127.0.0.1", 0, skew_seconds=0.0)
    secondary = SampleSource("127.0.0.1", 0, skew_seconds=-2.0)
    # Port 0 needs a bind to learn the real port; create_app requires it.
    primary.start()
    secondary.start()
    app = create_app(
        primary_source=primary,
        secondary_source=secondary,
        start_probing=False,
    )
    with TestClient(app) as client:
        # Probe manually so the clock is calibrated before assertions.
        client.post("/api/probe")
        yield client


def test_page_served(client):
    res = client.get("/")
    assert res.status_code == 200
    assert "授时网关" in res.text


def test_state_reports_sources_and_gateway(client):
    res = client.get("/api/state")
    assert res.status_code == 200
    data = res.json()
    assert set(data["sources"]) == {"primary", "secondary"}
    assert data["gateway"]["calibrated"]
    assert data["gateway"]["active_source"] == "primary"


def test_time_before_calibration_is_503():
    primary = SampleSource("127.0.0.1", 0)
    secondary = SampleSource("127.0.0.1", 0)
    primary.start()
    secondary.start()
    app = create_app(
        primary_source=primary,
        secondary_source=secondary,
        start_probing=False,
    )
    with TestClient(app) as client:
        # Sources answer, but no round has run yet; issuance must be 503.
        res = client.get("/api/time")
        assert res.status_code == 503


def test_time_after_probe_returns_timestamp(client):
    res = client.get("/api/time")
    assert res.status_code == 200
    body = res.json()
    assert body["timestamp"] > 0
    assert body["source"] == "primary"
    assert body["synchronized"] is True


def test_source_configuration_and_failover(client):
    # Stop the primary via the API, then probe: secondary takes over.
    res = client.post("/api/source/primary", json={"stopped": True})
    assert res.status_code == 200
    assert res.json()["stopped"] is True
    probe = client.post("/api/probe").json()
    assert probe["chosen"] == "secondary"
    state = client.get("/api/state").json()
    assert state["gateway"]["active_source"] == "secondary"
    # Issued timestamps keep moving forward.
    first = client.get("/api/time").json()["timestamp"]
    second = client.get("/api/time").json()["timestamp"]
    assert second >= first


def test_unknown_source_is_404(client):
    assert client.post("/api/source/tertiary", json={"stopped": True}).status_code == 404
