import json

import pytest
from fastapi.testclient import TestClient

from fitclub.compute.app import create_app as compute_app
from fitclub.web.app import create_app as web_app


@pytest.fixture
def web():
    with TestClient(web_app()) as client:
        yield client


@pytest.fixture
def compute():
    with TestClient(compute_app()) as client:
        yield client


@pytest.mark.parametrize("factory", [web_app, compute_app])
def test_health_does_not_need_the_database(factory):
    with TestClient(factory()) as client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_ready_is_503_without_the_database(web):
    response = web.get("/ready")
    assert response.status_code == 503
    assert response.headers["retry-after"] == "1"


def test_ready_is_503_while_draining(web, monkeypatch):
    from fitclub.platform import lifecycle

    monkeypatch.setattr(lifecycle, "_draining", True)
    assert web.get("/ready").json() == {"status": "draining"}


def test_request_id_is_echoed(web):
    assert web.get("/health", headers={"X-Request-ID": "abc-123"}).headers["x-request-id"] == "abc-123"


@pytest.mark.parametrize("bad", ["has spaces", "x" * 200, ""])
def test_unsafe_request_id_is_replaced(web, bad):
    returned = web.get("/health", headers={"X-Request-ID": bad}).headers["x-request-id"]
    assert returned != bad
    assert len(returned) == 36


def test_unknown_route_is_problem_details_with_request_id(web):
    response = web.get("/nope")
    assert response.status_code == 404
    assert response.headers["content-type"] == "application/problem+json"
    assert {"type", "title", "status"} <= response.json().keys()
    assert response.headers["x-request-id"]


def test_crash_is_problem_details_with_request_id():
    app = web_app()

    @app.get("/boom")
    async def boom() -> None:
        raise ValueError("secret detail")

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/boom")
    assert response.status_code == 500
    assert response.headers["x-request-id"]
    assert "secret detail" not in response.text


def test_log_line_has_required_fields_and_no_secrets(web, capsys):
    capsys.readouterr()
    web.get("/health?ticket=top-secret", headers={"Authorization": "Bearer top-secret"})
    out = capsys.readouterr().out
    assert "top-secret" not in out
    line = next(json.loads(row) for row in out.splitlines() if '"http.request"' in row)
    assert {"time", "instance", "route", "status", "duration_ms"} <= line.keys()
    assert line["route"] == "/health"
    assert line["status"] == 200


def test_web_metrics_are_prometheus_text(web):
    web.get("/health")
    response = web.get("/metrics")
    assert response.headers["content-type"].startswith("text/plain")
    assert "http_requests_total" in response.text


def test_compute_metrics_are_json(compute):
    body = compute.get("/metrics").json()
    assert set(body["latency_ms"]) == {"p50", "p95", "p99"}
    assert {"in_flight", "responses"} <= body.keys()


def test_compute_prometheus_route(compute):
    response = compute.get("/metrics/prom")
    assert response.status_code == 200
    assert "in_flight" in response.text
