"""Smoke tests of the running stand (profile core). `make verify-stack` starts it and runs them."""

import json
import subprocess
import time
import urllib.error
import urllib.request

import pytest
from conftest import REPO

pytestmark = pytest.mark.stack


def get(url: str) -> tuple[int, dict[str, str], bytes]:
    try:
        with urllib.request.urlopen(url, timeout=3) as response:
            return response.status, {k.lower(): v for k, v in response.headers.items()}, response.read()
    except urllib.error.HTTPError as error:
        return error.code, {k.lower(): v for k, v in error.headers.items()}, error.read()


def wait_for_200(url: str, seconds: float = 120) -> tuple[dict[str, str], bytes]:
    deadline = time.monotonic() + seconds
    last: object = None
    while time.monotonic() < deadline:
        try:
            status, headers, body = get(url)
            if status == 200:
                return headers, body
            last = status
        except OSError as error:
            last = error
        time.sleep(1)
    pytest.fail(f"{url} did not answer 200 in {seconds:.0f} s, last: {last}")


def compose(*args: str) -> str:
    return subprocess.run(
        ["docker", "compose", "--profile", "core", *args],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    ).stdout


@pytest.mark.parametrize(
    ("url", "instance"),
    [
        ("http://localhost:8001/health", "app-a"),
        ("http://localhost:8002/health", "app-b"),
        ("http://localhost:8000/health", "compute"),
    ],
)
def test_health_of_every_instance(url, instance):
    _, body = wait_for_200(url)
    assert json.loads(body) == {"status": "ok", "instance": instance}


def test_health_through_nginx():
    headers, body = wait_for_200("http://localhost:8080/health")
    assert json.loads(body)["instance"] in {"app-a", "app-b"}
    assert headers["x-request-id"]


def test_nginx_passes_a_request_id_through():
    wait_for_200("http://localhost:8080/health")
    request = urllib.request.Request("http://localhost:8080/health", headers={"X-Request-ID": "smoke-123"})
    with urllib.request.urlopen(request, timeout=3) as response:
        assert response.headers.get_all("X-Request-ID") == ["smoke-123"]


def test_ready_means_the_database_is_reachable():
    wait_for_200("http://localhost:8080/ready")


def test_migrations_and_seed_are_applied():
    files = sorted(p.name for p in (REPO / "migrations").glob("[0-9][0-9][0-9]_*.sql"))
    applied = compose(
        "exec", "-T", "postgres", "psql", "-U", "app", "-Atc", "SELECT name FROM schema_migrations ORDER BY version"
    ).split()
    assert applied == files
    visitors_without_counters = compose(
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "app",
        "-Atc",
        "SELECT count(*) FROM app_user u WHERE u.role = 'user' AND (NOT EXISTS (SELECT FROM membership m "
        "WHERE m.member_id = u.id) OR NOT EXISTS (SELECT FROM club_pass p WHERE p.member_id = u.id))",
    ).strip()
    assert visitors_without_counters == "0"


def test_kafka_topics_exist_and_the_broker_alias_works():
    topics = set(
        compose(
            "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "broker:9092", "--list"
        ).split()
    )
    assert {"domain-events", "domain-events.dlq", "notifications", "seat-events", "entries"} <= topics


@pytest.mark.parametrize("path", ["/v1/ws", "/v1/sse"])
def test_gateway_routes_answer_quickly_with_a_request_id(path):
    # With the profile rt down nginx answers 502 itself; with it up a gateway answers.
    wait_for_200("http://localhost:8080/health")
    started = time.monotonic()
    _, headers, _ = get(f"http://localhost:8080{path}")
    assert time.monotonic() - started < 2.5
    assert headers.get("x-request-id")
