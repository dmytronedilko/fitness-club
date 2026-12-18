"""DPC labs 4 and 5 on the running stand: the Spark report and the stream panel (profiles spark and stream).

`make verify-stack` brings the profiles up after the Ray tests. The data set `small` (120 000 visits) must exist in the
volume `data`; the first test creates it with the generator of the course kit if it does not.
"""

import asyncio
import json
import os
import subprocess
import time
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest
from aiokafka import AIOKafkaProducer
from conftest import REPO

pytestmark = [pytest.mark.stack, pytest.mark.analytics]

API = os.environ.get("DPC_URL", "http://localhost:8000")
AUTH = {"Authorization": f"Bearer {os.environ.get('API_TOKEN', 'dev-token')}"}
DB = os.environ.get("STACK_DATABASE_URL", "postgresql://app:app@localhost:5432/app")
KAFKA = os.environ.get("STACK_KAFKA", "localhost:9094")
GENERATE = (
    "test -d /data/small/history || (cd /generator && python generate_history.py /spec/history.json --out /data/small "
    "--extend /spec/club_columns.py --rows 120000 --jobs 2)"
)


@pytest.fixture(scope="module")
def http():
    with httpx.Client(base_url=API, headers=AUTH, timeout=60) as client:
        yield client


@pytest.fixture(scope="module", autouse=True)
def small_data_set():
    subprocess.run(
        ["docker", "compose", "--profile", "spark", "exec", "-T", "spark-runner", "sh", "-c", GENERATE],
        cwd=REPO, check=True, capture_output=True, timeout=300,
    )  # fmt: skip


def wait_for(condition, seconds: float, message: str):
    deadline = time.monotonic() + seconds
    while True:
        value = condition()
        if value:
            return value
        assert time.monotonic() < deadline, message
        time.sleep(1)


def test_the_report_of_spark_equals_the_reference_by_keys(http):
    accepted = http.post("/v1/reports/main/refresh", json={"dataset": "small"})
    assert accepted.status_code == 202
    run = accepted.json()["job"]["run"]
    assert accepted.headers["location"] == "/v1/reports/main"
    # a second report while one is running is refused, not queued
    again = http.post("/v1/reports/main/refresh", json={"dataset": "small"})
    assert again.status_code == 409 and again.headers["content-type"].startswith("application/problem+json")

    def finished():
        body = http.get("/v1/reports/main").json()
        return body if body["job"].get("run") == run and body["job"]["state"] in {"done", "failed"} else None

    body = wait_for(finished, 180, "the report did not finish in 3 minutes")
    assert body["job"]["state"] == "done"
    reference = http.get("/v1/reports/main/reference", params={"dataset": "small"}).json()["rows"]
    key = lambda r: (r["trainer_id"], r["hour"])  # noqa: E731
    mine, theirs = {key(r): r for r in body["rows"]}, {key(r): r for r in reference}
    assert len(mine) == len(body["rows"]) == len(theirs) == len(reference) >= 1000
    assert mine.keys() == theirs.keys()
    for k, row in theirs.items():  # counters and sums exactly, the average within a tolerance
        assert (mine[k]["visits"], mine[k]["total_minutes"]) == (row["visits"], row["total_minutes"]), k
        assert mine[k]["avg_minutes"] == pytest.approx(row["avg_minutes"], abs=1e-9)
    assert sum(r["visits"] for r in body["rows"]) == 120_000


def test_an_unknown_data_set_is_a_problem_not_a_job(http):
    response = http.post("/v1/reports/main/refresh", json={"dataset": "no-such-set"})
    assert response.status_code == 404 and response.json()["type"].endswith("dataset-not-found")
    assert http.post("/v1/reports/main/refresh", json={"dataset": "small", "script": "x.py"}).status_code == 422


def test_the_report_needs_the_token(http):
    assert httpx.get(f"{API}/v1/reports/main").status_code == 401
    assert httpx.get(f"{API}/v1/panel").status_code == 401


async def send(topic: str, events: list[dict]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA)
    await producer.start()
    try:
        for event in events:
            await producer.send_and_wait(topic, json.dumps(event).encode(), key=event["club_id"].encode())
    finally:
        await producer.stop()


def test_the_stream_panel_equals_the_batch_panel_and_shows_only_finalized_windows(http):
    club = f"x-pan-{uuid.uuid4().hex[:8]}"
    try:
        known = http.get("/v1/panel/batch", params={"topic": "entries"}).json()
        newest = datetime.fromisoformat(known["watermark"]) + timedelta(minutes=5) if known["watermark"] else None
        start = max(datetime.now(UTC), newest or datetime.now(UTC))
        base = start.replace(minute=start.minute // 15 * 15, second=0, microsecond=0) + timedelta(minutes=15)

        def at(minutes: float) -> str:
            return (base + timedelta(minutes=minutes)).isoformat(timespec="milliseconds").replace("+00:00", "Z")

        def event(name: str, direction: str, minutes: float) -> dict:
            return {"event_id": f"{club}-{name}", "member_id": "x-m", "club_id": club, "direction": direction,
                    "event_time": at(minutes)}  # fmt: skip

        events = [
            event("a", "in", 1), event("b", "in", 2), event("b", "in", 2),  # the same id twice: counted once
            event("c", "out", 14.999),  # the last millisecond of the first window
            event("d", "in", 15),  # exactly on the edge: the second window
            event("e", "out", 20),
        ]  # fmt: skip
        asyncio.run(send("entries", events))
        # no tick yet: the watermark stays below the end of the second window, so at most the first one is shown
        asyncio.run(send("entries", [{"event_id": f"{club}-tick", "member_id": "tick", "club_id": "tick",
                                      "direction": "tick", "event_time": at(60)}]))  # fmt: skip

        def windows():
            found = http.get("/v1/panel", params={"club_id": club}).json()["windows"]
            return found if len(found) >= 2 else None

        stream = wait_for(windows, 300, "the stream job did not write both windows (is the profile `stream` up?)")
        batch = http.get("/v1/panel/batch", params={"club_id": club}).json()["windows"]
        view = lambda ws: [(w["window_start"], w["in"], w["out"]) for w in ws]  # noqa: E731
        assert view(stream) == view(batch) == [(at(0), 2, 1), (at(15), 1, 1)]
        assert [w["window_end"] for w in stream] == [at(15), at(30)]
    finally:
        with psycopg.connect(DB, autocommit=True) as conn:
            conn.execute("DELETE FROM panel_window WHERE club_id = %s", (club,))
