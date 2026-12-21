"""DPC lab 1 on the running stand: the compute process over HTTP and PostgreSQL from Compose.

Every test makes its own club and members (ids start with `t-`) and removes them afterwards.
The stand must run with the default settings (QUEUE_CAPACITY=50, WORKERS=4, RESOURCE_MODE=locked).
"""

import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import httpx
import psycopg
import pytest

pytestmark = pytest.mark.stack

API = os.environ.get("DPC_URL", "http://localhost:8000")
AUTH = {"Authorization": f"Bearer {os.environ.get('API_TOKEN', 'dev-token')}"}
DB = os.environ.get("STACK_DATABASE_URL", "postgresql://app:app@localhost:5432/app")
FINAL = {"done", "rejected", "failed"}


class Stand:
    def __init__(self) -> None:
        self.db = psycopg.connect(DB, autocommit=True)
        # no kept-alive connections: 40 test threads share this client, and a reused idle one can be closed under them
        self.http = httpx.Client(
            base_url=API, headers=AUTH, timeout=30, limits=httpx.Limits(max_keepalive_connections=0)
        )
        self.tag = f"t-{uuid.uuid4().hex[:10]}"
        self.n = 0
        self.accepted: list[str] = []

    def _id(self, kind: str) -> str:
        self.n += 1
        return f"{self.tag}-{kind}{self.n}"

    def club(self, capacity: int = 5) -> str:
        club_id = self._id("club")
        self.db.execute("INSERT INTO club VALUES (%s, 'Тестовий', 'Europe/Kyiv')", (club_id,))
        self.db.execute("INSERT INTO club_load (club_id, capacity) VALUES (%s, %s)", (club_id, capacity))
        return club_id

    def member(self, visits: int = 5) -> str:
        member_id = self._id("u")
        self.db.execute("INSERT INTO app_user VALUES (%s, %s, 'Test', '-', 'user')", (member_id, member_id))
        self.db.execute("INSERT INTO club_pass VALUES (%s, %s)", (member_id, visits))
        return member_id

    def visits_left(self, member_id: str) -> int:
        return self.db.execute("SELECT entries_left FROM club_pass WHERE member_id = %s", (member_id,)).fetchone()[0]

    def post(self, club_id: str, member_id: str, direction: str = "in", entry_id: str | None = None) -> httpx.Response:
        entry_id = entry_id or f"{self.tag}-e-{uuid.uuid4().hex}"
        body = {
            "entry_id": entry_id,
            "member_id": member_id,
            "club_id": club_id,
            "direction": direction,
            "event_time": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        }
        response = self.http.post("/v1/entries", json=body)
        if response.status_code == 202:
            self.accepted.append(entry_id)
        return response

    def final(self, response: httpx.Response, timeout: float = 30) -> dict:
        assert response.status_code == 202, response.text
        deadline = time.monotonic() + timeout
        while True:
            body = self.http.get(response.headers["location"]).json()
            if body["state"] in FINAL:
                return body
            assert time.monotonic() < deadline, f"still {body['state']} after {timeout} s"
            time.sleep(0.05)

    def wait_settled(self, timeout: float = 90) -> None:
        deadline = time.monotonic() + timeout
        while True:
            (left,) = self.db.execute(
                "SELECT count(*) FROM entry_request WHERE entry_id LIKE %s AND state IN ('queued', 'processing')",
                (self.tag + "-%",),
            ).fetchone()
            if not left:
                return
            assert time.monotonic() < deadline, f"{left} accepted requests never reached a final state"
            time.sleep(0.2)

    def close(self) -> None:
        like = self.tag + "-%"
        try:
            self.wait_settled()
        finally:
            self.db.execute("DELETE FROM entry_idempotency WHERE entry_id LIKE %s", (like,))
            self.db.execute("DELETE FROM entry_effect WHERE entry_id LIKE %s", (like,))
            self.db.execute("DELETE FROM visit_ledger WHERE club_id LIKE %s", (like,))
            self.db.execute("DELETE FROM entry_request WHERE club_id LIKE %s", (like,))
            self.db.execute("DELETE FROM club_load WHERE club_id LIKE %s", (like,))
            self.db.execute("DELETE FROM club WHERE id LIKE %s", (like,))
            self.db.execute("DELETE FROM club_pass WHERE member_id LIKE %s", (like,))
            self.db.execute("DELETE FROM app_user WHERE id LIKE %s", (like,))
            self.db.close()
            self.http.close()


@pytest.fixture
def stand():
    s = Stand()
    yield s
    s.close()


def assert_problem(response: httpx.Response, status: int, slug: str) -> None:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == "application/problem+json"
    assert response.json()["type"].endswith("/" + slug)


# --- О1.1 accepting a request


def test_a_pass_is_accepted_before_it_is_processed_and_ends_as_done(stand):
    club, member = stand.club(), stand.member(visits=3)
    response = stand.post(club, member)
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["state"] == "queued"
    assert response.headers["location"] == f"/v1/entries/{body['id']}"
    # the slow check alone takes 100 ms, so right after the 202 the request cannot be finished
    assert stand.http.get(response.headers["location"]).json()["state"] in {"queued", "processing"}
    assert stand.final(response)["state"] == "done"
    assert stand.visits_left(member) == 2


def test_leaving_lowers_the_occupancy_and_takes_no_visit(stand):
    club, member = stand.club(), stand.member(visits=3)
    stand.final(stand.post(club, member))
    assert stand.final(stand.post(club, member, "out"))["state"] == "done"
    assert stand.visits_left(member) == 2
    load = stand.http.get(f"/v1/club-load/{club}").json()
    assert load == {"club_id": club, "capacity": 5, "inside": 0, "admitted": 1, "left": 1, "invariant_ok": True}


@pytest.mark.parametrize(("visits", "direction", "reason"), [(0, "in", "no-visits-left"), (3, "out", "club-empty")])
def test_a_refusal_by_a_rule_is_rejected_with_its_reason(stand, visits, direction, reason):
    body = stand.final(stand.post(stand.club(), stand.member(visits), direction))
    assert (body["state"], body["reason"]) == ("rejected", reason)


def test_an_unknown_member_is_rejected(stand):
    body = stand.final(stand.post(stand.club(), "nobody"))
    assert (body["state"], body["reason"]) == ("rejected", "unknown-member")


def test_a_full_club_rejects_and_takes_no_visit(stand):
    club = stand.club(capacity=1)
    assert stand.final(stand.post(club, stand.member()))["state"] == "done"
    second = stand.member(visits=4)
    body = stand.final(stand.post(club, second))
    assert (body["state"], body["reason"]) == ("rejected", "club-full")
    assert stand.visits_left(second) == 4


def test_a_repeated_entry_id_is_a_409(stand):
    club, member = stand.club(), stand.member()
    first = stand.post(club, member)
    assert_problem(stand.post(club, member, entry_id=first.json()["id"]), 409, "duplicate-entry")


def test_an_unknown_club_is_a_422_and_frees_its_place_in_the_queue(stand):
    member = stand.member()
    for _ in range(60):  # more than QUEUE_CAPACITY: a leaked reservation would turn into a 429
        assert_problem(stand.post("no-such-club", member), 422, "unknown-club")


def test_without_the_token_nothing_is_served():
    assert_problem(httpx.get(f"{API}/v1/club-load/club-center"), 401, "unauthorized")
    assert_problem(httpx.post(f"{API}/v1/entries", json={}), 401, "unauthorized")


@pytest.mark.parametrize("path", ["/v1/entries/no-such-entry", "/v1/club-load/no-such-club", "/v1/entries/%00"])
def test_unknown_ids_are_404(stand, path):
    assert stand.http.get(path).status_code == 404


# --- О1.2 the bounded queue


def test_a_full_queue_answers_429_at_once_and_stores_nothing(stand):
    club, member = stand.club(capacity=500), stand.member(visits=500)
    with ThreadPoolExecutor(max_workers=40) as pool:
        responses = list(pool.map(lambda _: stand.post(club, member), range(300)))
    statuses = [r.status_code for r in responses]
    assert set(statuses) == {202, 429}, statuses
    refused = next(r for r in responses if r.status_code == 429)
    assert_problem(refused, 429, "queue-full")
    assert int(refused.headers["retry-after"]) >= 1

    stand.wait_settled()
    states = dict(
        stand.db.execute(
            "SELECT state, count(*) FROM entry_request WHERE club_id = %s GROUP BY state", (club,)
        ).fetchall()
    )
    assert states == {"done": statuses.count(202)}


# --- О1.3 the pool


def test_exactly_the_configured_number_of_workers_is_alive():
    assert httpx.get(f"{API}/metrics").json()["workers"] == 4


def test_never_more_requests_in_processing_than_workers(stand):
    club, member = stand.club(capacity=100), stand.member(visits=100)
    for _ in range(30):
        assert stand.post(club, member).status_code == 202
    peak = 0
    for _ in range(12):
        peak = max(peak, httpx.get(f"{API}/metrics").json()["in_flight"])
        time.sleep(0.1)
    assert 2 <= peak <= 4


# --- О1.4 the shared resource


def test_concurrent_entries_do_not_exceed_the_capacity(stand):
    club = stand.club(capacity=7)
    members = [stand.member(visits=1) for _ in range(45)]
    with ThreadPoolExecutor(max_workers=15) as pool:
        responses = list(pool.map(lambda m: stand.post(club, m), members))
    assert [r.status_code for r in responses] == [202] * 45
    stand.wait_settled()

    load = stand.http.get(f"/v1/club-load/{club}").json()
    assert (load["inside"], load["admitted"], load["invariant_ok"]) == (7, 7, True)
    reasons = dict(
        stand.db.execute(
            "SELECT coalesce(reason, state), count(*) FROM entry_request WHERE club_id = %s GROUP BY 1", (club,)
        ).fetchall()
    )
    assert reasons == {"done": 7, "club-full": 38}


def test_the_database_refuses_an_overfull_club_even_without_the_code(stand):
    club = stand.club(capacity=1)
    with pytest.raises(psycopg.errors.CheckViolation):
        stand.db.execute("UPDATE club_load SET inside = 2 WHERE club_id = %s", (club,))


# --- О1.5 marks and metrics


def test_the_delivery_mark_is_taken_by_the_first_read_of_the_result(stand):
    response = stand.post(stand.club(), stand.member())
    stand.wait_settled()
    time.sleep(0.7)  # nobody reads the result for a while
    first = stand.http.get(response.headers["location"]).json()["timings"]
    again = stand.http.get(response.headers["location"]).json()["timings"]
    assert first == again
    assert first["queue_wait_ms"] >= 0
    assert first["processing_ms"] >= 100
    assert first["total_ms"] == pytest.approx(first["queue_wait_ms"] + first["processing_ms"], abs=0.01)
    assert first["delivery_wait_ms"] >= 400


def test_metrics_name_the_intervals_and_count_the_queue(stand):
    stand.final(stand.post(stand.club(), stand.member(visits=0)))
    metrics = httpx.get(f"{API}/metrics").json()
    for name in ("queue_length", "in_flight", "rejected", "refused"):
        assert isinstance(metrics[name], int), name
    assert metrics["rejected"] >= 1
    percentiles = metrics["entries"]["latency_ms"]
    assert "most recent" in percentiles["sample"]
    for interval in ("queue_wait", "processing", "total", "delivery_wait"):
        assert percentiles[interval]["interval"]
        assert {"p50", "p95", "p99", "count"} <= set(percentiles[interval])
    text = httpx.get(f"{API}/metrics/prom").text
    assert "queue_length " in text
    assert text.count("\nin_flight ") == 1


def test_a_restart_fails_only_the_requests_of_its_own_instance(stand, monkeypatch):
    """Two replicas keep their queues in memory: a restart of one must not fail the requests of the other."""
    import asyncio

    from fitclub.compute import app as compute_app
    from fitclub.platform import config, db

    monkeypatch.setattr(config, "DATABASE_URL", DB)  # the unit-test environment points the application at no database
    club, member = stand.club(), stand.member()
    owners = {"own": config.INSTANCE, "other": f"{stand.tag}-other-instance", "legacy": None}
    for name, owner in owners.items():
        stand.db.execute(
            "INSERT INTO entry_request (entry_id, member_id, club_id, direction, event_time, accepted_by) "
            "VALUES (%s, %s, %s, 'in', now(), %s)",
            (f"{stand.tag}-{name}", member, club, owner),
        )

    async def restart() -> None:
        await db.open_pool(size=2, min_size=1)
        try:
            await compute_app.fail_interrupted()
        finally:
            await db.close_pool()

    asyncio.run(restart())
    states = {
        name: stand.db.execute(
            "SELECT state FROM entry_request WHERE entry_id = %s", (f"{stand.tag}-{name}",)
        ).fetchone()[0]
        for name in owners
    }
    assert states == {"own": "failed", "other": "queued", "legacy": "failed"}
    stand.db.execute(
        "UPDATE entry_request SET state = 'failed', reason = 'test', finished_at = now() WHERE entry_id LIKE %s",
        (stand.tag + "-%",),
    )
