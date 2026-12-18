"""Shared helpers of the DPC lab 6 experiments: the allocator stand (profiles core and coord), scenes with a queue,
the history of the resource and the pause of a coordinator.

The stand must run with SEAT_ALLOCATOR=dpc (`make seats-up` of the README, or `SEAT_ALLOCATOR=dpc docker compose
--profile core --profile coord up -d`). Every experiment works with classes and users of its own (`x6-` prefix),
removes them and their rows of the seat tables at the end and puts the coordinators back on defaults.
"""

import hashlib
import json
import os
import secrets
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dpc_lab1.common import API, AUTH, DB, REPO, environment, percentile, write_csv, write_json  # noqa: E402

__all__ = [
    "API", "AUTH", "REPO", "RESULTS", "Scene", "Stand", "check_history", "compose", "connect", "coordinator",
    "environment", "experiment", "history", "last_seq", "percentile", "set_coordinators", "wait_for", "write_csv",
    "write_json",
]  # fmt: skip

RESULTS = REPO / "results" / "dpc-lab6"
WEB = os.environ.get("WEB_URL", "http://localhost:8080")
ETCD = os.environ.get("ETCD_URL", "http://localhost:2379")
PROFILES = ["--profile", "core", "--profile", "coord"]
COORDINATORS = ["coordinator-a", "coordinator-b"]


def compose(*args: str, check: bool = True, env: dict[str, str] | None = None, timeout: int = 180) -> str:
    done = subprocess.run(
        ["docker", "compose", *PROFILES, *args],
        cwd=REPO, env={**os.environ, **(env or {})}, capture_output=True, text=True, timeout=timeout,
    )  # fmt: skip
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(args)}\n{done.stdout}{done.stderr}")
    return done.stdout + done.stderr


def connect() -> psycopg.Connection:
    return psycopg.connect(DB, autocommit=True, row_factory=dict_row)


def coordinator() -> dict[str, Any]:
    return httpx.get(f"{API}/v1/coordinator", headers=AUTH, timeout=5).json()


def history(after: int = 0) -> list[dict[str, Any]]:
    return httpx.get(f"{API}/v1/history", params={"after": after, "limit": 1000}, headers=AUTH, timeout=10).json()[
        "items"
    ]


def check_history(after: int) -> dict[str, Any]:
    return httpx.get(f"{API}/v1/history/check", params={"after": after}, headers=AUTH, timeout=10).json()


def wait_for(condition: Callable[[], Any], seconds: float = 30, what: str = "the condition", every: float = 0.1) -> Any:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if value := condition():
            return value
        time.sleep(every)
    raise TimeoutError(f"not reached in {seconds} s: {what}")


def set_coordinators(**env: str) -> None:
    """Recreate both coordinators with the given settings (empty: the defaults) and wait for an owner."""
    compose("up", "-d", "--no-deps", "--force-recreate", *COORDINATORS, env=env)
    wait_for(lambda: coordinator()["owner"], 40, "an owner of the role")


def last_seq() -> int:
    with connect() as conn:
        return conn.execute("SELECT COALESCE(max(seq), 0) AS s FROM seat_history").fetchone()["s"]


class Stand:
    """Users, classes and sessions of an experiment: created through the database, cleaned at the end."""

    def __init__(self) -> None:
        self.db = connect()
        self.tag = f"x6-{uuid.uuid4().hex[:8]}"
        self.n = 0
        self.sessions: dict[str, str] = {}

    def _id(self, kind: str) -> str:
        self.n += 1
        return f"{self.tag}-{kind}{self.n}"

    def user(self) -> str:
        user_id = self._id("u")
        self.db.execute("INSERT INTO app_user VALUES (%s, %s, 'Test', '-', 'user')", (user_id, user_id))
        token = self.sessions[user_id] = secrets.token_urlsafe(32)
        self.db.execute(
            "INSERT INTO session (token_hash, user_id, expires_at) VALUES (%s, %s, now() + interval '1 hour')",
            (hashlib.sha256(token.encode()).hexdigest(), user_id),
        )
        self.db.execute(
            "INSERT INTO membership VALUES (%s, 5, %s)", (user_id, datetime.now(UTC).date() + timedelta(days=365))
        )
        return user_id

    def gym_class(self, guarded: bool = True) -> str:
        class_id = self._id("c")
        self.db.execute(
            """INSERT INTO gym_class (id, club_id, trainer_id, title, starts_at, duration_min, capacity, price_kopecks,
                                      guarded)
               VALUES (%s, 'club-center', 'u-trainer1', 'Тестове', %s, 60, 1, 25000, %s)""",
            (class_id, datetime.now(UTC) + timedelta(days=3), guarded),
        )
        return class_id

    def headers(self, user: str) -> dict[str, str]:
        return {"Cookie": f"session={self.sessions[user]}"}

    def close(self) -> None:
        like = self.tag + "-%"
        for table, column in [
            ("seat_history", "class_id"), ("seat_assignment", "class_id"),
            ("notifications", "user_id"), ("operations", "user_id"), ("idempotency_key", "user_id"),
        ]:  # fmt: skip
            self.db.execute(f"DELETE FROM {table} WHERE {column} LIKE %s", (like,))  # noqa: S608 - fixed names
        self.db.execute(
            "DELETE FROM applied_assignment WHERE enrollment_id IN (SELECT id FROM enrollment WHERE class_id LIKE %s)",
            (like,),
        )
        self.db.execute(
            "DELETE FROM processed_messages WHERE event_id IN (SELECT id FROM outbox WHERE entity_id LIKE %s "
            "OR envelope #>> '{data,class_id}' LIKE %s)", (like, like),
        )  # fmt: skip
        self.db.execute(
            "DELETE FROM outbox WHERE entity_id LIKE %s OR envelope #>> '{data,user_id}' LIKE %s "
            "OR envelope #>> '{data,class_id}' LIKE %s", (like, like, like),
        )  # fmt: skip
        self.db.execute("DELETE FROM enrollment WHERE user_id LIKE %s", (like,))
        self.db.execute("DELETE FROM gym_class WHERE id LIKE %s", (like,))
        self.db.execute("DELETE FROM membership WHERE member_id LIKE %s", (like,))
        self.db.execute("DELETE FROM session WHERE user_id LIKE %s", (like,))
        self.db.execute("DELETE FROM app_user WHERE id LIKE %s", (like,))
        self.db.close()


class Scene:
    """A class of one seat: the holder is enrolled, `waiting` people stand in the queue in order."""

    def __init__(self, stand: Stand, waiting: int = 1, guarded: bool = True) -> None:
        self.stand, self.class_id = stand, stand.gym_class(guarded)
        self.holder = stand.user()
        self.holder_enrollment = self._enroll(self.holder, None)["id"]
        self.queue = [(u, self._enroll(u, "waitlist")["id"]) for u in (stand.user() for _ in range(waiting))]

    def _enroll(self, user: str, on_full: str | None) -> dict[str, Any]:
        headers = {**self.stand.headers(user), "Idempotency-Key": str(uuid.uuid4())}
        body = {"class_id": self.class_id} | ({"on_full": on_full} if on_full else {})
        response = httpx.post(f"{WEB}/v1/enrollments", json=body, headers=headers, timeout=15)
        response.raise_for_status()
        return response.json()

    def cancel(self) -> float:
        """Cancel the seat of the holder; returns the monotonic moment the answer came."""
        response = httpx.post(
            f"{WEB}/v1/enrollments/{self.holder_enrollment}/cancel", headers=self.stand.headers(self.holder), timeout=15
        )
        response.raise_for_status()
        return time.monotonic()

    def status(self, number: int) -> str:
        row = self.stand.db.execute("SELECT status FROM enrollment WHERE id = %s", (self.queue[number][1],)).fetchone()
        return row["status"]

    def assignments(self) -> list[dict[str, Any]]:
        return self.stand.db.execute(
            "SELECT * FROM seat_assignment WHERE class_id = %s ORDER BY created_at", (self.class_id,)
        ).fetchall()

    def release_id(self) -> str:
        return self.stand.db.execute(
            "SELECT id FROM outbox WHERE entity_id = %s AND type = 'seat.released'", (self.holder_enrollment,)
        ).fetchone()["id"]

    def offered(self) -> list[int]:
        return [n for n in range(len(self.queue)) if self.status(n) == "offered"]


@contextmanager
def experiment(name: str) -> Iterator[tuple[Path, dict[str, Any]]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    health = httpx.get(f"{API}/v1/coordinator", headers=AUTH, timeout=5)
    if health.status_code != 200 or not health.json()["owner"]:
        raise SystemExit(
            "start the stand: SEAT_ALLOCATOR=dpc docker compose --profile core --profile coord up -d --build"
        )
    yield out, environment()


def dump(rows: Any) -> str:
    return json.dumps(rows, ensure_ascii=False, default=str)
