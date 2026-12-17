"""Shared helpers of the Web lab 2 experiments: the two instances and throw-away data.

Every experiment works only with users and classes whose ids start with `x-` and removes them at
the end. An experiment that changes settings recreates app-a and app-b and puts them back.
"""

import asyncio
import hashlib
import secrets
import sys
import time
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dpc_lab1.common import environment, percentile, sh, write_csv, write_json  # noqa: E402

__all__ = [
    "APP_A", "APP_B", "DB", "REPO", "Data", "auth", "environment", "experiment", "percentile", "restart",
    "send_all", "sh", "wait_ready", "write_csv", "write_json",
]  # fmt: skip

REPO = Path(__file__).resolve().parents[2]
RESULTS = REPO / "results" / "web-lab2"
APP_A, APP_B = "http://localhost:8001", "http://localhost:8002"
DB = "postgresql://app:app@localhost:5432/app"

# user id -> token of the session made for that user (since lab 3 the API accepts nothing else)
SESSIONS: dict[str, str] = {}


def auth(user: str) -> dict[str, str]:
    return {"Cookie": f"session={SESSIONS[user]}"}


DEFAULTS = {"INVARIANT_MODE": "protected", "STATEMENT_TIMEOUT_MS": "2000", "RACE_WINDOW_MS": "20", "POOL_MIN": "1"}


def wait_ready(*bases: str, timeout: float = 120) -> float:
    started = time.monotonic()
    for base in bases:
        while True:
            try:
                if httpx.get(f"{base}/ready", timeout=2).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            if time.monotonic() - started > timeout:
                raise RuntimeError(f"{base} did not become ready")
            time.sleep(0.3)
    return time.monotonic() - started


def restart(**settings: object) -> None:
    """Recreate app-a and app-b with the defaults plus the given settings and wait for both."""
    env = {**DEFAULTS, **{key: str(value) for key, value in settings.items()}}
    sh("docker", "compose", "--profile", "core", "up", "-d", "--no-deps", "--force-recreate", "app-a", "app-b", env=env)
    wait_ready(APP_A, APP_B)


class Data:
    """Throw-away users and classes in the database of the stand."""

    def __init__(self) -> None:
        self.db = psycopg.connect(DB, autocommit=True)
        self.tag = f"x-{uuid.uuid4().hex[:8]}"
        self.n = 0

    def users(self, count: int) -> list[str]:
        self.n += 1
        ids = [f"{self.tag}-u{self.n}-{i}" for i in range(count)]
        with self.db.cursor() as cur:
            cur.executemany("INSERT INTO app_user VALUES (%s, %s, 'Дослід', '-', 'user')", [(i, i) for i in ids])
            SESSIONS.update({i: secrets.token_urlsafe(32) for i in ids})
            cur.executemany(
                "INSERT INTO session (token_hash, user_id, expires_at) VALUES (%s, %s, now() + interval '6 hours')",
                [(hashlib.sha256(SESSIONS[i].encode()).hexdigest(), i) for i in ids],
            )
            cur.executemany(
                "INSERT INTO membership VALUES (%s, 10, %s)", [(i, datetime.now(UTC).date() + timedelta(365)) for i in ids]
            )
        return ids

    def gym_class(self, capacity: int, guarded: bool = True) -> str:
        self.n += 1
        class_id = f"{self.tag}-c{self.n}"
        self.db.execute(
            """INSERT INTO gym_class (id, club_id, trainer_id, title, starts_at, duration_min, capacity,
                                      price_kopecks, guarded)
               VALUES (%s, 'club-center', 'u-trainer1', 'Дослід', %s, 60, %s, 25000, %s)""",
            (class_id, datetime.now(UTC) + timedelta(days=3), capacity, guarded),
        )
        return class_id

    def counters(self, class_id: str) -> tuple[int, int, int]:
        """(gym_class.enrolled, gym_class.offered, rows in state enrolled), as committed."""
        return self.db.execute(
            """SELECT enrolled, offered,
                      (SELECT count(*) FROM enrollment WHERE class_id = %(c)s AND status = 'enrolled')
                 FROM gym_class WHERE id = %(c)s""",
            {"c": class_id},
        ).fetchone()

    def close(self) -> None:
        like = self.tag + "-%"
        for statement in (
            "DELETE FROM idempotency_key WHERE user_id LIKE %s",
            "DELETE FROM enrollment WHERE user_id LIKE %s",
            "DELETE FROM gym_class WHERE id LIKE %s",
            "DELETE FROM membership WHERE member_id LIKE %s",
            "DELETE FROM app_user WHERE id LIKE %s",
        ):
            self.db.execute(statement, (like,))
        self.db.close()


@contextmanager
def experiment(name: str) -> Iterator[tuple[Data, Path]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    data = Data()
    try:
        yield data, out
    finally:
        data.close()


def send_all(
    requests: Sequence[tuple[str, str, dict[str, str], dict[str, Any] | None]], concurrency: int
) -> list[dict[str, Any]]:
    """POST every (url, user, extra headers, body), `concurrency` at a time. One result per request."""

    async def run() -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        pending = iter(requests)
        limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
        async with httpx.AsyncClient(timeout=60, limits=limits) as client:

            async def worker() -> None:
                for url, user, headers, body in pending:
                    started = time.perf_counter()
                    response = await client.post(url, headers={**auth(user), **headers}, json=body)
                    elapsed = (time.perf_counter() - started) * 1000
                    content = response.json()
                    results.append(
                        {
                            "url": url,
                            "user": user,
                            "status": response.status_code,
                            "reason": content.get("type", "").rsplit("/", 1)[-1] or content.get("status", ""),
                            "ms": elapsed,
                            "retry_after": response.headers.get("retry-after", ""),
                        }
                    )

            await asyncio.gather(*(worker() for _ in range(concurrency)))
        return results

    return asyncio.run(run())
