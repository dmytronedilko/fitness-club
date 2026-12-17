"""Shared helpers of the DPC lab 1 experiments: the stand, throw-away data, load and CSV output.

Every experiment restarts the service `compute` with its own settings, works only with clubs and
members whose ids start with `x-`, removes them at the end and puts the service back on defaults.
"""

import asyncio
import csv
import json
import os
import platform
import subprocess
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import httpx
import psycopg

REPO = Path(__file__).resolve().parents[2]
RESULTS = REPO / "results" / "dpc-lab1"
API = os.environ.get("DPC_URL", "http://localhost:8000")
AUTH = {"Authorization": f"Bearer {os.environ.get('API_TOKEN', 'dev-token')}"}
DB = os.environ.get("STACK_DATABASE_URL", "postgresql://app:app@localhost:5432/app")
CONTAINER = "fitclub-compute-1"

DEFAULTS = {
    "QUEUE_CAPACITY": "50",
    "WORKERS": "4",
    "RESOURCE_MODE": "locked",
    "WORKER_MODEL": "threads",
    "SLOW_MIN_MS": "100",
    "SLOW_MAX_MS": "400",
    "RACE_WINDOW_MS": "20",
    "EXECUTION": "local",  # lab 3 experiments start compute with EXECUTION=ray
    "IN_FLIGHT_LIMIT": "8",
    "RECEIVER_DELAY_MS": "0",
    "RAY_MODE": "tasks",
    "RAY_ACTORS": "0",
}


def sh(*args: str, env: dict[str, str] | None = None) -> str:
    done = subprocess.run(
        args, cwd=REPO, env={**os.environ, **(env or {})}, capture_output=True, text=True, timeout=240
    )
    if done.returncode:
        raise RuntimeError(f"{' '.join(args)}\n{done.stdout}{done.stderr}")
    return done.stdout


def restart(**settings: object) -> dict[str, str]:
    """Recreate `compute` with the defaults plus the given settings and wait until it answers."""
    env = {**DEFAULTS, **{key: str(value) for key, value in settings.items()}}
    sh("docker", "compose", "--profile", "core", "up", "-d", "--no-deps", "--force-recreate", "compute", env=env)
    expected = int(env["IN_FLIGHT_LIMIT"] if env["EXECUTION"] == "ray" else env["WORKERS"])
    deadline = time.monotonic() + 120
    while True:
        try:
            if httpx.get(f"{API}/metrics", timeout=2).json()["workers"] == expected:
                return env
        except httpx.HTTPError, KeyError, ValueError:
            pass
        if time.monotonic() > deadline:
            raise RuntimeError("compute did not come up")
        time.sleep(0.5)


def environment() -> dict[str, object]:
    """Where the numbers were measured, including what else was running."""
    containers = sh("docker", "ps", "--format", "{{.Names}}").split()
    info = json.loads(sh("docker", "info", "--format", "{{json .}}"))
    return {
        "measured_at_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "host": f"{platform.system()} {platform.machine()}, {os.cpu_count()} logical CPUs",
        "docker": f"Docker {info.get('ServerVersion')}, VM with {info.get('NCPU')} CPUs, "
        f"{info.get('MemTotal', 0) / 2**30:.1f} GiB",
        "host_load_average": [round(x, 1) for x in os.getloadavg()],
        "other_running_containers": sum(not name.startswith("fitclub-") for name in containers),
    }


class Data:
    """Throw-away clubs and members in the database of the stand."""

    def __init__(self) -> None:
        self.db = psycopg.connect(DB, autocommit=True)
        self.tag = f"x-{uuid.uuid4().hex[:8]}"
        self.n = 0

    def club(self, capacity: int, guarded: bool = True) -> str:
        self.n += 1
        club_id = f"{self.tag}-club{self.n}"
        self.db.execute("INSERT INTO club VALUES (%s, 'Дослід', 'Europe/Kyiv')", (club_id,))
        self.db.execute(
            "INSERT INTO club_load (club_id, capacity, guarded) VALUES (%s, %s, %s)", (club_id, capacity, guarded)
        )
        return club_id

    def members(self, count: int, visits: int) -> list[str]:
        self.n += 1
        ids = [f"{self.tag}-u{self.n}-{i}" for i in range(count)]
        with self.db.cursor() as cur:
            cur.executemany("INSERT INTO app_user VALUES (%s, %s, 'Дослід', '-', 'user')", [(i, i) for i in ids])
            cur.executemany("INSERT INTO club_pass VALUES (%s, %s)", [(i, visits) for i in ids])
        return ids

    def states(self, club_id: str | None = None) -> Counter[str]:
        like = club_id or self.tag + "-%"
        rows = self.db.execute(
            "SELECT state, count(*) FROM entry_request WHERE club_id LIKE %s GROUP BY state", (like,)
        ).fetchall()
        return Counter(dict(rows))

    def wait_settled(self, timeout: float = 240) -> float:
        started = time.monotonic()
        while True:
            states = self.states()
            if not states["queued"] and not states["processing"]:
                return time.monotonic() - started
            if time.monotonic() - started > timeout:
                raise RuntimeError(f"requests did not reach a final state: {dict(states)}")
            time.sleep(0.2)

    def close(self) -> None:
        like = self.tag + "-%"
        for statement in (
            "DELETE FROM entry_idempotency WHERE entry_id IN (SELECT entry_id FROM entry_request WHERE club_id LIKE %s)",
            "DELETE FROM entry_effect WHERE entry_id IN (SELECT entry_id FROM entry_request WHERE club_id LIKE %s)",
            "DELETE FROM visit_ledger WHERE club_id LIKE %s",
            "DELETE FROM entry_request WHERE club_id LIKE %s",
            "DELETE FROM club_load WHERE club_id LIKE %s",
            "DELETE FROM club WHERE id LIKE %s",
            "DELETE FROM club_pass WHERE member_id LIKE %s",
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
        # a fresh process has nothing in flight, so the rows can be removed safely
        restart()
        data.close()


def body(club_id: str, member_id: str, direction: str = "in") -> dict[str, str]:
    now = datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return {
        "entry_id": f"x-{uuid.uuid4().hex}",
        "member_id": member_id,
        "club_id": club_id,
        "direction": direction,
        "event_time": now,
    }


def post_all(club_id: str, members: list[str], concurrency: int) -> tuple[Counter[int], list[str]]:
    """Send one entry per member, `concurrency` at a time. Returns the statuses and the accepted ids."""

    async def run() -> tuple[Counter[int], list[str]]:
        statuses: Counter[int] = Counter()
        accepted: list[str] = []
        pending = iter(members)
        async with httpx.AsyncClient(base_url=API, headers=AUTH, timeout=60) as client:

            async def worker() -> None:
                for member in pending:
                    payload = body(club_id, member)
                    response = await client.post("/v1/entries", json=payload)
                    statuses[response.status_code] += 1
                    if response.status_code == 202:
                        accepted.append(payload["entry_id"])

            await asyncio.gather(*(worker() for _ in range(concurrency)))
        return statuses, accepted

    return asyncio.run(run())


def write_csv(path: Path, rows: list[dict[str, object]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    position = (len(ordered) - 1) * q / 100
    low = int(position)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)
