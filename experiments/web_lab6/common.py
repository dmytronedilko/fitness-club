"""Shared helpers of the Web lab 6 experiments: the previous version of the server, a steady load with the counting
rule of O6.4, the schema steps (expand / contract and back), the flag file.

The previous version is built from the commit before paired enrollments (`PREVIOUS_REV`, default the last commit of
stage 10) as the image `fitclub:v0.4`; it is what "the old version" means in every experiment. Like in earlier labs an
experiment works only with users and classes whose ids start with `x-`, removes them at the end and puts app-a, app-b
(image `dev`) and the flag file back.
"""

import json
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))
from web_lab2.common import (  # noqa: E402  # noqa: E402
    APP_A,
    APP_B,
    DB,
    REPO,
    Data,
    auth,
    environment,
    percentile,
    sh,
    wait_ready,
    write_csv,
    write_json,
)

__all__ = [
    "APP_A", "APP_B", "DB", "REPO", "RESULTS", "WEB", "Data6", "Load", "auth", "compose", "contract", "environment",
    "expand_only", "experiment", "flag_file", "mark_flag", "migrate", "null_seats", "percentile", "previous_image",
    "psql", "recreate_apps", "schema_state", "sh", "wait_ready", "write_csv", "write_json",
]  # fmt: skip

WEB = "http://localhost:8080"
RESULTS = REPO / "results" / "web-lab6"
PREVIOUS_REV = os.environ.get("PREVIOUS_REV", "77f8fe4")
PREVIOUS_TAG = "v0.4"
FLAGS = REPO / "deploy" / "flags" / "flags.json"


def compose(
    *args: str, env: dict[str, str] | None = None, profiles: tuple[str, ...] = ("core",), timeout: int = 600
) -> str:
    cmd = ["docker", "compose", *[x for p in profiles for x in ("--profile", p)], *args]
    done = subprocess.run(
        cmd, cwd=REPO, env={**os.environ, **(env or {})}, capture_output=True, text=True, timeout=timeout
    )
    if done.returncode:
        raise RuntimeError(f"{' '.join(args)}\n{done.stdout}{done.stderr}")
    return done.stdout + done.stderr


def previous_image() -> str:
    """Build `fitclub:v0.4` from the previous revision unless it exists. Returns the revision."""
    have = (
        subprocess.run(["docker", "image", "inspect", f"fitclub:{PREVIOUS_TAG}"], capture_output=True).returncode == 0
    )
    if not have:
        with tempfile.TemporaryDirectory() as tmp:
            archive = subprocess.run(
                ["git", "archive", PREVIOUS_REV, "backend"], cwd=REPO, capture_output=True, check=True
            )
            subprocess.run(["tar", "-x", "-C", tmp], input=archive.stdout, check=True)
            subprocess.run(
                ["docker", "build", "-q", "-t", f"fitclub:{PREVIOUS_TAG}", f"{tmp}/backend"], check=True, timeout=900
            )
    return PREVIOUS_REV


def recreate_apps(tag: str, services: tuple[str, ...] = ("app-a", "app-b")) -> None:
    """Recreate the instances with the image of that tag, wait until they answer /ready, reload nginx."""
    compose("up", "-d", "--no-deps", "--force-recreate", "--no-build", *services, env={"APP_TAG": tag})
    wait_ready(*[{"app-a": APP_A, "app-b": APP_B}[s] for s in services])
    compose("exec", "-T", "nginx", "nginx", "-s", "reload")
    time.sleep(1)


def psql(sql: str) -> str:
    done = subprocess.run(
        [
            *("docker", "compose", "exec", "-T", "postgres", "psql", "-U", "app", "-d", "app"),
            *("-X", "-At", "-v", "ON_ERROR_STOP=1", "-c", sql),
        ],
        cwd=REPO, capture_output=True, text=True,
    )  # fmt: skip
    if done.returncode:
        raise RuntimeError(done.stderr.strip())
    return done.stdout.strip()


def schema_state() -> dict[str, Any]:
    nullable = psql(
        "SELECT is_nullable FROM information_schema.columns WHERE table_name='enrollment' AND column_name='seats'"
    )
    versions = psql("SELECT string_agg(version, ',' ORDER BY version) FROM schema_migrations WHERE version >= '013'")
    return {"seats_nullable": nullable, "migrations_from_013": versions, "rows_with_null_seats": null_seats()}


def null_seats() -> int:
    return int(psql("SELECT count(*) FROM enrollment WHERE seats IS NULL"))


def expand_only() -> None:
    """The step BACK from contract to expand (the rollback of 015): the constraints go, no data is changed."""
    psql(
        "ALTER TABLE enrollment ALTER COLUMN seats DROP NOT NULL; "
        "ALTER TABLE enrollment ALTER COLUMN seats DROP DEFAULT; "
        "CREATE INDEX IF NOT EXISTS enrollment_seats_unset ON enrollment (id) WHERE seats IS NULL; "
        "DELETE FROM schema_migrations WHERE version = '015'"
    )


def migrate() -> str:
    """Apply pending migrations (the backfill before 015 runs first, then 015 itself)."""
    return compose("run", "--rm", "--no-deps", "migrate")


def contract() -> str:
    return migrate()


def flag_file(state: str) -> None:
    """Write the flag file in place (`on` / `off`); flagd notices the change by itself."""
    data = json.loads(FLAGS.read_text(encoding="utf-8"))
    data["flags"]["paired-enrollment"]["defaultVariant"] = state
    with FLAGS.open("r+", encoding="utf-8") as handle:  # in place: the same inode, a bind mount sees it
        handle.seek(0)
        handle.truncate()
        handle.write(json.dumps(data, indent=2) + "\n")


def mark_flag() -> str:
    return json.loads(FLAGS.read_text(encoding="utf-8"))["flags"]["paired-enrollment"]["defaultVariant"]


class Data6(Data):
    """Throw-away data of lab 6 (users with 10 credits, big classes)."""

    def close(self) -> None:
        like = self.tag + "-%"
        for statement in (
            "DELETE FROM outbox WHERE envelope #>> '{data,user_id}' LIKE %s OR entity_id LIKE %s",
            "DELETE FROM notifications WHERE user_id LIKE %s",
        ):
            n = statement.count("%s")
            self.db.execute(statement, (like,) * n)
        super().close()


@contextmanager
def experiment(name: str) -> Iterator[tuple[Data6, Path, dict[str, Any]]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    data = Data6()
    try:
        yield data, out, environment()
    finally:
        data.close()


class Load:
    """A steady load through nginx with the counting rule of O6.4.

    One unit of work = read the list of classes, enroll in a class, cancel. Counting rule: a request is
      * ok            - 2xx;
      * expected      - 409, 422, 429: the domain says no, the server did what it should (counted separately);
      * technical     - everything else: 5xx, a refused or reset connection, a timeout.
    The acceptance limit is technical / (ok + expected + technical) <= 0.5 %.
    """

    EXPECTED = {409, 422, 429}

    def __init__(self, data: Data6, users: int = 8, per_second: float = 8.0, classes: int = 4) -> None:
        self.users = data.users(users)
        self.classes = [data.gym_class(1000) for _ in range(classes)]
        self.period = 1 / per_second
        self.records: list[tuple[float, str, str, float]] = []  # (start offset, kind, outcome, ms)
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.threads: list[threading.Thread] = []
        self.t0 = 0.0
        self.versions: Counter[str] = Counter()

    def _one(
        self, http: httpx.Client, user: str, kind: str, method: str, path: str, **kw: Any
    ) -> httpx.Response | None:
        started = time.monotonic()
        try:
            response = http.request(method, path, headers={**auth(user), **kw.pop("headers", {})}, **kw)
            outcome = (
                "ok"
                if response.status_code < 300
                else "expected"
                if response.status_code in self.EXPECTED
                else f"technical-{response.status_code}"
            )
            with self.lock:
                self.versions[response.headers.get("x-app-version", "none")] += 1
        except httpx.HTTPError as error:
            response, outcome = None, f"technical-{type(error).__name__}"
        with self.lock:
            self.records.append((started - self.t0, kind, outcome, (time.monotonic() - started) * 1000))
        return response

    def _worker(self, user: str, index: int) -> None:
        with httpx.Client(base_url=WEB, timeout=10) as http:
            n = 0
            while not self.stop.is_set():
                n += 1
                class_id = self.classes[(index + n) % len(self.classes)]
                self._one(http, user, "list", "GET", "/v1/classes")
                made = self._one(
                    http, user, "enroll", "POST", "/v1/enrollments",
                    json={"class_id": class_id}, headers={"Idempotency-Key": str(uuid.uuid4())},
                )  # fmt: skip
                if made is not None and made.status_code == 201:
                    self._one(http, user, "cancel", "POST", f"/v1/enrollments/{made.json()['id']}/cancel")
                self.stop.wait(self.period)

    def start(self) -> None:
        self.t0 = time.monotonic()
        for index, user in enumerate(self.users):
            thread = threading.Thread(target=self._worker, args=(user, index), daemon=True)
            thread.start()
            self.threads.append(thread)

    def finish(self) -> dict[str, Any]:
        self.stop.set()
        for thread in self.threads:
            thread.join(30)
        duration = time.monotonic() - self.t0
        counts = Counter(outcome.split("-")[0] for _, _, outcome, _ in self.records)
        technical = Counter(outcome for _, _, outcome, _ in self.records if outcome.startswith("technical"))
        total = len(self.records)
        latencies = [ms for _, _, _, ms in self.records]
        return {
            "requests": total,
            "duration_s": round(duration, 1),
            "ok": counts["ok"],
            "expected_domain_rejections": counts["expected"],
            "technical_errors": counts["technical"],
            "technical_error_share_percent": round(100 * counts["technical"] / total, 3) if total else None,
            "technical_by_kind": dict(technical),
            "versions_seen": dict(self.versions),
            "latency_ms": {
                "p50": round(statistics.median(latencies), 1),
                "p99": round(percentile(latencies, 99), 1),
                "max": round(max(latencies), 1),
            },
            "rule": (
                "technical = 5xx, refused/reset connection or timeout; expected = 409/422/429 (domain); "
                "limit 0.5 % of all requests"
            ),
        }

    def timeline(self) -> list[dict[str, Any]]:
        by_second: dict[int, Counter[str]] = {}
        for at, _, outcome, _ in self.records:
            by_second.setdefault(int(at), Counter())[outcome.split("-")[0]] += 1
        return [
            {"second": s, **{k: by_second[s][k] for k in ("ok", "expected", "technical")}} for s in sorted(by_second)
        ]
