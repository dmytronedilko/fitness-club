"""Shared helpers of the DPC lab 5 experiments: event files, topics, the stream job, the panel and the batch panel.

Every experiment works with a topic, a checkpoint folder and a result table of its own (`lab5-<name>`,
`/data/checkpoints/lab5-<name>`, `panel_x_<name>`), so it never touches what the stack `stream` service writes.
The topics have ONE partition: the order of the file is then the order in which the job reads the events.
The job is started with `spark-submit` inside the container spark-runner (the image of the job) and is stopped
either by its own `--idle-exit-s` or, for the failure experiments, by `kill -9`.
"""

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dpc_lab1.common import API, AUTH, DB, REPO, environment, percentile, sh, write_csv, write_json  # noqa: E402

__all__ = [
    "API", "AUTH", "REPO", "RESULTS", "Job", "batch_panel", "clean", "compare_windows", "distinct_events",
    "environment", "experiment", "generate", "log_rows", "percentile", "run_stream", "send", "sh", "stream_panel",
    "start_dwell", "start_stream", "table_rows", "topic", "wait_for", "write_csv", "write_json",
]  # fmt: skip

RESULTS = REPO / "results" / "dpc-lab5"
INPUTS = REPO / "data" / "lab5"
SPEC = REPO / "analytics" / "gen" / "events.json"
BROKER = "localhost:9094"
SUBMIT = [
    "spark-submit", "--master", "spark://spark-master:7077", "--conf", "spark.ui.port=4041",
    "--conf", "spark.cores.max=2", "--conf", "spark.executor.memory=1g",
]  # fmt: skip


def compose(*args: str, service: str = "spark-runner", check: bool = True, timeout: int = 300) -> str:
    profile = "core" if service in {"kafka", "postgres"} else "spark"
    done = subprocess.run(
        ["docker", "compose", "--profile", profile, "exec", "-T", service, *args],
        cwd=REPO, capture_output=True, text=True, timeout=timeout,
    )  # fmt: skip
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(args)}\n{done.stdout}{done.stderr}")
    return done.stdout + done.stderr


def connect() -> psycopg.Connection:
    return psycopg.connect(DB, autocommit=True, row_factory=dict_row)


# --- events


def generate(scenario: str, *, name: str | None = None) -> Path:
    """Events of a scenario of analytics/gen/events.json (a fixed seed: the same file every time)."""
    INPUTS.mkdir(parents=True, exist_ok=True)
    target = INPUTS / f"{name or scenario}.jsonl"
    sh(
        "uv", "run", "--no-project", "--python", "3.14", "python", "tools/generator/dpc/generate_events.py",
        str(SPEC.relative_to(REPO)), "--scenario", scenario, "--extend", "analytics/gen/club_columns.py",
        "--out", str(target),
    )  # fmt: skip
    return target


def read_events(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def distinct_events(path: Path) -> list[dict[str, Any]]:
    """Counted events of a file: first occurrence of every event_id, ticks left out."""
    seen: dict[str, dict[str, Any]] = {}
    for event in read_events(path):
        if event["direction"] in ("in", "out"):
            seen.setdefault(event["event_id"], event)
    return list(seen.values())


def topic(name: str) -> str:
    """A fresh topic with one partition."""
    kafka = "/opt/kafka/bin/kafka-topics.sh"
    base = [kafka, "--bootstrap-server", "localhost:9092"]
    compose(*base, "--delete", "--if-exists", "--topic", name, service="kafka", check=False)
    for _ in range(30):  # the deletion is asynchronous
        listed = compose(*base, "--list", service="kafka")
        if name not in listed.split():
            break
        time.sleep(1)
    compose(*base, "--create", "--topic", name, "--partitions", "1", "--replication-factor", "1", service="kafka")
    return name


def send(name: str, path: Path) -> None:
    sh("uv", "run", "tools/dpc_jsonl_to_kafka.py", str(path), name, "--key", "club_id", "--bootstrap", BROKER)


# --- the job


class Job:
    """A running stream job (spark-submit in the container spark-runner)."""

    def __init__(self, name: str, args: list[str], log: Path, script: str = "stream.py") -> None:
        self.name = name
        self.log = log
        self.script = script
        self.process = subprocess.Popen(
            ["docker", "compose", "--profile", "spark", "exec", "-T", "spark-runner"]
            + [*SUBMIT, f"/jobs/{script}", *args],
            cwd=REPO, stdout=log.open("w"), stderr=subprocess.STDOUT,
        )  # fmt: skip
        self.started = time.time()

    def alive(self) -> bool:
        return self.process.poll() is None

    def wait(self, timeout: float = 600) -> int:
        try:
            return self.process.wait(timeout)
        except subprocess.TimeoutExpired:
            self.kill()
            raise

    def kill(self) -> None:
        """kill -9 of the driver (the python process and the JVM of spark-submit): what a crash looks like."""
        compose("pkill", "-9", "-f", f"{self.script}.*--name {self.name}", check=False)
        try:
            self.process.wait(30)
        except subprocess.TimeoutExpired:
            self.process.kill()
        wait_for(lambda: not busy(), 90, "the master did not release the cores of the killed job")


def busy() -> bool:
    master = httpx.get("http://localhost:8280/json/", timeout=5).json()
    return any(app["name"].startswith(("fitclub-stream", "fitclub-dwell")) for app in master["activeapps"])


def stream_args(name: str, topic_name: str, **options: Any) -> list[str]:
    args = [
        "--name",
        name,
        "--topic",
        topic_name,
        "--table",
        f"panel_x_{name}",
        "--checkpoint",
        f"/data/checkpoints/lab5-{name}",
    ]
    args += ["--progress", f"/data/progress/{name}.jsonl", "--trigger-s", "0"]
    for key, value in options.items():
        flag = "--" + key.replace("_", "-")
        args += [flag] if value is True else [flag, str(value)]
    return args


def start_stream(name: str, topic_name: str, **options: Any) -> Job:
    log_dir = RESULTS / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    return Job(name, stream_args(name, topic_name, **options), log_dir / f"{name}.log")


def start_dwell(name: str, topic_name: str, **options: Any) -> Job:
    """The job of D5.2 (analytics/jobs/dwell.py): the sessions of members, table dwell_x_<name>."""
    log_dir = RESULTS / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    args = ["--name", name, "--topic", topic_name, "--table", f"dwell_x_{name}", "--trigger-s", "0"]
    args += ["--checkpoint", f"/data/checkpoints/lab5-{name}"]
    for key, value in options.items():
        args += ["--" + key.replace("_", "-"), str(value)]
    return Job(name, args, log_dir / f"{name}.log", script="dwell.py")


def run_stream(name: str, topic_name: str, **options: Any) -> dict[str, Any]:
    """Run a job until it stops itself (`idle_exit_s`); returns its exit code, duration and micro-batch progress."""
    options.setdefault("idle_exit_s", 15)
    job = start_stream(name, topic_name, **options)
    code = job.wait()
    return {"exit_code": code, "seconds": round(time.time() - job.started, 1), "progress": progress(name)}


def progress(name: str) -> list[dict[str, Any]]:
    out = compose("cat", f"/data/progress/{name}.jsonl", check=False)
    return [json.loads(line) for line in out.splitlines() if line.startswith("{")]


def clean(name: str) -> None:
    with connect() as conn:
        conn.execute(f"DROP TABLE IF EXISTS panel_x_{name}")
        conn.execute("DELETE FROM panel_batch_log WHERE query_name = %s", (name,))
    compose("rm", "-rf", f"/data/checkpoints/lab5-{name}", f"/data/progress/{name}.jsonl", check=False)


def wait_for(condition: Callable[[], bool], seconds: float, message: str = "timeout") -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError(message)
        time.sleep(0.5)


# --- results


def table_rows(name: str) -> list[dict[str, Any]]:
    """Rows of the result table of a job as they are in PostgreSQL (without the bookkeeping columns)."""
    with connect() as conn:
        exists = conn.execute("SELECT to_regclass(%s) AS t", (f"panel_x_{name}",)).fetchone()["t"]
        if not exists:
            return []
        rows = conn.execute(
            f"""SELECT club_id,
                       to_char(window_start AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS window_start,
                       in_count AS "in", out_count AS "out", batch_id
                  FROM panel_x_{name} ORDER BY window_start, club_id, batch_id"""
        ).fetchall()
    return rows


def log_rows(name: str) -> list[dict[str, Any]]:
    with connect() as conn:
        return conn.execute(
            "SELECT batch_id, window_rows, attempts FROM panel_batch_log WHERE query_name = %s ORDER BY batch_id",
            (name,),
        ).fetchall()


def stream_panel(name: str) -> list[dict[str, Any]]:
    """The same through the API of the stand (what a client sees)."""
    body = httpx.get(f"{API}/v1/panel", params={"table": f"panel_x_{name}"}, headers=AUTH, timeout=30).json()
    return body["windows"]


def batch_panel(topic_name: str, **params: Any) -> dict[str, Any]:
    return httpx.get(f"{API}/v1/panel/batch", params={"topic": topic_name, **params}, headers=AUTH, timeout=60).json()


def compare_windows(left: list[dict[str, Any]], right: list[dict[str, Any]]) -> dict[str, Any]:
    """By keys (club_id, window_start); in and out exactly; batch_id and written_at are bookkeeping."""
    key = lambda w: (w["club_id"], w["window_start"])  # noqa: E731
    a, b = {key(w): w for w in left}, {key(w): w for w in right}
    different = [k for k in a.keys() & b.keys() if (a[k]["in"], a[k]["out"]) != (b[k]["in"], b[k]["out"])]
    return {
        "windows_left": len(left), "windows_right": len(right), "only_left": len(a.keys() - b.keys()),
        "only_right": len(b.keys() - a.keys()), "different": len(different),
        "duplicated_keys": (len(left) - len(a)) + (len(right) - len(b)),
        "equal": a.keys() == b.keys() and not different and len(a) == len(left) and len(b) == len(right),
        "total_left": sum(w["in"] + w["out"] for w in left), "total_right": sum(w["in"] + w["out"] for w in right),
    }  # fmt: skip


@contextmanager
def experiment(name: str) -> Iterator[tuple[Path, dict[str, Any]]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    yield out, environment()
