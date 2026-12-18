"""Shared helpers of the DPC lab 4 experiments: data sets, a report run through the API, task metrics of the stages.

The experiments run the batch report the way a user does: POST /v1/reports/main/refresh of the DPC API, poll
GET /v1/reports/main, compare with GET /v1/reports/main/reference. The task metrics of the finished job come
from the Spark history server (the event log of every job is written to the shared volume).
"""

import json
import os
import statistics
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dpc_lab1.common import API, AUTH, REPO, environment, percentile, sh, write_csv, write_json  # noqa: E402

__all__ = [
    "API", "AUTH", "REPO", "RESULTS", "compare", "dataset", "environment", "executors", "experiment", "percentile",
    "final_plan", "join_stage", "refresh", "run_stats", "sh", "stage_table", "write_csv", "write_json",
]  # fmt: skip

RESULTS = REPO / "results" / "dpc-lab4"
HISTORY = os.environ.get("SPARK_HISTORY_URL", "http://localhost:18080")
KEYS = ("trainer_id", "hour")
COUNTERS = ("visits", "total_minutes")
TOLERANCE = 1e-9


def compose_exec(service: str, *command: str, check: bool = True, timeout: int = 900) -> str:
    done = subprocess.run(
        ["docker", "compose", "--profile", "spark", "exec", "-T", service, *command],
        cwd=REPO, capture_output=True, text=True, timeout=timeout,
    )  # fmt: skip
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(command)}\n{done.stdout}{done.stderr}")
    return done.stdout + done.stderr


def dataset(name: str, rows: int, *, force: bool = False) -> dict[str, Any]:
    """Create /data/<name>/{history,trainers} with the generator of the course kit (seed from analytics/gen)."""
    if force or _rows(name) != rows:
        out = compose_exec(
            "spark-runner", "sh", "-c",
            f"cd /generator && python generate_history.py /spec/history.json --out /data/{name} "
            f"--extend /spec/club_columns.py --rows {rows} --jobs 4",
        )  # fmt: skip
        print(out.strip().splitlines()[-1], flush=True)
    return {"name": name, "rows": _rows(name)}


def _rows(name: str) -> int:
    code = f"import pyarrow.dataset as d;print(d.dataset('/data/{name}/history').count_rows())"
    out = compose_exec("spark-runner", "python", "-c", code, check=False)
    try:
        return int(out.strip().splitlines()[-1])
    except ValueError, IndexError:
        return 0


def client() -> httpx.Client:
    return httpx.Client(base_url=API, headers=AUTH, timeout=120)


def refresh(http: httpx.Client, *, wait_s: float = 600, **params: Any) -> dict[str, Any]:
    """Start a report and wait until the job is done; returns the API answer and the wall-clock seconds."""
    started = time.monotonic()
    answer = http.post("/v1/reports/main/refresh", json=params)
    answer.raise_for_status()
    run = answer.json()["job"]["run"]
    while True:
        body = http.get("/v1/reports/main").json()
        job = body["job"]
        if job.get("run") == run and job["state"] in {"done", "failed"}:
            return {"run": run, "state": job["state"], "wall_s": round(time.monotonic() - started, 2), "body": body}
        if time.monotonic() - started > wait_s:
            raise TimeoutError(f"the job {run} did not finish in {wait_s} s")
        time.sleep(0.5)


def compare(report: list[dict[str, Any]], reference: list[dict[str, Any]]) -> dict[str, Any]:
    """By keys, not by row order: counters and sums exactly, the average within TOLERANCE."""
    mine = {tuple(r[k] for k in KEYS): r for r in report}
    theirs = {tuple(r[k] for k in KEYS): r for r in reference}
    missing = sorted(set(theirs) - set(mine))
    extra = sorted(set(mine) - set(theirs))
    wrong = [
        key for key in set(mine) & set(theirs)
        if any(mine[key][c] != theirs[key][c] for c in COUNTERS)
        or abs(mine[key]["avg_minutes"] - theirs[key]["avg_minutes"]) > TOLERANCE
    ]  # fmt: skip
    return {
        "rows_report": len(mine), "rows_reference": len(theirs), "missing": len(missing), "extra": len(extra),
        "different": len(wrong),
        "equal": not (missing or extra or wrong) and len(mine) == len(report) == len(reference),
        "total_visits_report": sum(r["visits"] for r in report),
        "total_visits_reference": sum(r["visits"] for r in reference),
    }  # fmt: skip


def history_get(path: str) -> Any:
    deadline = time.monotonic() + 90
    while True:
        try:
            return httpx.get(f"{HISTORY}/api/v1{path}", timeout=10).raise_for_status().json()
        except httpx.HTTPError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def stage_table(app_id: str) -> list[dict[str, Any]]:
    """Per completed stage: tasks, max/median duration and records read, from the history server."""
    deadline = time.monotonic() + 120
    while True:  # the history server lists a finished application after its next scan of the log folder
        info = httpx.get(f"{HISTORY}/api/v1/applications/{app_id}", timeout=10)
        if info.status_code == 200 and info.json()["attempts"][0].get("completed"):
            break
        if time.monotonic() > deadline:
            raise TimeoutError(f"{app_id} is not in the history server")
        time.sleep(2)
    rows = []
    for stage in history_get(f"/applications/{app_id}/stages"):
        if stage["status"] != "COMPLETE":
            continue
        tasks = []
        offset = 0
        while True:
            page = history_get(
                f"/applications/{app_id}/stages/{stage['stageId']}/{stage['attemptId']}/taskList?offset={offset}&length=1000"
            )
            tasks += [t for t in page if t.get("status") == "SUCCESS"]
            if len(page) < 1000:
                break
            offset += len(page)
        if not tasks:
            continue
        durations = [t["duration"] for t in tasks]
        shuffled = [t.get("taskMetrics", {}).get("shuffleReadMetrics", {}).get("recordsRead", 0) for t in tasks]
        records = [
            t.get("taskMetrics", {}).get("inputMetrics", {}).get("recordsRead", 0) + s
            for t, s in zip(tasks, shuffled, strict=True)
        ]
        median_d, median_r = statistics.median(durations), statistics.median(records)
        rows.append({
            "stage": stage["stageId"], "name": stage["name"].split(" at ")[0][:30], "tasks": len(tasks),
            "max_ms": max(durations), "median_ms": median_d,
            "ratio_ms": round(max(durations) / median_d, 2) if median_d else None,
            "max_records": max(records), "median_records": median_r,
            "shuffle_max_records": max(shuffled), "shuffle_median_records": statistics.median(shuffled),
            "ratio_records": round(max(records) / median_r, 2) if median_r else None,
            "stage_ms": stage.get("executorRunTime", 0),
            "shuffle_read_mb": round(stage.get("shuffleReadBytes", 0) / 2**20, 1),
        })  # fmt: skip
    return sorted(rows, key=lambda r: r["stage"])


def join_stage(table: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The stage that reads the most shuffled records: the join of a sort-merge plan (None without a big shuffle)."""
    best = max(table, key=lambda row: row["shuffle_max_records"])
    return best if best["shuffle_max_records"] >= 100_000 else None


def final_plan(app_id: str) -> str:
    """The plan of the longest SQL execution of the application, as it was executed (AQE: final and initial)."""
    executions = history_get(f"/applications/{app_id}/sql?details=true&planDescription=true&length=50")
    return max(executions, key=lambda e: e["duration"])["planDescription"]


def executors(app_id: str) -> list[dict[str, Any]]:
    return history_get(f"/applications/{app_id}/allexecutors")


def run_stats(result: dict[str, Any]) -> dict[str, Any]:
    body = result["body"]
    return {
        "run": result["run"], "wall_s": result["wall_s"], "job_s": body["report"]["seconds"],
        "app_id": body["report"]["app_id"], "rows": len(body["rows"]),
    }  # fmt: skip


@contextmanager
def experiment(name: str) -> Iterator[tuple[httpx.Client, Path, dict[str, Any]]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    with client() as http:
        yield http, out, environment()


def pretty(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, default=str)
