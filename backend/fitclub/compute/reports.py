"""Batch report of visits by trainer and hour (DPC lab 4): start Spark, read the published report, reference.

POST /v1/reports/main/refresh   start the job of the Spark runner (202; 409 while one runs)
GET  /v1/reports/main           state of the last job and the published report (rows)
GET  /v1/reports/main/reference the same report computed by DuckDB, without Spark, from the same Parquet files

The job publishes a report into a folder of its own and swaps the pointer `current.json` atomically, so the
reader below may read at any moment: it sees the previous report or the new one, never a mixture.
"""

import asyncio
import json
import re
from pathlib import Path
from typing import Annotated, Any, Literal

import duckdb
import httpx
from fastapi import APIRouter, Depends, Query, Response
from pydantic import BaseModel, ConfigDict, Field

from ..platform import auth, config
from ..platform.problems import Problem

DATASET = re.compile(r"^[a-z0-9][a-z0-9_-]{0,40}$")
CONF = re.compile(r"^spark\.[A-Za-z0-9_.]+=[A-Za-z0-9_.\-]+$")
LAST_JOB = ".last_job.json"

Dataset = Annotated[str, Field(pattern=DATASET.pattern)]


class RefreshRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset: Dataset = "small"
    join: Literal["auto", "broadcast", "shuffle"] = "auto"
    skew: Literal["none", "salt"] = "none"
    salt_buckets: int = Field(16, ge=2, le=256)
    partitions: int | None = Field(None, ge=1, le=2000)
    aqe: Literal["on", "off"] = "on"
    publish: Literal["atomic", "in-place"] = "atomic"
    pause_s: float = Field(0.0, ge=0, le=60)
    conf: list[str] = Field(default_factory=list, max_length=10)


def dataset_dir(name: str) -> Path:
    path = Path(config.DATA_DIR) / name
    if not DATASET.match(name) or not (path / "history").is_dir() or not (path / "trainers").is_dir():
        raise Problem(404, "dataset-not-found", "No such data set", f"{name}: expected history/ and trainers/")
    return path


def runner_args(body: RefreshRequest) -> list[str]:
    root = dataset_dir(body.dataset)
    for item in body.conf:
        if not CONF.match(item):
            raise Problem(422, "bad-conf", "Not an allowed Spark setting", item)
    args = [
        "--history", str(root / "history"),
        "--trainers", str(root / "trainers"),
        "--reports", config.REPORTS_DIR,
        "--run", "{run}",
        "--join", body.join,
        "--skew", body.skew,
        "--salt-buckets", str(body.salt_buckets),
        "--aqe", body.aqe,
        "--publish", body.publish,
        "--pause-s", str(body.pause_s),
    ]  # fmt: skip
    if body.partitions:
        args += ["--partitions", str(body.partitions)]
    for item in body.conf:
        args += ["--conf", item]
    return args


# --- the published report


def read_pointer() -> dict[str, Any] | None:
    """The run that is published now. A partly written pointer would be retried; the job never writes one."""
    pointer = Path(config.REPORTS_DIR) / "current.json"
    for _ in range(5):
        try:
            return json.loads(pointer.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except ValueError:
            continue
    return None


def query(sql: str, *params: Any) -> list[dict[str, Any]]:
    connection = duckdb.connect()
    try:
        connection.execute("SET TimeZone = 'UTC'")
        cursor = connection.execute(sql, list(params))
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
    finally:
        connection.close()


def published_rows(run: str) -> list[dict[str, Any]]:
    folder = Path(config.REPORTS_DIR) / run / "rows"
    return query(f"SELECT * FROM read_parquet('{folder}/*.parquet') ORDER BY trainer_id, hour")


def published_meta(run: str) -> dict[str, Any]:
    try:
        return json.loads((Path(config.REPORTS_DIR) / run / "meta.json").read_text(encoding="utf-8"))
    except FileNotFoundError, ValueError:
        return {}


def reference_rows(dataset: str) -> list[dict[str, Any]]:
    """The same report without Spark: join, group by, integer counters and sums, the average from them."""
    root = dataset_dir(dataset)
    return query(
        f"""SELECT h.trainer_id AS trainer_id, t.name AS trainer_name, hour(h.start) AS hour,
                   count(*) AS visits, sum(h.minutes) AS total_minutes,
                   sum(h.minutes)::DOUBLE / count(*) AS avg_minutes
              FROM read_parquet('{root}/history/*.parquet') h
              JOIN read_parquet('{root}/trainers/*.parquet') t USING (trainer_id)
             GROUP BY h.trainer_id, t.name, hour(h.start) ORDER BY trainer_id, hour"""
    )


def dataset_of(meta: dict[str, Any]) -> str:
    history = (meta.get("args") or {}).get("history", "")
    parts = Path(history).parts
    return parts[-2] if len(parts) >= 2 else "small"


# --- the job


def last_job() -> dict[str, Any] | None:
    try:
        return json.loads((Path(config.REPORTS_DIR) / LAST_JOB).read_text(encoding="utf-8"))
    except FileNotFoundError, ValueError:
        return None


async def job_state(run: str | None) -> dict[str, Any]:
    if run is None:
        return {"state": "none"}
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.get(f"{config.RUNNER_URL}/jobs/{run}")
    except httpx.HTTPError:
        return {"state": "unknown", "run": run, "detail": "the job runner does not answer"}
    if response.status_code == 404:
        return {"state": "unknown", "run": run, "detail": "the runner does not know this run (it was restarted)"}
    body = response.json()
    keep = ("run", "state", "exit_code", "seconds", "started")
    return {key: body[key] for key in keep if key in body}


def router() -> APIRouter:
    api = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])

    @api.post("/reports/main/refresh", status_code=202)
    async def refresh(response: Response, body: RefreshRequest | None = None) -> dict[str, Any]:
        body = body or RefreshRequest()
        payload = {"script": "report.py", "args": runner_args(body)}
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                answer = await client.post(f"{config.RUNNER_URL}/jobs", json=payload)
        except httpx.HTTPError as error:
            raise Problem(503, "runner-unavailable", "The Spark job runner is not reachable", str(error)) from error
        if answer.status_code == 409:
            raise Problem(409, "report-running", "A report is already being computed", answer.json().get("error"))
        if answer.status_code != 202:
            raise Problem(502, "runner-error", "The Spark job runner refused the job", answer.text[:200])
        job = answer.json()
        folder = Path(config.REPORTS_DIR)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / LAST_JOB).write_text(json.dumps({"run": job["run"], "dataset": body.dataset}), encoding="utf-8")
        response.headers["Location"] = "/v1/reports/main"
        response.headers["Retry-After"] = "2"
        return {"job": {key: job[key] for key in ("run", "state", "started")}}

    @api.get("/reports/main")
    async def get_report() -> dict[str, Any]:
        last = last_job()
        job = await job_state(last["run"] if last else None)
        pointer = read_pointer()
        if pointer is None and job["state"] == "none":
            raise Problem(404, "report-not-found", "No report has been computed yet", "POST /v1/reports/main/refresh")
        result: dict[str, Any] = {"job": job, "report": None, "rows": []}
        if pointer is not None:
            meta = published_meta(pointer["run"])
            rows = await asyncio.to_thread(published_rows, pointer["run"])
            result["report"] = {
                "run": pointer["run"],
                "published_at": pointer.get("published_at"),
                "dataset": dataset_of(meta),
                "app_id": meta.get("app_id"),
                "seconds": meta.get("seconds"),
                "args": meta.get("args"),
            }
            result["rows"] = rows
        return result

    @api.get("/reports/main/reference")
    async def get_reference(dataset: Annotated[str | None, Query(pattern=DATASET.pattern)] = None) -> dict[str, Any]:
        if dataset is None:
            pointer = read_pointer()
            dataset = dataset_of(published_meta(pointer["run"])) if pointer else "small"
        rows = await asyncio.to_thread(reference_rows, dataset)
        return {"dataset": dataset, "engine": f"duckdb {duckdb.__version__}", "rows": rows}

    return api
