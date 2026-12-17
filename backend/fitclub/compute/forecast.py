"""Forecasts for the administrator: visits per day (integral), stays (histogram), no-shows (Monte Carlo).

The computations run in processes of their own (`parallel.py`), so the event loop of the service
stays free for the turnstile. At most COMPUTE_MAX_JOBS run at a time: they compete for the cores, and
a measurement of the speed-up is only honest when nothing else is running.
"""

import asyncio
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field

from ..platform import auth, config, db
from ..platform.jsonlog import log
from ..platform.problems import Problem
from . import histogram, integral, integrate, noshow
from .parallel import Run

Method = Literal["midpoint", "trapezoid", "simpson"]
Order = Literal["naive", "pairwise", "kahan"]
Mode = Literal["local", "lock", "none"]
Distribution = Literal["static", "dynamic"]


class ComputeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    a: float = Field(ge=0, le=integral.DAY_HOURS, description="Start of the interval, hours from 7:00")
    b: float = Field(ge=0, le=integral.DAY_HOURS, description="End of the interval, hours from 7:00")
    n: int = Field(ge=1, description="Number of parts of the interval")
    workers: Literal[1, 2, 4]
    method: Method = "midpoint"
    order: Order = "pairwise"
    mode: Mode = Field("local", description="local sums, one shared sum with a lock, one shared sum without a lock")
    distribution: Distribution = "static"
    backend: Literal["processes", "ray"] = Field(
        "processes", description="processes of this host, or tasks of Ray on the nodes of the cluster"
    )
    portion: int = Field(4096, ge=1, le=1_000_000, description="Nodes between two looks at the cancel signal")
    skew: int = Field(0, ge=0, le=64, description="Experiment: the cost of a node grows along the interval")
    richardson: bool = Field(False, description="Also compute for 2n and extrapolate")
    run_async: bool = Field(False, alias="async", description="Answer 202 at once; read the result by GET")


class ComputeJob(BaseModel):
    id: str
    state: Literal["running", "done", "cancelled", "failed"]
    active_parts: int
    result: dict[str, Any] | None
    error: str | None = None


@dataclass
class Job:
    id: str
    request: ComputeRequest
    state: str = "running"
    result: dict[str, Any] | None = None
    error: str | None = None
    run: Run | None = None
    cancel_requested: bool = False
    task: asyncio.Task[None] | None = field(default=None, repr=False)
    finished_at: float | None = None

    def view(self) -> ComputeJob:
        active = self.run.active() if self.run is not None and self.state == "running" else 0
        return ComputeJob(id=self.id, state=self.state, active_parts=active, result=self.result, error=self.error)  # type: ignore[arg-type]

    def cancel(self) -> None:
        self.cancel_requested = True
        if self.run is not None:
            self.run.cancel()


def plan_of(request: ComputeRequest) -> integrate.Plan:
    spec = integral.Spec(
        a=request.a,
        b=request.b,
        n=request.n,
        method=request.method,
        order=request.order,
        base=config.FORECAST_BASE,
        peak=config.FORECAST_PEAK,
        portion=request.portion,
        skew=request.skew,
    )
    return integrate.Plan(spec, request.workers, request.mode, request.distribution, request.backend)


def execute(job: Job) -> None:
    """Runs in a thread: the processes of the job, one after another (two when extrapolating)."""
    began = time.monotonic()
    try:
        plan = plan_of(job.request)
        job.run = integrate.start(plan)
        if job.cancel_requested:
            job.run.cancel()
        first = integrate.finish(plan, job.run, began)
        if first is not None and job.request.richardson and not job.cancel_requested:
            doubled = replace(plan, spec=replace(plan.spec, n=plan.spec.n * 2))
            job.run = integrate.start(doubled)
            second = integrate.finish(doubled, job.run, began)
            if second is not None:
                first["richardson"] = integrate.extrapolate(first, second, plan)
                first["wall_s"] = time.monotonic() - began
            else:
                first = None
        job.result = first
        job.state = "done" if first is not None else "cancelled"
    except Exception as exc:  # noqa: BLE001 - the job must end in some state
        job.state, job.error = "failed", f"{type(exc).__name__}: {exc}"
        log("compute.job_failed", job=job.id, error=job.error)
    finally:
        job.finished_at = time.monotonic()


class Forecasts:
    """The computations of the process: the running ones and the last finished ones."""

    def __init__(self) -> None:
        self.jobs: OrderedDict[str, Job] = OrderedDict()
        self.running = 0

    def claim(self) -> None:
        if self.running >= config.COMPUTE_MAX_JOBS:
            raise Problem(429, "compute-busy", "Too many computations at the same time", headers={"Retry-After": "1"})
        self.running += 1

    def release(self) -> None:
        self.running -= 1

    def keep(self, job: Job) -> None:
        self.jobs[job.id] = job
        while len(self.jobs) > config.COMPUTE_JOB_HISTORY:
            oldest = next(iter(self.jobs.values()))
            if oldest.state == "running":
                break
            self.jobs.popitem(last=False)

    async def offload(self, work: Any, *args: Any) -> Any:
        """A blocking computation outside the event loop, holding one of the places for its time."""
        self.claim()
        try:
            return await asyncio.to_thread(work, *args)
        finally:
            self.release()

    def cancel_all(self) -> None:
        for job in self.jobs.values():
            if job.state == "running":
                job.cancel()


def checked(request: ComputeRequest) -> None:
    if not request.a < request.b:
        raise Problem(422, "invalid-interval", "a must be less than b")
    if request.n > config.COMPUTE_MAX_N:
        raise Problem(422, "n-too-large", f"n must not exceed {config.COMPUTE_MAX_N}")
    if request.backend == "ray" and (request.mode != "local" or request.distribution != "static"):
        raise Problem(422, "unsupported-on-ray", "Parts in Ray share nothing: only mode local and static distribution")
    if request.method == "simpson" and request.n % 2:
        raise Problem(422, "odd-n", "Simpson's rule needs an even n")


async def read_schedule(horizon_days: int, basis: str) -> list[dict[str, Any]]:
    """Classes of the Web part that have not started yet, read only: the schedule is not owned here."""
    async with db.connection() as conn:
        rows = await (
            await conn.execute(
                """SELECT id, title, starts_at, capacity, enrolled FROM gym_class
                    WHERE NOT cancelled AND starts_at >= now() AND starts_at < now() + make_interval(days => %s)
                    ORDER BY starts_at, id""",
                (horizon_days,),
            )
        ).fetchall()
    return [
        {
            "class_id": row["id"],
            "title": row["title"],
            "starts_at": row["starts_at"].isoformat(),
            "capacity": row["capacity"],
            "bookings": row["capacity"] if basis == "capacity" else row["enrolled"],
        }
        for row in rows
    ]


class NoShowRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    samples: int = Field(20_000, ge=1, le=50_000_000)
    no_show_probability: float = Field(0.12, gt=0, lt=1)
    workers: Literal[1, 2, 4] = 4
    horizon_days: int = Field(7, ge=1, le=60)
    seed: int = Field(20260101, ge=0)
    basis: Literal["capacity", "enrolled"] = Field(
        "capacity", description="Bookings of a class: its capacity or its enrolled"
    )


def router(forecasts: Forecasts) -> APIRouter:
    api = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])

    @api.post("/compute", status_code=200, responses={202: {"model": ComputeJob}})
    async def start_compute(body: ComputeRequest, response: Response) -> ComputeJob:
        checked(body)
        forecasts.claim()
        job = Job(uuid.uuid4().hex, body)
        forecasts.keep(job)

        async def work() -> None:
            try:
                await asyncio.to_thread(execute, job)
            finally:
                forecasts.release()

        job.task = asyncio.create_task(work())
        response.headers["Location"] = f"/v1/compute/{job.id}"
        if body.run_async:
            response.status_code = 202
            return job.view()
        await asyncio.shield(job.task)
        if job.state == "failed":
            raise Problem(500, "compute-failed", "The computation failed", job.error)
        return job.view()

    def find(job_id: str) -> Job:
        job = forecasts.jobs.get(job_id)
        if job is None:
            raise Problem(404, "compute-not-found", "No such computation")
        return job

    @api.get("/compute/{job_id}")
    async def get_compute(job_id: str) -> ComputeJob:
        return find(job_id).view()

    @api.delete("/compute/{job_id}", status_code=202)
    async def cancel_compute(job_id: str) -> ComputeJob:
        job = find(job_id)
        if job.state == "running":
            job.cancel()
        return job.view()

    @api.get("/histogram")
    async def get_histogram(
        workers: Annotated[int, Query(ge=1, le=4)] = 4,
        source: Annotated[Literal["generated", "ledger"], Query()] = "generated",
        n: Annotated[int, Query(ge=1, le=50_000_000)] = 400_000,
        bin: Annotated[int, Query(ge=1, le=120)] = 15,
        seed: Annotated[int, Query(ge=0)] = 20260101,
    ) -> dict[str, Any]:
        if workers == 3:  # 1, 2 and 4 are the numbers of processes the stand is measured with
            raise Problem(
                422,
                "invalid-request",
                "Invalid request data",
                errors=[{"field": "query.workers", "message": "Input should be 1, 2 or 4"}],
            )
        values = None
        if source == "ledger":
            values = await stays_from_ledger()
            n = len(values)
        return await forecasts.offload(histogram.histogram, source, n, bin, workers, seed, values)

    @api.post("/forecasts/no-shows")
    async def forecast_no_shows(body: NoShowRequest, request: Request) -> dict[str, Any]:
        classes = await read_schedule(body.horizon_days, body.basis)
        if not classes:
            raise Problem(404, "no-classes", "There are no classes in the horizon")
        return await forecasts.offload(
            noshow.forecast, classes, body.no_show_probability, body.samples, body.workers, body.seed
        )

    return api


async def stays_from_ledger() -> list[int]:
    """Whole minutes between an entry and the next exit of the same member in the same club."""
    async with db.connection() as conn:
        rows = await (
            await conn.execute(
                """SELECT round(extract(epoch FROM applied_at - entered) / 60)::int AS minutes
                     FROM (SELECT direction, applied_at,
                                  lag(direction)  OVER w AS before,
                                  lag(applied_at) OVER w AS entered
                             FROM visit_ledger
                           WINDOW w AS (PARTITION BY member_id, club_id ORDER BY applied_at)) pairs
                    WHERE direction = 'out' AND before = 'in'
                    ORDER BY applied_at"""
            )
        ).fetchall()
    return [max(1, row["minutes"]) for row in rows]
