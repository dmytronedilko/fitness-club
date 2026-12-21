"""Turnstile API: accept a pass into the bounded queue, read its state, read the occupancy."""

import asyncio
import hashlib
import json
import math
import re
from collections import Counter
from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, Request, Response
from psycopg import errors
from pydantic import AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field

from ..domain.turnstile import TERMINAL, Direction, Job, State
from ..platform import auth, config, db, lifecycle, metrics
from ..platform.problems import Problem
from . import engine as engines
from . import ray_engine, raycluster
from .bounded_queue import Admission
from .timings import Timings

ID_PATTERN = r"^[A-Za-z0-9_-]{1,128}$"
_ID = re.compile(ID_PATTERN)
_KEY = re.compile(r"[\x21-\x7e]{8,128}")

Id = Annotated[str, Field(pattern=ID_PATTERN)]
Moment = Annotated[AwareDatetime, AfterValidator(lambda value: value.astimezone(UTC))]


class EntryCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    entry_id: Id
    member_id: Id
    club_id: Id
    event_time: Moment
    direction: Direction = Direction.IN


class EntryAccepted(BaseModel):
    id: str
    state: State


class EntryTimings(BaseModel):
    queue_wait_ms: float | None
    processing_ms: float | None
    total_ms: float | None
    delivery_wait_ms: float | None


class Entry(BaseModel):
    id: str
    member_id: str
    club_id: str
    direction: Direction
    event_time: datetime
    state: State
    reason: str | None
    timings: EntryTimings | None


class ClubLoad(BaseModel):
    club_id: str
    capacity: int
    inside: int
    admitted: int
    left: int
    invariant_ok: bool


def check_key(value: str | None) -> str | None:
    if value is None:
        return None
    if not _KEY.fullmatch(value):
        raise Problem(400, "idempotency-key-invalid", "Idempotency-Key must be 8-128 visible ASCII characters")
    return value


def fingerprint(body: EntryCreate) -> str:
    """Hash of what the request means: the validated body, sorted keys, the moment in UTC."""
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


class Turnstile:
    """Queue, workers and counters of this process. One per application."""

    def __init__(self) -> None:
        self.timings = Timings()
        self.outcomes: Counter[str] = Counter()
        self.refused = 0
        self.replays = 0
        self.engine: engines.Engine
        if config.EXECUTION == "ray":
            self.engine = ray_engine.RayEngine(
                config.IN_FLIGHT_LIMIT,
                config.QUEUE_CAPACITY,
                self.timings,
                self.outcomes,
                raycluster.create(config.RAY_MODE, config.IN_FLIGHT_LIMIT),
                ray_engine.PostgresLedger(),
            )
        else:
            self.engine = engines.create(
                config.WORKER_MODEL, config.WORKERS, config.QUEUE_CAPACITY, self.timings, self.outcomes
            )

    def register_metrics(self) -> None:
        metrics.gauge("queue_length", lambda: self.engine.counts()[0])
        metrics.gauge("in_flight", lambda: self.engine.counts()[1])
        metrics.gauge("rejected", lambda: self.outcomes[State.REJECTED])
        metrics.gauge("refused", lambda: self.refused)
        metrics.gauge("done", lambda: self.outcomes[State.DONE])
        metrics.gauge("failed", lambda: self.outcomes[State.FAILED])
        metrics.gauge("workers", self.engine.alive)
        metrics.gauge("queue_capacity", lambda: config.QUEUE_CAPACITY)
        metrics.gauge("idempotent_replays", lambda: self.replays)
        metrics.gauge(
            "in_flight_limit", lambda: config.IN_FLIGHT_LIMIT if config.EXECUTION == "ray" else config.WORKERS
        )
        if isinstance(self.engine, ray_engine.RayEngine):
            ray = self.engine
            metrics.gauge("ray_tasks_in_flight", ray.in_flight_tasks)
            metrics.gauge("ray_tasks_peak", lambda: ray.peak_in_flight)
            metrics.gauge("ray_tasks_submitted", lambda: ray.submitted)
            metrics.gauge("ray_tasks_failed", lambda: ray.failed_to_run)
        metrics.section(
            "entries",
            lambda: {
                "execution": config.EXECUTION,
                "worker_model": self.engine.model,
                "ray_mode": config.RAY_MODE if config.EXECUTION == "ray" else None,
                "latency_ms": self.timings.summary(),
            },
        )

    def retry_after_s(self) -> int:
        """About how long it takes the workers to work through a full queue."""
        mean_s = (config.SLOW_MIN_MS + config.SLOW_MAX_MS) / 2000
        return max(1, math.ceil(config.QUEUE_CAPACITY * mean_s / config.WORKERS))

    async def replay_of(self, key: str, print_: str) -> State | None:
        """The state of the request that this key has already accepted; None if the key is new."""
        async with db.connection() as conn:
            row = await (
                await conn.execute(
                    """SELECT i.fingerprint, r.state FROM entry_idempotency i
                         JOIN entry_request r USING (entry_id) WHERE i.idempotency_key = %s""",
                    (key,),
                )
            ).fetchone()
        if row is None:
            return None
        if row["fingerprint"] != print_:
            raise Problem(409, "idempotency-key-reuse", "This Idempotency-Key was used with another body")
        self.replays += 1
        return State(row["state"])

    async def accept(self, body: EntryCreate, arrived: float, key: str | None = None) -> State:
        print_ = fingerprint(body) if key is not None else ""
        if key is not None and (known := await self.replay_of(key, print_)) is not None:
            return known  # a retry of an accepted request: no new place in the queue, no new row
        admission = Admission.CLOSED if lifecycle.is_draining() else self.engine.reserve()
        if admission is Admission.CLOSED:
            raise Problem(503, "shutting-down", "The service is shutting down", headers={"Retry-After": "5"})
        if admission is Admission.FULL:
            self.refused += 1
            raise Problem(429, "queue-full", "The queue is full", headers={"Retry-After": str(self.retry_after_s())})

        placed = False
        try:
            async with db.connection() as conn, conn.transaction():
                if key is not None:
                    # the key is claimed first: of two simultaneous duplicates the second waits here for the first
                    claimed = await (
                        await conn.execute(
                            """INSERT INTO entry_idempotency (idempotency_key, fingerprint, entry_id)
                               VALUES (%s, %s, %s) ON CONFLICT (idempotency_key) DO NOTHING
                               RETURNING idempotency_key""",
                            (key, print_, body.entry_id),
                        )
                    ).fetchone()
                    if claimed is None:
                        known = await self.replay_of(key, print_)
                        if known is not None:
                            return known
                        raise Problem(409, "idempotency-key-reuse", "This Idempotency-Key was used with another body")
                await conn.execute(
                    """INSERT INTO entry_request (entry_id, member_id, club_id, direction, event_time, accepted_by)
                       VALUES (%s, %s, %s, %s, %s, %s)""",
                    (body.entry_id, body.member_id, body.club_id, body.direction, body.event_time, config.INSTANCE),
                )
            # committed: from here the workers may see the request
            self.timings.accepted(body.entry_id, arrived)
            self.engine.put(Job(body.entry_id, body.member_id, body.club_id, body.direction))
            placed = True
            return State.QUEUED
        except errors.UniqueViolation as exc:
            raise Problem(409, "duplicate-entry", "A request with this entry_id already exists") from exc
        except errors.ForeignKeyViolation as exc:
            raise Problem(422, "unknown-club", "There is no turnstile in this club") from exc
        finally:
            if not placed:
                self.engine.release()


def router(turnstile: Turnstile) -> APIRouter:
    api = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])

    @api.post("/entries", status_code=202)
    async def create_entry(
        body: EntryCreate,
        request: Request,
        response: Response,
        idempotency_key: Annotated[str | None, Header()] = None,
    ) -> EntryAccepted:
        key = check_key(idempotency_key)
        arrived = turnstile.timings.clock()
        # shielded: a client that disconnects must not leave a committed row outside the queue
        state = await asyncio.shield(turnstile.accept(body, arrived, key))
        response.headers["Location"] = f"/v1/entries/{body.entry_id}"
        return EntryAccepted(id=body.entry_id, state=state)

    @api.get("/entries/{entry_id}")
    async def get_entry(entry_id: str) -> Entry:
        row: dict[str, Any] | None = None
        if _ID.fullmatch(entry_id):
            async with db.connection() as conn:
                row = await (
                    await conn.execute(
                        """SELECT member_id, club_id, direction, event_time, state, reason
                             FROM entry_request WHERE entry_id = %s""",
                        (entry_id,),
                    )
                ).fetchone()
        if row is None:
            raise Problem(404, "entry-not-found", "Entry request not found")

        state, reason = State(row["state"]), row["reason"]
        if state in TERMINAL:
            if turnstile.timings.publishable(entry_id):
                turnstile.timings.delivered(entry_id)
            else:
                state, reason = State.PROCESSING, None
        marks = turnstile.timings.of(entry_id)
        return Entry(
            id=entry_id,
            member_id=row["member_id"],
            club_id=row["club_id"],
            direction=row["direction"],
            event_time=row["event_time"].astimezone(UTC),
            state=state,
            reason=reason,
            timings=EntryTimings(**marks) if marks else None,
        )

    @api.get("/club-load/{club_id}")
    async def get_club_load(club_id: str) -> ClubLoad:
        row = None
        if _ID.fullmatch(club_id):
            async with db.connection() as conn:
                # one statement, so the counter and the ledger are read from one snapshot
                row = await (
                    await conn.execute(
                        """SELECT l.capacity, l.inside,
                                  count(v.entry_id) FILTER (WHERE v.direction = 'in')  AS admitted,
                                  count(v.entry_id) FILTER (WHERE v.direction = 'out') AS left_count
                             FROM club_load l
                             LEFT JOIN visit_ledger v ON v.club_id = l.club_id
                            WHERE l.club_id = %s
                            GROUP BY l.club_id""",
                        (club_id,),
                    )
                ).fetchone()
        if row is None:
            raise Problem(404, "club-not-found", "Club not found")
        inside, admitted, left = row["inside"], row["admitted"], row["left_count"]
        return ClubLoad(
            club_id=club_id,
            capacity=row["capacity"],
            inside=inside,
            admitted=admitted,
            left=left,
            invariant_ok=0 <= inside <= row["capacity"] and inside == admitted - left,
        )

    return api
