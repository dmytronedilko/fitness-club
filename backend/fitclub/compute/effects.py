"""The receiver of effects (DPC lab 3, О3.3).

An executor of Ray does not touch the resource. It does the slow check and hands the effect over to
this receiver, with the key `entry_id` that is the same in every attempt of the task. The receiver
makes the three things that must not be separated in ONE transaction:

1. it claims the key in `entry_effect` (`INSERT ... ON CONFLICT DO NOTHING`): a second delivery of the
   same effect finds the key taken and returns the stored decision, nothing else changes;
2. it changes the resource: `club_load.inside`, `club_pass.entries_left`, `visit_ledger`;
3. it records the decision in `entry_effect` and the final state in `entry_request`.

If anything fails the whole transaction is rolled back, the claim too, and the next attempt starts clean.
"""

import asyncio
import re
from collections import Counter
from dataclasses import dataclass
from typing import Annotated

from fastapi import APIRouter, Depends
from psycopg import AsyncConnection, errors
from pydantic import BaseModel, ConfigDict, Field

from ..domain import turnstile as rules
from ..domain.turnstile import Direction, State
from ..platform import auth, config, db, metrics
from ..platform.problems import Problem
from . import store

APPLIED, REJECTED = "applied", "rejected"
_ID = re.compile(r"^[A-Za-z0-9_-]{1,128}$")

CLAIM = "INSERT INTO entry_effect (entry_id) VALUES (%s) ON CONFLICT (entry_id) DO NOTHING RETURNING entry_id"
STORED = "SELECT decision, reason FROM entry_effect WHERE entry_id = %s"
READ_REQUEST = "SELECT member_id, club_id, direction, state FROM entry_request WHERE entry_id = %s FOR UPDATE"
RECORD_DECISION = (
    "UPDATE entry_effect SET decision = %s, reason = %s, recorded_at = clock_timestamp() WHERE entry_id = %s"
)


@dataclass(frozen=True)
class Receipt:
    entry_id: str
    decision: str
    reason: str | None
    replayed: bool


async def receive(conn: AsyncConnection, entry_id: str) -> Receipt:
    """Accept the effect of `entry_id` exactly once. `conn` is a connection with dict rows."""
    async with conn.transaction():
        try:
            claimed = await (await conn.execute(CLAIM, (entry_id,))).fetchone()
        except errors.ForeignKeyViolation as exc:
            raise Problem(404, "entry-not-found", "Entry request not found") from exc
        if claimed is None:
            # someone committed this effect before: hand out its decision, change nothing
            stored = await (await conn.execute(STORED, (entry_id,))).fetchone()
            return Receipt(entry_id, stored["decision"], stored["reason"], replayed=True)

        request = await (await conn.execute(READ_REQUEST, (entry_id,))).fetchone()
        if State(request["state"]) in rules.TERMINAL:
            # the request was closed by something else (for example a restart): no effect may appear now
            raise Problem(409, "entry-closed", "The request is already in a final state")
        direction = Direction(request["direction"])

        pass_row = await (await conn.execute(store.READ_PASS, (request["member_id"],))).fetchone()
        reason = rules.membership_refusal(direction, pass_row["entries_left"] if pass_row else None)
        if reason is None:
            load = await (await conn.execute(store.LOCK_LOAD, (request["club_id"],))).fetchone()
            reason = rules.occupancy_refusal(direction, load["capacity"], load["inside"])
        if reason is None and direction is Direction.IN:
            if await (await conn.execute(store.DEBIT, (request["member_id"],))).fetchone() is None:
                reason = rules.NO_VISITS_LEFT

        if reason is not None:
            await conn.execute(RECORD_DECISION, (REJECTED, reason, entry_id))
            await conn.execute(store.FINISH, (State.REJECTED, reason, entry_id))
            return Receipt(entry_id, REJECTED, reason, replayed=False)

        await conn.execute(store.MOVE, (rules.delta(direction), request["club_id"]))
        await conn.execute(store.RECORD, (entry_id, request["member_id"], request["club_id"], direction))
        await conn.execute(RECORD_DECISION, (APPLIED, None, entry_id))
        await conn.execute(store.FINISH, (State.DONE, None, entry_id))
        return Receipt(entry_id, APPLIED, None, replayed=False)


class EffectIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    check_ms: Annotated[float, Field(ge=0, description="How long the slow membership check took")]


class EffectOut(BaseModel):
    entry_id: str
    decision: str
    reason: str | None
    replayed: bool


class Receiver:
    def __init__(self) -> None:
        self.counts: Counter[str] = Counter()

    def register_metrics(self) -> None:
        metrics.gauge("effects_applied", lambda: self.counts[APPLIED])
        metrics.gauge("effects_rejected", lambda: self.counts[REJECTED])
        metrics.gauge("effects_replayed", lambda: self.counts["replayed"])
        metrics.gauge("receiver_delay_ms", lambda: config.RECEIVER_DELAY_MS)


def router(receiver: Receiver) -> APIRouter:
    api = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])

    @api.put("/effects/{entry_id}")
    async def put_effect(entry_id: str, body: EffectIn) -> EffectOut:
        if not _ID.fullmatch(entry_id):
            raise Problem(404, "entry-not-found", "Entry request not found")
        if config.RECEIVER_DELAY_MS:
            # a slow receiver (D3.4): no connection and no lock is held while it "works"
            await asyncio.sleep(config.RECEIVER_DELAY_MS / 1000)
        async with db.connection() as conn:
            receipt = await receive(conn, entry_id)
        receiver.counts["replayed" if receipt.replayed else receipt.decision] += 1
        return EffectOut(
            entry_id=receipt.entry_id, decision=receipt.decision, reason=receipt.reason, replayed=receipt.replayed
        )

    return api
