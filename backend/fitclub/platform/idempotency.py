"""Idempotency-Key for operations that must not happen twice (Web lab 2, О2.2).

Everything happens in one database transaction: the key is claimed, the domain change is made and
the answer is stored, then all three are committed together. A crash before the commit leaves
nothing behind and a retry runs normally; a crash after it leaves the answer for the retry.

While the first request is still running, its row is not visible to anybody else. That a key is
"being processed" is therefore detected by a transaction-level advisory lock on the key, taken
without waiting.
"""

import hashlib
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from . import config
from .problems import Problem

_KEY = re.compile(r"[\x21-\x7e]{8,128}")

# Refusals by a domain rule are final answers of the operation and are replayed like a success.
# Anything else (a timeout, a crash) rolls the whole transaction back, including the key.
_STORED_REFUSALS = frozenset({404, 409})


@dataclass(frozen=True)
class Answer:
    status: int
    body: Any
    headers: dict[str, str]


@dataclass(frozen=True)
class Outcome:
    answer: Answer
    replayed: bool


def check_key(value: str | None) -> str:
    if value is None:
        raise Problem(
            400, "idempotency-key-required", "Idempotency-Key is required", "Send a new UUID with every new operation"
        )
    if not _KEY.fullmatch(value):
        raise Problem(400, "idempotency-key-invalid", "Idempotency-Key must be 8-128 visible ASCII characters")
    return value


def fingerprint(body: BaseModel) -> str:
    """Hash of what the request means, not of how it was written.

    The body is hashed after validation and without default values, with sorted keys: reordered
    fields, spaces and an explicitly sent default give the same fingerprint, and an optional field
    added to the API later does not change the fingerprints of older requests.
    """
    canonical = json.dumps(
        body.model_dump(mode="json", exclude_defaults=True), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


async def execute(
    conn: AsyncConnection,
    *,
    user_id: str,
    operation: str,
    key: str,
    body_fingerprint: str,
    instance: str,
    work: Callable[[], Awaitable[Answer]],
) -> Outcome:
    """Run `work` at most once for this key and return its answer, stored or fresh."""
    ident = {"user": user_id, "operation": operation, "key": key}
    async with conn.transaction():
        lock = await (
            await conn.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0)) AS taken",
                (json.dumps([user_id, operation, key]),),
            )
        ).fetchone()
        if not lock["taken"]:
            raise Problem(
                409,
                "idempotency-key-in-progress",
                "A request with this Idempotency-Key is still being processed",
                headers={"Retry-After": "1"},
            )

        # One statement claims the key: a new row, or an expired row taken over. No row back means
        # a live row exists. There is no separate "does it exist?" check that could race.
        claimed = await (
            await conn.execute(
                """INSERT INTO idempotency_key AS k (user_id, operation, key, fingerprint, state, expires_at)
                   VALUES (%(user)s, %(operation)s, %(key)s, %(fingerprint)s, 'processing',
                           now() + make_interval(secs => %(ttl)s))
                   ON CONFLICT (user_id, operation, key) DO UPDATE
                      SET fingerprint = excluded.fingerprint, state = 'processing', status_code = NULL,
                          response = NULL, headers = NULL, created_at = now(), expires_at = excluded.expires_at
                    WHERE k.expires_at <= now()
                   RETURNING 1""",
                ident | {"fingerprint": body_fingerprint, "ttl": config.IDEMPOTENCY_TTL_S},
            )
        ).fetchone()

        if claimed is None:
            row = await (
                await conn.execute(
                    """SELECT fingerprint, status_code, response, headers FROM idempotency_key
                        WHERE user_id = %(user)s AND operation = %(operation)s AND key = %(key)s""",
                    ident,
                )
            ).fetchone()
            if row["fingerprint"] != body_fingerprint:
                raise Problem(
                    422,
                    "idempotency-key-reused",
                    "This Idempotency-Key was already used with another request body",
                    "Use a new key for a new operation",
                )
            return Outcome(Answer(row["status_code"], row["response"], row["headers"]), replayed=True)

        try:
            async with conn.transaction():  # a savepoint: a refusal undoes the work but keeps the key
                answer = await work()
        except Problem as refusal:
            if refusal.status not in _STORED_REFUSALS:
                raise
            answer = Answer(refusal.status, refusal.body(instance), refusal.headers)

        await conn.execute(
            """UPDATE idempotency_key
                  SET state = 'completed', status_code = %(status)s, response = %(response)s, headers = %(headers)s
                WHERE user_id = %(user)s AND operation = %(operation)s AND key = %(key)s""",
            ident | {"status": answer.status, "response": Jsonb(answer.body), "headers": Jsonb(answer.headers)},
        )
    return Outcome(answer, replayed=False)


async def purge(conn: AsyncConnection, batch: int = 500) -> int:
    """Delete expired keys in batches, each in its own short transaction. Returns how many."""
    total = 0
    while True:
        async with conn.transaction():
            cursor = await conn.execute(
                """DELETE FROM idempotency_key
                    WHERE (user_id, operation, key) IN (
                          SELECT user_id, operation, key FROM idempotency_key
                           WHERE expires_at <= now()
                           ORDER BY expires_at
                           LIMIT %s
                           FOR UPDATE SKIP LOCKED)""",
                (batch,),
            )
        total += cursor.rowcount
        if cursor.rowcount < batch:
            return total
