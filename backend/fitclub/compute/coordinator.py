"""Who owns the role of the seat allocator and what the resource has accepted (DPC lab 6, O6.1 and O6.3).

GET /v1/coordinator    the owner of the etcd key and its generation, the generation registered on the resource
GET /v1/history        the history of the operations on the resource, in the order of commits
GET /v1/history/check  the invariants over the whole history (as `python -m fitclub.coordination.check`)
"""

import asyncio
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query

from ..coordination import check, resource
from ..coordination.etcd import Etcd
from ..platform import auth, config, db
from ..platform.problems import Problem


def _iso(value: Any) -> str | None:
    return value.isoformat(timespec="milliseconds") if value is not None else None


def _owner() -> dict[str, Any] | None:
    try:
        return Etcd(config.ETCD_URL, timeout_s=1.0).get(config.ROLE_KEY)
    except OSError as error:
        raise Problem(
            503, "etcd-unreachable", "The coordination service does not answer", type(error).__name__
        ) from error


def history_view(row: dict[str, Any]) -> dict[str, Any]:
    view = {key: row[key] for key in row if key not in {"at", "assignment_id"}}
    view["at"] = _iso(row["at"])
    view["assignment_id"] = str(row["assignment_id"]) if row["assignment_id"] else None
    return view


def router() -> APIRouter:
    api = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])

    @api.get("/coordinator")
    async def coordinator() -> dict[str, Any]:
        stored = await asyncio.to_thread(_owner)
        async with db.connection() as conn:
            newest = await resource.current_generation(conn)
            registered = await (
                await conn.execute("SELECT owner, registered_at FROM seat_generation WHERE generation = %s", (newest,))
            ).fetchone()
        return {
            "role": config.ROLE_KEY,
            "owner": stored["value"] if stored else None,
            "generation": stored["create_revision"] if stored else None,
            "lease_ttl_s": config.LEASE_TTL_S,
            "registered": (
                {"generation": newest, "owner": registered["owner"], "at": _iso(registered["registered_at"])}
                if registered
                else None
            ),
        }

    @api.get("/history")
    async def history(
        limit: Annotated[int, Query(ge=1, le=1000)] = 100, after: Annotated[int, Query(ge=0)] = 0
    ) -> dict[str, Any]:
        rows = await check.read_history(limit, after)
        return {"items": [history_view(row) for row in rows]}

    @api.get("/history/check")
    async def history_check(after: Annotated[int, Query(ge=0)] = 0) -> dict[str, Any]:
        rows = await check.read_history()
        problems = check.verify(rows, after)
        return {"operations": len(rows), "ok": not problems, "violations": problems}

    return api
