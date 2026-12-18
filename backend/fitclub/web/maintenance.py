"""Periodic work of an API instance: expired idempotency keys, offers, sessions and login state.

Both instances run it. Each step skips rows another transaction holds, so they do not interfere.
"""

import asyncio

from ..platform import config, db, idempotency
from ..platform.jsonlog import log
from ..realtime import feed
from . import seats


async def run_once() -> None:
    async with db.connection() as conn:
        await conn.set_autocommit(True)
        try:
            keys = await idempotency.purge(conn)
            offers = await seats.expire_offers(conn)
            for table in ("session", "revoked_token", "oidc_login", "ws_ticket"):
                await conn.execute(f"DELETE FROM {table} WHERE expires_at <= now()")  # noqa: S608 - fixed names
            await conn.execute("DELETE FROM gateway_route WHERE lease_until < now() - interval '1 minute'")
            await feed.purge(conn)
        finally:
            await conn.set_autocommit(False)
    if keys or offers:
        log("maintenance.done", expired_keys=keys, expired_offers=offers)


async def loop() -> None:
    while True:
        await asyncio.sleep(config.MAINTENANCE_PERIOD_S)
        try:
            await run_once()
        except Exception as error:  # noqa: BLE001 - the loop must survive a database restart
            log("maintenance.failed", error=type(error).__name__)
