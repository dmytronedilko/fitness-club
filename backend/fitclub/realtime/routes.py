"""Registry "user - gateway" with a lease (Web lab 5, Д5.1) and presence (Д5.2).

A gateway writes a route when its first connection of a user opens and renews the lease of every route it holds
while the connections stay. A route that is not renewed simply expires: nobody has to delete it, so a gateway
that was killed leaves no route that lives longer than ROUTE_LEASE_S. The router reads valid routes; presence
is the same table seen by people.
"""

import asyncio

from psycopg import AsyncConnection

from ..platform import config, db
from ..platform.jsonlog import log
from .hub import Hub


async def _upsert(conn: AsyncConnection, gateway: str, user_id: str, connections: int) -> None:
    await conn.execute(
        """INSERT INTO gateway_route (gateway, user_id, connections, lease_until)
           SELECT %s, id, %s, now() + make_interval(secs => %s) FROM app_user WHERE id = %s
           ON CONFLICT (gateway, user_id) DO UPDATE
              SET connections = excluded.connections, lease_until = excluded.lease_until""",
        (gateway, connections, config.ROUTE_LEASE_S, user_id),
    )


async def changed(hub: Hub, user_id: str) -> None:
    """The number of connections of the user on this gateway changed: write it at once."""
    count = len(hub.by_user.get(user_id, ()))
    async with db.connection() as conn:
        await _upsert(conn, config.INSTANCE, user_id, count)


async def renew_forever(hub: Hub) -> None:
    """Renew the leases of the routes that have connections, three times per lease."""
    while True:
        await asyncio.sleep(config.ROUTE_LEASE_S / 3)
        try:
            users = list(hub.users())
            if users:
                async with db.connection() as conn:
                    await conn.execute(
                        """UPDATE gateway_route SET lease_until = now() + make_interval(secs => %s)
                            WHERE gateway = %s AND user_id = ANY(%s)""",
                        (config.ROUTE_LEASE_S, config.INSTANCE, users),
                    )
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 - a database restart must not stop the renewal
            log("gateway.route_renew_failed", error=type(error).__name__)


async def withdraw_all() -> None:
    """A gateway that stops cleanly gives its routes back at once."""
    async with db.connection() as conn:
        await conn.execute("DELETE FROM gateway_route WHERE gateway = %s", (config.INSTANCE,))


async def gateways_of(conn: AsyncConnection, user_id: str, removal: str) -> list[str]:
    """Gateways with a valid route. removal=lease: a route is valid until its lease ends, even with no connections;
    removal=immediate: a route with no connections is not used."""
    rows = await (
        await conn.execute(
            """SELECT gateway FROM gateway_route
                WHERE user_id = %s AND lease_until > now() AND (%s = 'lease' OR connections > 0)""",
            (user_id, removal),
        )
    ).fetchall()
    return [row["gateway"] for row in rows]
