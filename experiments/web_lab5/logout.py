"""О5.1: logging out closes the connections of that session with 1008, and only those.

20 users with a cookie session and 20 with a JWT each hold one connection through nginx. The route of logout writes
the event `session.ended` into the outbox in the transaction that ends the session; the publisher passes it to the
topic, every gateway reads it and closes the connection that carries the session. We measure the time from the
answer to the logout request to the moment the client sees the close code. Then the same with the publisher
stopped: the signal waits in the outbox, and the gateway closes the connection by itself at its next check of the
session (the check is made at every heartbeat). Last, 20 tickets are asked for before the logout and used after it.
"""

import asyncio
import random
import statistics
import time

import httpx
from common import (
    ORIGIN,
    WEB,
    LiveClient,
    auth,
    client,
    experiment,
    gateways,
    percentile,
    refused_after_logout,
    sh,
    write_csv,
    write_json,
)

from fitclub.web import tokens

COMPOSE = ("docker", "compose", "--profile", "core", "--profile", "rt")


async def closed_after(c, started: float, limit: float = 40) -> float | None:
    while time.monotonic() - started < limit:
        if c.closed_with is not None:
            return time.monotonic() - started
        await asyncio.sleep(0.01)
    return None


async def trial(kind: str, users: list[str]) -> dict:
    clients = []
    for user in users:
        if kind == "jwt":
            headers = {"Authorization": "Bearer " + tokens.issue(user)[0]}
            c = LiveClient(api=WEB, headers=headers, origin=ORIGIN)
        else:
            headers = auth(user)
            c = client(user)
        await c.connect()
        clients.append((c, headers))
    random.seed(5)

    async def one(c, headers: dict) -> float | None:
        # every user logs out at his own moment, so that the phase of the publisher's polling is not the same for all
        await asyncio.sleep(random.uniform(0, 5))
        async with httpx.AsyncClient(base_url=WEB, timeout=10) as http:
            assert (await http.post("/v1/auth/logout", headers=headers)).status_code == 204
        answered = time.monotonic()
        waited = await closed_after(c, answered)
        return waited

    times = await asyncio.gather(*(one(c, h) for c, h in clients))
    codes = [c.closed_with for c, _ in clients]
    for c, _ in clients:
        await c.close()
    waited = [t for t in times if t is not None]
    return {
        "case": kind,
        "connections": len(users),
        "closed_with_1008": sum(1 for code in codes if code == 1008),
        "min_s": round(min(waited), 3) if waited else None,
        "median_s": round(statistics.median(waited), 3) if waited else None,
        "p95_s": round(percentile(waited, 95), 3) if waited else None,
        "max_s": round(max(waited), 3) if waited else None,
    }


def main() -> None:
    with experiment("logout") as (data, out, env):
        gateways(data)
        rows = [asyncio.run(trial("cookie", data.users(20))), asyncio.run(trial("jwt", data.users(20)))]
        print(rows, flush=True)
        # the signal cannot be published: the safety net of the gateway closes the connections
        sh(*COMPOSE, "stop", "publisher")
        try:
            rows.append(
                {**asyncio.run(trial("cookie, publisher stopped", data.users(10))), "case": "cookie, publisher stopped"}
            )
        finally:
            sh(*COMPOSE, "up", "-d", "--no-deps", "publisher")
        print(rows[-1], flush=True)
        used = asyncio.run(refused_after_logout(data.users(20)))
        write_csv(out / "closing.csv", rows)
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "cases": rows,
                "tickets_asked_before_logout_refused_after": used,
                "heartbeat_s": 15,
                "passed": all(r["closed_with_1008"] == r["connections"] for r in rows)
                and used == {"asked": 20, "refused": 20},
            },
        )


if __name__ == "__main__":
    main()
