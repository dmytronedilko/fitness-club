"""Д5.8: a cursor that is older than what the server keeps gets 410, and the client recovers.

Notifications are deleted after NOTIFICATION_RETENTION_S; the maintenance loop of the API runs every 15 s and
remembers the last deleted position (`purged_pos`). A client that was away with cursor 5 asks for `after=5`:
before the purge it gets the rows, afterwards 410 `cursor-expired`. We ask every second and note when the answer
changes, for three retention periods. Then the reference client reconnects with its old cursor: it must load
the current state (not stay stuck, not invent the missing rows) and continue from the head.
Also: a cursor from the future (`after` > head) gets 400.
"""

import asyncio
import time

import httpx
from common import (
    ORIGIN,
    WEB,
    auth,
    client,
    experiment,
    notify,
    restart_apps,
    write_csv,
    write_json,
)

RETENTIONS = (10, 20, 40)


async def trial(data, retention: int) -> dict:
    user = data.users(1)[0]
    c = client(user)
    await c.connect()
    await notify(user, 10)
    await c.wait_for(10)
    await c.close()
    c.applied = 5  # this client has shown only the first five before it went away
    c.items = [i for i in c.items if i["pos"] <= 5]
    written = time.monotonic()
    first_gone = None
    async with httpx.AsyncClient(base_url=WEB, headers={**auth(user), "Origin": ORIGIN}, timeout=10) as http:
        statuses = []
        while time.monotonic() - written < retention + 40:
            response = await http.get("/v1/me/notifications", params={"after": 5})
            statuses.append(response.status_code)
            if response.status_code == 410:
                first_gone = time.monotonic() - written
                problem = response.json()
                break
            await asyncio.sleep(1)
        future = (await http.get("/v1/me/notifications", params={"after": 999})).status_code
    await notify(user, 3)  # new rows after the purge: 11, 12, 13
    await c.reconnect()
    await c.wait_for(13)
    row = {
        "retention_s": retention,
        "status_before": sorted(set(statuses[:-1])) or [200],
        "first_410_after_s": round(first_gone, 1) if first_gone is not None else None,
        "problem_type": problem["type"].rsplit("/", 1)[-1] if first_gone is not None else "",
        "after_future_cursor": future,
        "client_resets": c.resets,
        "client_applied": c.applied,
        "client_positions_shown": f"{c.items[0]['pos']}..{c.items[-1]['pos']}" if c.items else "",
    }
    await c.close()
    return row


def main() -> None:
    with experiment("retention") as (data, out, env):
        rows = []
        try:
            for retention in RETENTIONS:
                restart_apps(NOTIFICATION_RETENTION_S=retention)
                rows.append(asyncio.run(trial(data, retention)))
                print(rows[-1], flush=True)
        finally:
            restart_apps()
        write_csv(out / "retention.csv", [{k: ("" if v is None else v) for k, v in r.items()} for r in rows])
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "maintenance_interval_s": 15,
                "rows": rows,
                "passed": all(
                    r["first_410_after_s"] is not None
                    and r["retention_s"] <= r["first_410_after_s"] <= r["retention_s"] + 16
                    and r["problem_type"] == "cursor-expired"
                    and r["after_future_cursor"] == 400
                    and r["client_resets"] == 1
                    and r["client_applied"] == 13
                    for r in rows
                ),
            },
        )


if __name__ == "__main__":
    main()
