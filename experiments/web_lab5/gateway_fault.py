"""О5.3 with a fault: a gateway dies while notifications are being delivered.

20 users (10 on gateway-a, 10 on gateway-b, connected through nginx would hide the choice, so they connect to the
gateway directly and come back through nginx). Each gets 40 notifications, 4 per second. After 4 seconds
gateway-a is killed (`docker kill`: no close frame, no withdrawn routes). A client whose connection broke tries
to reconnect through nginx every second; nginx sends it to the gateway that is alive. At the end every client must
have applied positions 1..40 exactly once. We report the longest pause between two applied positions, how many
clients had to read the feed to fill a gap, and how many frames they dropped as repeats.
"""

import asyncio
import time

from common import (
    COMPOSE,
    WS_A,
    WS_B,
    client,
    experiment,
    gateways,
    notify,
    sh,
    write_csv,
    write_json,
)

PER_USER, RATE, KILL_AFTER = 40, 4, 4


async def keep_connected(c, stop: asyncio.Event) -> None:
    """The reconnect loop of an application: when the connection is gone, come back through nginx."""
    while not stop.is_set():
        if not c.connected:
            try:
                c.gateway = None
                await c.reconnect()
            except Exception:  # noqa: BLE001 - the proxy may still point at the dead gateway for a few seconds
                await asyncio.sleep(1)
        await asyncio.sleep(0.2)


async def scenario(data) -> list[dict]:
    on_a, on_b = data.users(10), data.users(10)
    clients = [(u, client(u, gateway=WS_A)) for u in on_a] + [(u, client(u, gateway=WS_B)) for u in on_b]
    for _, c in clients:
        await c.connect()
    stop = asyncio.Event()
    keepers = [asyncio.create_task(keep_connected(c, stop)) for _, c in clients]

    async def killer() -> float:
        await asyncio.sleep(KILL_AFTER)
        sh(*COMPOSE, "--profile", "rt", "kill", "gateway-a")
        return time.time()

    killed_task = asyncio.create_task(killer())
    await asyncio.gather(*(notify(u, PER_USER, rate=RATE) for u, _ in clients))
    killed_at = await killed_task
    for _, c in clients:
        await c.wait_for(PER_USER, 60)
    stop.set()
    await asyncio.gather(*keepers)
    rows = []
    for group, members in (("were on gateway-a (killed)", clients[:10]), ("were on gateway-b", clients[10:])):
        pauses = []
        for _, c in members:
            times = sorted(c.arrived.values())
            pauses.append(max(b - a for a, b in zip(times, times[1:], strict=False)))
        rows.append(
            {
                "clients": group,
                "count": len(members),
                "applied_1_to_40_exactly_once": sum(
                    1 for _, c in members if [i["pos"] for i in c.items] == list(range(1, PER_USER + 1))
                ),
                "longest_pause_s_max": round(max(pauses), 2),
                "longest_pause_s_median": round(sorted(pauses)[len(pauses) // 2], 2),
                "clients_that_read_the_feed_for_a_gap": sum(1 for _, c in members if c.gaps_read or c.resets),
                "repeats_dropped": sum(c.repeats_dropped for _, c in members),
                "reconnects": sum(c.connects - 1 for _, c in members),
            }
        )
    rows.append({"clients": f"killed at t={killed_at - clients[0][1].arrived[1]:.1f} s after the first frame"})
    for _, c in clients:
        await c.close()
    return rows


def main() -> None:
    with experiment("gateway-fault") as (data, out, env):
        gateways(data)
        try:
            rows = asyncio.run(scenario(data))
        finally:
            gateways(data)
        for row in rows:
            print(row, flush=True)
        keys = list(rows[0])
        write_csv(out / "groups.csv", [{k: r.get(k, "") for k in keys} for r in rows[:2]])
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "notifications_per_user": PER_USER,
                "groups": rows,
                "passed": all(r["applied_1_to_40_exactly_once"] == r["count"] for r in rows[:2]),
            },
        )


if __name__ == "__main__":
    main()
