"""Д5.1 and Д5.2: the registry "user - gateway" with a lease, routed delivery, and presence.

A. Fanout (every gateway reads every event) against routed (a router copies an event only to the gateways that
   hold a connection of the user): 10 users on gateway-a, 10 on gateway-b, 10 notifications each.
B. Removing a route with a delay. A client leaves cleanly and 100 notifications arrive while it is away. With
   ROUTE_REMOVAL=lease the route lives until its lease ends, so the router keeps sending to the gateway; with
   immediate it stops at once. Then the client comes back and must have all positions in both cases.
C. Presence (GET /v1/presence, staff): how long after a gateway is killed (no chance to withdraw its routes) the
   user is still shown as present, for three lease values; a clean stop for comparison.
"""

import asyncio
import time

import httpx
from common import (
    COMPOSE,
    GATEWAY_A,
    GATEWAY_B,
    WEB,
    WS_A,
    WS_B,
    auth,
    client,
    experiment,
    gateway_metrics,
    gateways,
    latencies_ms,
    notify,
    percentile,
    sh,
    wait_ready,
    write_csv,
    write_json,
)


def events(base: str) -> dict[str, float]:
    return gateway_metrics(base)


async def part_a(data, mode: str) -> dict:
    on_a, on_b = data.users(10), data.users(10)
    clients = [(u, client(u, gateway=WS_A)) for u in on_a] + [(u, client(u, gateway=WS_B)) for u in on_b]
    for _, c in clients:
        await c.connect()
    await asyncio.sleep(1)
    before = (events(GATEWAY_A), events(GATEWAY_B))
    results = await asyncio.gather(*(notify(u, 10, rate=5) for u in on_a + on_b))
    committed = dict(zip(on_a + on_b, results, strict=True))
    for _, c in clients:
        await c.wait_for(10, 20)
    await asyncio.sleep(1)
    after = (events(GATEWAY_A), events(GATEWAY_B))
    latency = [ms for u, c in clients for ms in latencies_ms(c.arrived, committed[u])]
    row = {
        "mode": mode,
        "events_read_by_gateway_a": int(
            after[0]["gateway_events_received_total"] - before[0]["gateway_events_received_total"]
        ),
        "events_read_by_gateway_b": int(
            after[1]["gateway_events_received_total"] - before[1]["gateway_events_received_total"]
        ),
        "frames_queued_a": int(after[0]["gateway_frames_queued_total"] - before[0]["gateway_frames_queued_total"]),
        "frames_queued_b": int(after[1]["gateway_frames_queued_total"] - before[1]["gateway_frames_queued_total"]),
        "clients_complete": sum(1 for _, c in clients if [i["pos"] for i in c.items] == list(range(1, 11))),
        "clients": len(clients),
        "latency_p50_ms": round(percentile(latency, 50)),
        "latency_p95_ms": round(percentile(latency, 95)),
    }
    for _, c in clients:
        await c.close()
    return row


async def part_b(data, removal: str) -> dict:
    users = data.users(10)
    clients = [client(u, gateway=WS_A) for u in users]
    for c in clients:
        await c.connect()
    for u in users:
        await notify(u)
    for c in clients:
        await c.wait_for(1)
        await c.close()
    await asyncio.sleep(1)  # the gateway has written "0 connections"
    before = events(GATEWAY_A)["gateway_events_received_total"]
    await asyncio.gather(*(notify(u, 10) for u in users))
    await asyncio.sleep(2)
    received = int(events(GATEWAY_A)["gateway_events_received_total"] - before)
    for c in clients:
        await c.reconnect()
    for c in clients:
        await c.wait_for(11, 20)
    complete = sum(1 for c in clients if c.applied == 11)
    for c in clients:
        await c.close()
    return {
        "route_removal": removal,
        "notifications_while_away": 100,
        "events_sent_to_gateway_a": received,
        "clients_back_with_all_positions": f"{complete} of {len(clients)}",
    }


def present(staff: dict, users: list[str]) -> int:
    items = httpx.get(f"{WEB}/v1/presence", headers=staff, timeout=10).json()["items"]
    return sum(1 for item in items if item["user_id"] in users)


async def part_c(data, lease: int, how: str) -> dict:
    staff = auth(data.staff())
    users = data.users(5)
    clients = [client(u, gateway=WS_A) for u in users]
    for c in clients:
        await c.connect()
    await asyncio.sleep(1)
    shown_before = present(staff, users)
    started = time.monotonic()
    sh(*COMPOSE, "--profile", "rt", "kill" if how == "kill" else "stop", "gateway-a")
    stopped = time.monotonic() - started
    gone_after = None
    while time.monotonic() - started < lease * 3 + 5:
        if present(staff, users) == 0:
            gone_after = time.monotonic() - started
            break
        await asyncio.sleep(0.25)
    for c in clients:
        await c.close()
    return {
        "case": f"{how}, lease {lease} s",
        "shown_before": shown_before,
        "command_took_s": round(stopped, 1),
        "presence_gone_after_s": round(gone_after, 1) if gone_after is not None else None,
        "limit_s": lease,
    }


def main() -> None:
    with experiment("routing") as (data, out, env):
        a_rows, b_rows, c_rows = [], [], []
        try:
            for mode in ("fanout", "routed"):
                gateways(data, DELIVERY=mode)
                a_rows.append(asyncio.run(part_a(data, mode)))
                print(a_rows[-1], flush=True)
            for removal in ("lease", "immediate"):
                gateways(data, DELIVERY="routed", ROUTE_REMOVAL=removal, ROUTE_LEASE_S=6)
                b_rows.append(asyncio.run(part_b(data, removal)))
                print(b_rows[-1], flush=True)
            for lease, how in ((3, "kill"), (6, "kill"), (12, "kill"), (6, "stop")):
                gateways(data, ROUTE_LEASE_S=lease)
                c_rows.append(asyncio.run(part_c(data, lease, how)))
                print(c_rows[-1], flush=True)
        finally:
            gateways(data)
            wait_ready(GATEWAY_A, GATEWAY_B)
        write_csv(out / "delivery_modes.csv", a_rows)
        write_csv(out / "route_removal.csv", b_rows)
        write_csv(out / "presence.csv", [{k: ("" if v is None else v) for k, v in r.items()} for r in c_rows])
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "delivery_modes": a_rows,
                "route_removal": b_rows,
                "presence": c_rows,
                "passed": all(r["clients_complete"] == r["clients"] for r in a_rows)
                and all(r["clients_back_with_all_positions"] == "10 of 10" for r in b_rows)
                and all(r["presence_gone_after_s"] is not None for r in c_rows),
            },
        )


if __name__ == "__main__":
    main()
