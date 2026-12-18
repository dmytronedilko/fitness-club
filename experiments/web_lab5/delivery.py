"""О5.2, Д5.3: delivery through two gateways to WebSocket and SSE clients.

30 users: ten have one WebSocket client on gateway-a, ten on gateway-b, ten have two clients, one on each gateway
(the same user, two gateways). Five of the users of the first group also hold an SSE connection through nginx.
Every user gets 10 notifications, 5 per second, written by the same transaction that writes their feed row (the
worker does the same for real events). We check that every client applied positions 1..10 exactly once and measure
the time from the commit of a notification to the moment the client has applied it.
"""

import asyncio
import statistics

from common import (
    GATEWAY_A,
    GATEWAY_B,
    WS_A,
    WS_B,
    SseClient,
    client,
    experiment,
    gateway_metrics,
    gateways,
    latencies_ms,
    notify,
    percentile,
    write_csv,
    write_json,
)

PER_USER = 10
RATE = 5


async def scenario(data) -> list[dict]:
    only_a, only_b, both = data.users(10), data.users(10), data.users(10)
    clients: list[tuple[str, str, object]] = []  # (group, user, client)
    for user in only_a:
        clients.append(("ws, gateway-a", user, client(user, gateway=WS_A)))
    for user in only_b:
        clients.append(("ws, gateway-b", user, client(user, gateway=WS_B)))
    for user in both:
        clients.append(("ws, two gateways: a", user, client(user, gateway=WS_A)))
        clients.append(("ws, two gateways: b", user, client(user, gateway=WS_B)))
    for _, _, c in clients:
        await c.connect()
    sse = [(user, SseClient(user)) for user in only_a[:5]]
    for _, s in sse:
        await s.start()
    before = [gateway_metrics(GATEWAY_A), gateway_metrics(GATEWAY_B)]

    committed = {}
    for user, result in zip(
        only_a + only_b + both,
        await asyncio.gather(*(notify(u, PER_USER, rate=RATE) for u in only_a + only_b + both)),
        strict=True,
    ):
        committed[user] = result
    for _, _, c in clients:
        await c.wait_for(PER_USER, 20)
    for _, s in sse:
        await s.wait_for(PER_USER, 20)

    rows = []
    groups = sorted({g for g, _, _ in clients})
    for group in groups:
        members = [(u, c) for g, u, c in clients if g == group]
        latency = [ms for u, c in members for ms in latencies_ms(c.arrived, committed[u])]
        rows.append(_row(group, members, latency, lambda c: [i["pos"] for i in c.items], lambda c: c.repeats_dropped))
    sse_latency = [ms for u, s in sse for ms in latencies_ms(s.arrived, committed[u])]
    rows.append(_row("sse, through nginx", sse, sse_latency, lambda s: sorted(s.arrived), lambda s: 0))
    after = [gateway_metrics(GATEWAY_A), gateway_metrics(GATEWAY_B)]
    for _, _, c in clients:
        await c.close()
    for _, s in sse:
        await s.stop()
    rows.append(
        {
            "group": "gateways (events read / frames queued)",
            "clients": 2,
            "complete_exactly_once": "",
            "repeats_dropped": "",
            "latency_p50_ms": "",
            "latency_p95_ms": "",
            "latency_max_ms": "",
            "note": "; ".join(
                f"{name}: read {int(a['gateway_events_received_total'] - b['gateway_events_received_total'])}, "
                f"queued {int(a['gateway_frames_queued_total'] - b['gateway_frames_queued_total'])}"
                for name, a, b in zip(("gateway-a", "gateway-b"), after, before, strict=True)
            ),
        }
    )
    return rows


def _row(group, members, latency, positions, repeats) -> dict:
    complete = sum(1 for _, c in members if positions(c) == list(range(1, PER_USER + 1)))
    return {
        "group": group,
        "clients": len(members),
        "complete_exactly_once": complete,
        "repeats_dropped": sum(repeats(c) for _, c in members),
        "latency_p50_ms": round(statistics.median(latency)),
        "latency_p95_ms": round(percentile(latency, 95)),
        "latency_max_ms": round(max(latency)),
        "note": "",
    }


def main() -> None:
    with experiment("delivery") as (data, out, env):
        gateways(data)
        rows = asyncio.run(scenario(data))
        for row in rows:
            print(row, flush=True)
        write_csv(out / "groups.csv", rows)
        client_rows = [r for r in rows if r["clients"] and r["complete_exactly_once"] != ""]
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "users": 30,
                "notifications_per_user": PER_USER,
                "rate_per_user_per_second": RATE,
                "groups": rows,
                "passed": all(r["complete_exactly_once"] == r["clients"] for r in client_rows),
            },
        )


if __name__ == "__main__":
    main()
