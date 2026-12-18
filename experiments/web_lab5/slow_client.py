"""Д5.6: a client that does not keep up is closed with 1013 and its buffer stays within the limit.

The connection of a client has a queue of WS_BUFFER frames. We connect two users to gateway-a: an observer who
reads normally, and a slow one whose receive buffer is tiny and who stops reading after the first notification.
The slow user gets notifications of 60 000 bytes as fast as the database commits them; the observer gets small
ones at the same time. We stop when the gateway counts the slow connection as closed, and read: how many
notifications were written by then, the largest queue the gateway ever had, whether the observer lost anything,
and what the slow client has after it connects again (it must apply every position once, from the feed).
Three sizes of the queue show that the limit is the setting, not a fixed number.
"""

import asyncio

from common import (
    GATEWAY_A,
    WS_A,
    WS_B,
    client,
    experiment,
    gateway_metrics,
    gateways,
    latencies_ms,
    notify,
    percentile,
    raw_connect,
    ticket_for,
    write_csv,
    write_json,
)

SIZES = (16, 64, 256)
PAD = 60_000
LIMIT = 600


async def trial(data, buffer: int) -> dict:
    slow_user, watcher = data.users(2)
    owner = client(
        slow_user, gateway=WS_B
    )  # the real client of the slow user: it has applied position 1, then goes away
    normal = client(watcher, gateway=WS_A)
    await owner.connect()
    await normal.connect()
    await notify(slow_user)
    await owner.wait_for(1)
    await owner.close()
    # what stays on gateway-a is a connection whose reader never takes anything from the socket
    sock = raw_connect(8091, await ticket_for(slow_user), receive_buffer=2048)
    before = gateway_metrics(GATEWAY_A)["gateway_closed_slow_total"]
    written, committed = 0, {}
    while written < LIMIT:
        await notify(slow_user, pad=PAD)
        committed.update(await notify(watcher))
        written += 1
        if gateway_metrics(GATEWAY_A)["gateway_closed_slow_total"] > before:
            break
    await normal.wait_for(written, 20)
    metrics = gateway_metrics(GATEWAY_A)
    sock.close()
    head_slow = written + 1
    await owner.reconnect()
    await owner.wait_for(head_slow, 30)
    latency = latencies_ms(normal.arrived, committed)
    row = {
        "ws_buffer": buffer,
        "notifications_written_until_closed": written,
        "closed_as_too_slow": int(metrics["gateway_closed_slow_total"] - before),
        "queue_depth_max_seen": int(metrics["gateway_queue_depth_max"]),
        "queue_within_limit": metrics["gateway_queue_depth_max"] <= buffer,
        "observer_applied_all_once": [i["pos"] for i in normal.items] == list(range(1, written + 1)),
        "observer_p95_ms": round(percentile(latency, 95)),
        "slow_client_head": head_slow,
        "slow_client_applied_after_reconnect": owner.applied,
        "slow_client_positions_contiguous": [i["pos"] for i in owner.items] == list(range(1, head_slow + 1)),
    }
    await owner.close()
    await normal.close()
    return row


def main() -> None:
    with experiment("slow-client") as (data, out, env):
        rows = []
        try:
            for size in SIZES:
                gateways(data, WS_BUFFER=size)
                rows.append(asyncio.run(trial(data, size)))
                print(rows[-1], flush=True)
        finally:
            gateways(data)
        write_csv(out / "sizes.csv", rows)
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "pad_bytes": PAD,
                "rows": rows,
                "passed": all(
                    r["closed_as_too_slow"] == 1
                    and r["queue_within_limit"]
                    and r["observer_applied_all_once"]
                    and r["slow_client_positions_contiguous"]
                    and r["slow_client_applied_after_reconnect"] == r["slow_client_head"]
                    for r in rows
                ),
            },
        )


if __name__ == "__main__":
    main()
