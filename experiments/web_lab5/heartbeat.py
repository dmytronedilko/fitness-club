"""Д5.5: heartbeat against proxy_read_timeout, and finding a connection whose peer is gone.

nginx closes a proxied connection after `proxy_read_timeout` (60 s) without a byte from the gateway. Three cases:
1. heartbeat 15 s (the default): a connection through nginx that gets no notifications stays open for 100 s;
2. heartbeat off (WS_HEARTBEAT_S=0, no application frames and no protocol pings): nginx closes it after 60 s;
3. heartbeat 15 s, but the peer does not answer (the client stops reading): the gateway notices by the unanswered
   protocol ping (interval 15 s + timeout 10 s) and frees the connection; we watch the gauge `gateway_connections`.
"""

import asyncio
import json
import time

import websockets
from common import (
    GATEWAY_A,
    ORIGIN,
    WEB,
    experiment,
    gateway_metrics,
    gateways,
    raw_connect,
    ticket_for,
    write_csv,
    write_json,
)

IDLE_S = 100


async def idle_connection(data, seconds: int) -> dict:
    user = data.users(1)[0]
    url = f"{WEB.replace('http', 'ws', 1)}/v1/ws?ticket={await ticket_for(user)}"
    socket_ = await websockets.connect(url, origin=ORIGIN, ping_interval=None)
    started = time.monotonic()
    heartbeats, code = 0, None
    try:
        while time.monotonic() - started < seconds:
            try:
                frame = json.loads(await asyncio.wait_for(socket_.recv(), seconds - (time.monotonic() - started)))
            except TimeoutError:
                break
            heartbeats += frame.get("type") == "heartbeat"
    except websockets.ConnectionClosed as error:
        code = error.rcvd.code if error.rcvd else 1006
    elapsed = time.monotonic() - started
    open_at_end = code is None
    if open_at_end:
        await socket_.close()
    return {"open_at_end": open_at_end, "seconds": round(elapsed, 1), "heartbeats": heartbeats, "close_code": code}


async def dead_peer(data) -> dict:
    user = data.users(1)[0]
    base = gateway_metrics(GATEWAY_A)["gateway_connections"]
    sock = raw_connect(8091, await ticket_for(user))
    started = time.monotonic()
    while gateway_metrics(GATEWAY_A)["gateway_connections"] <= base:
        await asyncio.sleep(0.2)
    while gateway_metrics(GATEWAY_A)["gateway_connections"] > base:
        if time.monotonic() - started > 90:
            break
        await asyncio.sleep(0.5)
    freed = time.monotonic() - started
    sock.close()
    return {"gateway_freed_connection_after_s": round(freed, 1)}


def main() -> None:
    with experiment("heartbeat") as (data, out, env):
        rows = []
        try:
            gateways(data, WS_HEARTBEAT_S=15)
            rows.append({"case": "heartbeat 15 s, idle through nginx", **asyncio.run(idle_connection(data, IDLE_S))})
            print(rows[-1], flush=True)
            dead = asyncio.run(dead_peer(data))
            rows.append({"case": "heartbeat 15 s, peer does not answer pings", **dead})
            print(rows[-1], flush=True)
            gateways(data, WS_HEARTBEAT_S=0)
            rows.append({"case": "no heartbeat, idle through nginx", **asyncio.run(idle_connection(data, 90))})
            print(rows[-1], flush=True)
        finally:
            gateways(data)
        keys = ["case", "open_at_end", "seconds", "heartbeats", "close_code", "gateway_freed_connection_after_s"]
        write_csv(out / "cases.csv", [{k: ("" if r.get(k) is None else r[k]) for k in keys} for r in rows])
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "proxy_read_timeout_s": 60,
                "heartbeat_s": 15,
                "ping_timeout_s": 10,
                "cases": rows,
                "passed": rows[0]["open_at_end"] and rows[0]["heartbeats"] >= 5 and not rows[2]["open_at_end"],
            },
        )


if __name__ == "__main__":
    main()
