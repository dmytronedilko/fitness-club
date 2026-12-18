"""Д5.4 and Д5.7: many connections through nginx — memory, spread over the gateways, and a restart of one gateway.

Part 1 (Д5.4): idle connections are opened through nginx in steps of 100 up to 400, each of a different user. After
each step we read how many connections each gateway holds and what `docker stats` says about their memory.
Part 2 (Д5.7): `least_conn` with 20 connections before and after the restart of gateway-b. The restart closes the
connections of gateway-b (code 1012); the connections of gateway-a stay where they were. We look at where the
clients that come back go, and where 10 new ones go.
"""

import asyncio
import collections
import time

from common import (
    COMPOSE,
    GATEWAY_A,
    GATEWAY_B,
    client,
    docker_memory_mib,
    experiment,
    gateway_metrics,
    gateways,
    sh,
    wait_ready,
    write_csv,
    write_json,
)

STEPS = (100, 200, 300, 400)


async def open_many(users: list[str]) -> list:
    clients = [client(u) for u in users]
    for start in range(0, len(clients), 25):
        await asyncio.gather(*(c.connect() for c in clients[start : start + 25]))
    return clients


def spread(clients: list) -> dict[str, int]:
    return dict(collections.Counter(c.hello["gateway"] for c in clients if c.closed_with is None))


async def part_memory(data) -> list[dict]:
    rows, clients = [], []
    base = {"gateway-a": docker_memory_mib("gateway-a"), "gateway-b": docker_memory_mib("gateway-b")}
    rows.append(
        {
            "connections": 0,
            "on_gateway_a": int(gateway_metrics(GATEWAY_A)["gateway_connections"]),
            "on_gateway_b": int(gateway_metrics(GATEWAY_B)["gateway_connections"]),
            "memory_a_mib": round(base["gateway-a"], 1),
            "memory_b_mib": round(base["gateway-b"], 1),
            "mib_per_connection": "",
        }
    )
    for total in STEPS:
        clients += await open_many(data.users(total - len(clients)))
        await asyncio.sleep(3)
        a, b = gateway_metrics(GATEWAY_A)["gateway_connections"], gateway_metrics(GATEWAY_B)["gateway_connections"]
        ma, mb = docker_memory_mib("gateway-a"), docker_memory_mib("gateway-b")
        rows.append(
            {
                "connections": total,
                "on_gateway_a": int(a),
                "on_gateway_b": int(b),
                "memory_a_mib": round(ma, 1),
                "memory_b_mib": round(mb, 1),
                "mib_per_connection": round((ma + mb - base["gateway-a"] - base["gateway-b"]) / total, 3),
            }
        )
        print(rows[-1], flush=True)
    for c in clients:
        await c.close()
    return rows


async def part_least_conn(data) -> list[dict]:
    users = data.users(20)
    clients = await open_many(users)
    rows = [{"moment": "20 connections opened", **_where(clients)}]
    kept_a = [c for c in clients if c.hello["gateway"] == "gateway-a"]
    sh(*COMPOSE, "--profile", "rt", "restart", "gateway-b")
    wait_ready(GATEWAY_B)
    await asyncio.sleep(5)
    rows.append({"moment": "gateway-b restarted", **_where(clients)})
    still_open_a = sum(1 for c in kept_a if c.closed_with is None)
    gone = [c for c in clients if c.closed_with is not None]
    codes = collections.Counter(c.closed_with for c in gone)
    for c in gone:
        for _ in range(30):
            try:
                await c.connect()
                break
            except Exception:  # noqa: BLE001 - nginx may still point at the old address of the gateway
                await asyncio.sleep(1)
    rows.append({"moment": "the closed ones came back", **_where(clients)})
    more = await open_many(data.users(10))
    rows.append({"moment": "10 more connections opened", **_where(clients + more)})
    rows[-1]["new_ten_went_to"] = str(spread(more))
    for c in clients + more:
        await c.close()
    rows[1]["kept_on_a_still_open"] = f"{still_open_a} of {len(kept_a)}"
    rows[1]["close_codes_of_the_closed"] = str(dict(codes))
    return rows


def _where(clients: list) -> dict:
    s = spread(clients)
    return {"on_gateway_a": s.get("gateway-a", 0), "on_gateway_b": s.get("gateway-b", 0)}


def main() -> None:
    with experiment("connections") as (data, out, env):
        gateways(data)
        memory = asyncio.run(part_memory(data))
        time.sleep(3)
        gateways(data)
        spread_rows = asyncio.run(part_least_conn(data))
        for row in spread_rows:
            print(row, flush=True)
        write_csv(out / "memory.csv", memory)
        keys = [
            "moment",
            "on_gateway_a",
            "on_gateway_b",
            "kept_on_a_still_open",
            "close_codes_of_the_closed",
            "new_ten_went_to",
        ]
        write_csv(out / "least_conn.csv", [{k: r.get(k, "") for k in keys} for r in spread_rows])
        first, restarted, back, more = spread_rows
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "memory": memory,
                "least_conn": spread_rows,
                "passed": memory[-1]["on_gateway_a"] + memory[-1]["on_gateway_b"] == STEPS[-1]
                and first["on_gateway_a"] + first["on_gateway_b"] == 20
                and restarted["on_gateway_b"] == 0
                and back["on_gateway_a"] + back["on_gateway_b"] == 20,
            },
        )


if __name__ == "__main__":
    main()
