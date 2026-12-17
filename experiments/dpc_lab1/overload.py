"""О1.2: the queue is kept full by more clients than it can serve; how fast does /health answer?

Load: CLIENTS closed-loop clients send entries for DURATION seconds (after a 429 a client pauses
for PAUSE_AFTER_429_S and tries again). /health is probed every 100 ms by a separate process, so the load
generator does not distort the measurement. /metrics is sampled every 0.5 s.

    uv run --project backend python experiments/dpc_lab1/overload.py
"""

import asyncio
import multiprocessing as mp
import time
from collections import Counter

import common
import httpx

QUEUE_CAPACITY, WORKERS, CLIENTS, DURATION = 50, 4, 64, 60
PAUSE_AFTER_429_S = 0.5


def probe_health(duration: float, out: mp.Queue) -> None:
    rows = []
    with httpx.Client(base_url=common.API, timeout=10) as client:
        client.get("/health")
        start = time.monotonic()
        while (t := time.monotonic() - start) < duration:
            before = time.perf_counter()
            try:
                status = client.get("/health").status_code
            except httpx.TransportError:
                status = 0  # no answer at all; counted against the result
            took = (time.perf_counter() - before) * 1000
            rows.append({"t_s": round(t, 2), "status": status, "latency_ms": round(took, 2)})
            time.sleep(0.1)
    out.put(rows)


async def load(club: str, members: list[str]) -> tuple[Counter[int], list[dict], list[float]]:
    statuses: Counter[int] = Counter()
    samples: list[dict] = []
    refusal_ms: list[float] = []
    start = time.monotonic()
    limits = httpx.Limits(max_connections=CLIENTS + 2, max_keepalive_connections=CLIENTS + 2)
    async with httpx.AsyncClient(base_url=common.API, headers=common.AUTH, timeout=60, limits=limits) as client:

        async def one(index: int) -> None:
            n = index
            while time.monotonic() - start < DURATION:
                before = time.perf_counter()
                payload = common.body(club, members[n % len(members)])
                n += CLIENTS
                try:
                    response = await client.post("/v1/entries", json=payload)
                except httpx.TransportError:
                    statuses[0] += 1
                    await asyncio.sleep(PAUSE_AFTER_429_S)
                    continue
                statuses[response.status_code] += 1
                if response.status_code == 429:
                    refusal_ms.append((time.perf_counter() - before) * 1000)
                    assert int(response.headers["retry-after"]) >= 1
                    await asyncio.sleep(PAUSE_AFTER_429_S)

        async def watch() -> None:
            while (t := time.monotonic() - start) < DURATION:
                try:
                    m = (await client.get("/metrics")).json()
                except httpx.TransportError:
                    await asyncio.sleep(0.5)
                    continue
                samples.append({"t_s": round(t, 2), "queue_length": m["queue_length"], "in_flight": m["in_flight"]})
                await asyncio.sleep(0.5)

        await asyncio.gather(watch(), *(one(i) for i in range(CLIENTS)))
    return statuses, samples, refusal_ms


def main() -> None:
    with common.experiment("overload") as (data, out):
        settings = common.restart(QUEUE_CAPACITY=QUEUE_CAPACITY, WORKERS=WORKERS)
        club = data.club(capacity=1_000_000)
        members = data.members(500, visits=1_000_000)
        env = common.environment()

        channel = mp.Queue()
        prober = mp.Process(target=probe_health, args=(DURATION, channel))
        prober.start()
        statuses, samples, refusal_ms = asyncio.run(load(club, members))
        health = channel.get(timeout=60)
        prober.join()
        drain_s = data.wait_settled()
        states = data.states()

        latencies = [row["latency_ms"] for row in health]
        steady = [s["queue_length"] for s in samples if s["t_s"] >= 10]
        summary = {
            "settings": {k: settings[k] for k in ("QUEUE_CAPACITY", "WORKERS", "SLOW_MIN_MS", "SLOW_MAX_MS")},
            "clients": CLIENTS,
            "pause_after_429_s": PAUSE_AFTER_429_S,
            "duration_s": DURATION,
            "environment": env,
            "http_statuses": {str(k): v for k, v in sorted(statuses.items())},
            "final_states": dict(states),
            "drain_after_load_s": round(drain_s, 1),
            "queue_length_after_10s": {"min": min(steady), "max": max(steady), "samples": len(steady)},
            "health": {
                "samples": len(latencies),
                "non_200": sum(row["status"] != 200 for row in health),
                "p50_ms": round(common.percentile(latencies, 50), 1),
                "p95_ms": round(common.percentile(latencies, 95), 1),
                "p99_ms": round(common.percentile(latencies, 99), 1),
                "max_ms": round(max(latencies), 1),
            },
            "refusal_429_ms": {
                "p50": round(common.percentile(refusal_ms, 50), 1),
                "p95": round(common.percentile(refusal_ms, 95), 1),
            },
        }
        summary["passed"] = summary["health"]["p95_ms"] <= 100 and summary["health"]["non_200"] == 0
        common.write_csv(out / "health.csv", health)
        common.write_csv(out / "queue.csv", samples)
        common.write_json(out / "summary.json", summary)
        p95 = summary["health"]["p95_ms"]
        print(f"/health p95 {p95} ms over {len(latencies)} probes; {dict(statuses)}; {dict(states)}")


if __name__ == "__main__":
    main()
