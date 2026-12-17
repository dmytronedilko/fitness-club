"""Д1.2 and О1.5: Little's law L = lambda * W on a steady Poisson stream, and the marks of every request.

For each arrival rate an open-loop generator sends entries for DURATION seconds. In the window
[WARMUP, DURATION): lambda is the rate of accepted requests, L the time average of
queue_length + in_flight sampled from /metrics every 100 ms, and W the mean `total` of the requests
that arrived in the window, as the service measured it. The three numbers come from three
independent sources, so their agreement is a real check.

Afterwards every request is read with GET, which also takes the delivery marks (О1.5).

    uv run --project backend python experiments/dpc_lab1/little.py
"""

import asyncio
import random
import time

import common
import httpx

RATES, DURATION, WARMUP, WORKERS = (4, 8, 12), 120, 20, 4


async def stream(club: str, members: list[str], rate: float, seed: int):
    rng = random.Random(seed)
    sent: list[dict] = []
    samples: list[tuple[float, int]] = []
    start = time.monotonic()
    async with httpx.AsyncClient(base_url=common.API, headers=common.AUTH, timeout=60) as client:

        async def send(member: str, t: float) -> None:
            payload = common.body(club, member)
            before = time.perf_counter()
            response = await client.post("/v1/entries", json=payload)
            sent.append(
                {
                    "entry_id": payload["entry_id"],
                    "t_s": t,
                    "status": response.status_code,
                    "http_ms": (time.perf_counter() - before) * 1000,
                }
            )

        async def arrivals() -> None:
            tasks = []
            due, n = 0.0, 0
            while True:
                due += rng.expovariate(rate)
                if due >= DURATION:
                    break
                await asyncio.sleep(max(0.0, start + due - time.monotonic()))
                tasks.append(asyncio.create_task(send(members[n], time.monotonic() - start)))
                n += 1
            await asyncio.gather(*tasks)

        async def watch() -> None:
            while (t := time.monotonic() - start) < DURATION:
                m = (await client.get("/metrics")).json()
                samples.append((t, m["queue_length"] + m["in_flight"]))
                await asyncio.sleep(0.1)

        await asyncio.gather(arrivals(), watch())
    return sent, samples


def time_average(samples: list[tuple[float, int]], start: float, end: float) -> float:
    window = [(t, v) for t, v in samples if start <= t < end]
    area = sum(v * (nxt - t) for (t, v), (nxt, _) in zip(window, window[1:], strict=False))
    return area / (window[-1][0] - window[0][0])


def read_results(sent: list[dict]) -> None:
    with httpx.Client(base_url=common.API, headers=common.AUTH, timeout=60) as client:
        for row in sent:
            if row["status"] == 202:
                body = client.get(f"/v1/entries/{row['entry_id']}").json()
                row["state"] = body["state"]
                row.update(body["timings"])


def main() -> None:
    with common.experiment("little") as (data, out):
        env = common.environment()
        table: list[dict[str, object]] = []
        requests: list[dict[str, object]] = []
        for rate in RATES:
            settings = common.restart(WORKERS=WORKERS, QUEUE_CAPACITY=2000)
            club = data.club(capacity=1_000_000)
            members = data.members(int(rate * DURATION * 1.5) + 100, visits=1)
            sent, samples = asyncio.run(stream(club, members, rate, seed=rate))
            data.wait_settled()
            read_results(sent)

            window = [r for r in sent if r["status"] == 202 and WARMUP <= r["t_s"] < DURATION]
            lam = len(window) / (DURATION - WARMUP)
            w = sum(r["total_ms"] for r in window) / len(window) / 1000
            big_l = time_average(samples, WARMUP, DURATION)
            table.append(
                {
                    "target_rate": rate,
                    "lambda_per_s": round(lam, 3),
                    "W_s": round(w, 4),
                    "lambda_W": round(lam * w, 3),
                    "L_measured": round(big_l, 3),
                    "difference_pct": round(100 * (big_l - lam * w) / (lam * w), 1),
                    "requests_in_window": len(window),
                    "samples": sum(WARMUP <= t < DURATION for t, _ in samples),
                }
            )
            print(table[-1], flush=True)
            for r in sent:
                requests.append(
                    {
                        "rate": rate,
                        "t_s": round(r["t_s"], 3),
                        "status": r["status"],
                        "state": r.get("state", ""),
                        "http_ms": round(r["http_ms"], 2),
                        "queue_wait_ms": r.get("queue_wait_ms", ""),
                        "processing_ms": r.get("processing_ms", ""),
                        "total_ms": r.get("total_ms", ""),
                        "delivery_wait_ms": r.get("delivery_wait_ms", ""),
                    }
                )

        read = [r for r in requests if r["status"] == 202]
        keys = ("queue_wait_ms", "processing_ms", "total_ms", "delivery_wait_ms")
        ordered = sum(
            all(r[k] != "" and r[k] >= 0 for k in keys)
            and abs(r["total_ms"] - r["queue_wait_ms"] - r["processing_ms"]) < 0.01
            for r in read
        )
        common.write_csv(out / "little.csv", table)
        common.write_csv(out / "requests.csv", requests)
        common.write_json(
            out / "summary.json",
            {
                "settings": {
                    "WORKERS": WORKERS,
                    "QUEUE_CAPACITY": settings["QUEUE_CAPACITY"],
                    "slow_call_ms": "100-400",
                    "duration_s": DURATION,
                    "warmup_s": WARMUP,
                },
                "environment": env,
                "rates": table,
                "marks": {"accepted_and_read": len(read), "marks_present_and_ordered": ordered},
                "passed": ordered == len(read) and all(abs(r["difference_pct"]) <= 10 for r in table),
            },
        )


if __name__ == "__main__":
    main()
