"""Shared helpers of the DPC lab 3 experiments: Ray execution, a load that measures, the output of results."""

import asyncio
import sys
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))
from dpc_lab1 import common as lab1  # noqa: E402
from dpc_lab1.common import (  # noqa: E402
    API,
    AUTH,
    REPO,
    Data,
    body,
    environment,
    percentile,
    restart,
    sh,
    write_csv,
    write_json,
)  # fmt: skip

__all__ = [
    "API", "AUTH", "REPO", "RESULTS", "Data", "body", "client", "environment", "experiment", "metrics", "percentile",
    "restart_ray", "run_load", "run_paced", "sh", "wait_ray", "write_csv", "write_json",
]  # fmt: skip

RESULTS = REPO / "results" / "dpc-lab3"
FIXED_SLOW = {"SLOW_MIN_MS": 300, "SLOW_MAX_MS": 300}  # a slow call of a known length keeps the arithmetic honest


def client() -> httpx.Client:
    return httpx.Client(base_url=API, headers=AUTH, timeout=600)


def metrics() -> dict:
    return httpx.get(f"{API}/metrics", headers=AUTH, timeout=10).json()


def restart_ray(**settings: object) -> dict[str, str]:
    """compute with the passes processed in Ray; the first pass has paid for the connection when this returns."""
    env = restart(EXECUTION="ray", **settings)
    wait_ray()
    return env


def wait_ray() -> None:
    """Send one throw-away pass and wait for it: the first connection to the cluster takes seconds."""
    data = Data()
    try:
        club, (member,) = data.club(5), data.members(1, 3)
        with httpx.Client(base_url=API, headers=AUTH, timeout=60) as http:
            response = http.post("/v1/entries", json=body(club, member))
            response.raise_for_status()
            deadline = time.monotonic() + 120
            while http.get(response.headers["location"]).json()["state"] not in {"done", "rejected", "failed"}:
                assert time.monotonic() < deadline, "the first pass did not finish"
                time.sleep(0.1)
    finally:
        data.close()


@contextmanager
def experiment(name: str) -> Iterator[tuple[Data, Path]]:
    lab1.RESULTS = RESULTS
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    data = Data()
    try:
        yield data, out
    finally:
        restart()  # back to the defaults of the stand: EXECUTION=local
        data.close()


def run_load(club_id: str, members: list[str], concurrency: int, poll_s: float = 0.05) -> dict:
    """Offer one pass per member, `concurrency` at a time, and follow the metrics until everything is final.

    Returns counts of the answers, the accepted ids, the wall time and a sample of in-flight tasks.
    """

    async def run() -> dict:
        statuses: Counter[int] = Counter()
        accepted: list[str] = []
        samples: list[tuple[float, int, int]] = []
        pending = iter(members)
        began = time.monotonic()
        async with httpx.AsyncClient(base_url=API, headers=AUTH, timeout=120) as client:

            async def sender() -> None:
                for member in pending:
                    payload = body(club_id, member)
                    response = await client.post("/v1/entries", json=payload)
                    statuses[response.status_code] += 1
                    if response.status_code == 202:
                        accepted.append(payload["entry_id"])

            async def sampler(stop: asyncio.Event) -> None:
                while not stop.is_set():
                    try:
                        m = (await client.get("/metrics")).json()
                        samples.append((time.monotonic() - began, m.get("ray_tasks_in_flight", 0), m["queue_length"]))
                    except httpx.HTTPError:
                        pass
                    await asyncio.sleep(poll_s)

            stop = asyncio.Event()
            watcher = asyncio.create_task(sampler(stop))
            await asyncio.gather(*(sender() for _ in range(concurrency)))
            offered_s = time.monotonic() - began
            while True:
                m = (await client.get("/metrics")).json()
                if m["queue_length"] + m.get("ray_tasks_in_flight", 0) + m["in_flight"] == 0:
                    break
                await asyncio.sleep(0.1)
            wall = time.monotonic() - began
            stop.set()
            await watcher
        return {"statuses": statuses, "accepted": accepted, "offered_s": offered_s, "wall_s": wall, "samples": samples}

    return asyncio.run(run())


def totals(accepted: list[str]) -> list[float]:
    """Time from arrival to the final state of each accepted request (ms), as the process measured it."""
    out = []
    with httpx.Client(base_url=API, headers=AUTH, timeout=60) as http:
        for entry_id in accepted:
            t = http.get(f"/v1/entries/{entry_id}").json().get("timings") or {}
            if t.get("total_ms") is not None:
                out.append(t["total_ms"])
    return out


def run_paced(club_id: str, members: list[str], rate: float) -> dict:
    """Offer passes at a fixed rate (per second) whatever the answers are: the load of an open system."""

    async def run() -> dict:
        statuses: Counter[int] = Counter()
        accepted: list[str] = []
        began = time.monotonic()
        async with httpx.AsyncClient(base_url=API, headers=AUTH, timeout=120) as client:

            async def one(member: str) -> None:
                payload = body(club_id, member)
                response = await client.post("/v1/entries", json=payload)
                statuses[response.status_code] += 1
                if response.status_code == 202:
                    accepted.append(payload["entry_id"])

            tasks = []
            for i, member in enumerate(members):
                await asyncio.sleep(max(0.0, began + i / rate - time.monotonic()))
                tasks.append(asyncio.create_task(one(member)))
            offered_s = time.monotonic() - began
            await asyncio.gather(*tasks)
            while True:
                m = (await client.get("/metrics")).json()
                if m["queue_length"] + m.get("ray_tasks_in_flight", 0) + m["in_flight"] == 0:
                    break
                await asyncio.sleep(0.1)
        return {"statuses": statuses, "accepted": accepted, "offered_s": offered_s, "wall_s": time.monotonic() - began}

    return asyncio.run(run())
