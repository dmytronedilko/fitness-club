"""D6.2: Lamport clocks in the logs of the coordinators, the resource and the Web worker.

    uv run --project backend python experiments/dpc_lab6/lamport.py

Every process keeps a counter: it grows on every event; a message carries it; the receiver sets
max(own, received) + 1. The resource has its own counter in the table `seat_clock`. For five normal releases the log of
the processes is read and two properties are checked:
  1. within one process the stamps grow strictly;
  2. along every chain (the coordinator decided -> the resource accepted the write -> the worker applied the
     assignment) the stamps are strictly increasing: a cause has a smaller stamp than its effect.
The reverse does not hold, and the file shows it: events of different processes that are not connected by a message
(for example the two coordinators) get stamps that say nothing about which was first in real time.
"""

import json
import time
from datetime import UTC, datetime

import common as c

RUNS = 5


def lines_of(since: datetime) -> list[dict]:
    text = c.compose(
        "logs", "--no-log-prefix", "--since", since.strftime("%Y-%m-%dT%H:%M:%SZ"), *c.COORDINATORS, "worker"
    )
    return [json.loads(raw) for raw in text.splitlines() if raw.startswith("{")]


def main() -> int:
    with c.experiment("lamport") as (out, env):
        started = datetime.now(UTC)
        rows, chains = [], []
        stand = c.Stand()
        try:
            scenes = []
            for _ in range(RUNS):
                scene = c.Scene(stand, waiting=1)
                scene.cancel()
                c.wait_for(lambda s=scene: s.status(0) == "offered", 30, "the offer")
                scenes.append(scene)
            time.sleep(1)
            events = [e for e in lines_of(started) if "lamport" in e]
            for scene in scenes:
                mine = [
                    e
                    for e in events
                    if e.get("class_id") == scene.class_id or e.get("enrollment_id") == scene.queue[0][1]
                ]
                decided = next(e for e in mine if e["event"] == "coordinator.decided")
                assigned = next(e for e in mine if e["event"] == "coordinator.assigned")
                applied = next(e for e in mine if e["event"] == "worker.seat_assigned")
                chains.append({
                    "run": len(chains) + 1, "decided": decided["lamport"], "decided_by": decided["instance"],
                    "resource_accepted": assigned["lamport"], "worker_applied": applied["lamport"],
                    "increasing": decided["lamport"] < assigned["lamport"] < applied["lamport"],
                })  # fmt: skip
            for e in sorted(events, key=lambda e: (e["lamport"], e["instance"])):
                rows.append(
                    {"lamport": e["lamport"], "instance": e["instance"], "event": e["event"], "time": e["time"]}
                )
            per_process = {}
            for e in events:
                per_process.setdefault(e["instance"], []).append(e["lamport"])
            monotone = {
                name: all(a < b for a, b in zip(values, values[1:], strict=False))
                for name, values in per_process.items()
            }
        finally:
            stand.close()
        c.write_csv(out / "chains.csv", chains)
        c.write_csv(out / "log_by_lamport.csv", rows)
        passed = all(r["increasing"] for r in chains) and all(monotone.values())
        c.write_json(
            out / "summary.json",
            {
                "experiment": "dpc-lab6/lamport",
                "environment": env,
                "chains": chains,
                "strictly_increasing_per_process": monotone,
                "passed": passed,
            },
        )
        print(chains, monotone)
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
