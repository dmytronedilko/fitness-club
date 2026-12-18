"""O6.1: how long the role has no owner after the owner stops.

    uv run --project backend python experiments/dpc_lab6/transition.py

Two coordinators compete for the key `/roles/assigner` (a lease with a TTL of 5 s, renewal every TTL / 3). The owner is
stopped in two ways, N times each, and the time is measured between two events:
  start  the moment `docker kill` / `docker stop` RETURNED (the owner is certainly gone from this moment);
         `from_command_s` counts from the moment the command was issued (for `stop` it includes the shutdown);
  end    (a) the key of the role disappeared from etcd (read every 20 ms);
         (b) the other coordinator created the key (a new owner, a new generation);
         (c) `GET /v1/coordinator` of the DPC API shows the new owner and the generation registered on the resource.
`kill`: SIGKILL, the lease is not revoked, it must expire. `stop`: SIGTERM, the owner revokes its lease at once.
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))
import common as c  # noqa: E402

from fitclub.coordination.etcd import Etcd  # noqa: E402

RUNS = 8


def one(mode: str) -> dict:
    etcd = Etcd(c.ETCD, timeout_s=1.0)
    state = c.coordinator()
    victim, generation = state["owner"], state["generation"]
    t0 = time.monotonic()
    if mode == "kill":
        c.compose("kill", victim)
    else:
        c.compose("stop", victim)
    started = time.monotonic()
    gone = created = registered = None
    while time.monotonic() - started < 40:
        now = time.monotonic() - started
        key = etcd.get("/roles/assigner")
        if key is None and gone is None:
            gone = now
        if key is not None and key["value"] != victim and created is None:
            created = now
            new_generation = key["create_revision"]
        if created is not None:
            reported = c.coordinator()
            if reported["registered"] and reported["registered"]["generation"] == new_generation:
                registered = time.monotonic() - started
                break
        time.sleep(0.02)
    c.compose("start", victim)
    c.wait_for(lambda: c.coordinator()["owner"], 20, "an owner")
    return {
        "mode": mode, "old_owner": victim, "old_generation": generation,
        "new_owner": c.coordinator()["owner"], "new_generation": new_generation,
        "command_s": round(started - t0, 2), "key_gone_s": None if gone is None else round(gone, 2),
        "new_owner_s": round(created, 2), "registered_s": round(registered, 2),
        "from_command_s": round(started - t0 + registered, 2),
    }  # fmt: skip


def main() -> int:
    rows = []
    with c.experiment("transition") as (out, env):
        for mode in ("kill", "stop"):
            for number in range(1, RUNS + 1):
                row = {"run": number, **one(mode)}
                rows.append(row)
                print(row, flush=True)
                time.sleep(2)  # the stopped coordinator is back and waits for its turn
        c.write_csv(out / "runs.csv", rows)
        summary = {}
        for mode in ("kill", "stop"):
            values = [r["registered_s"] for r in rows if r["mode"] == mode]
            gone = [r["key_gone_s"] for r in rows if r["mode"] == mode and r["key_gone_s"] is not None]
            total = [r["from_command_s"] for r in rows if r["mode"] == mode]
            summary[mode] = {
                "runs": len(values),
                "from_command_s": {"min": min(total), "median": c.percentile(total, 50), "max": max(total)},
                "registered_s": {"min": min(values), "median": c.percentile(values, 50), "max": max(values)},
                "key_gone_s": {"min": min(gone), "median": c.percentile(gone, 50), "max": max(gone)} if gone else None,
            }  # fmt: skip
        passed = all(r["new_owner"] != r["old_owner"] and r["new_generation"] > r["old_generation"] for r in rows)
        passed = (
            passed and summary["kill"]["registered_s"]["max"] <= 5 + 2
        )  # TTL plus the poll of the waiting one and the work
        c.write_json(
            out / "summary.json",
            {"experiment": "dpc-lab6/transition", "environment": env, "summary": summary, "ttl_s": 5, "passed": passed},
        )
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
