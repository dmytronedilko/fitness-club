"""О1.4: the same scenario without and with the critical section, on throw-away clubs.

A club for CAPACITY people receives ENTRIES simultaneous entries from different members.
In the mode `unprotected` a worker checks the free space without a lock and writes RACE_WINDOW_MS
later; in the mode `locked` check and write are one transaction that locks the row of the club.
Both modes run on clubs without the CHECK constraint, so in the second case it is the code that
holds the invariant.

    uv run --project backend python experiments/dpc_lab1/race.py
"""

import common
import httpx

CAPACITY, ENTRIES, RUNS, WORKERS, RACE_WINDOW_MS = 10, 200, 5, 16, 100


def main() -> None:
    with common.experiment("race") as (data, out):
        env = common.environment()
        rows: list[dict[str, object]] = []
        for mode in ("unprotected", "locked"):
            common.restart(RESOURCE_MODE=mode, WORKERS=WORKERS, QUEUE_CAPACITY=500, RACE_WINDOW_MS=RACE_WINDOW_MS)
            for run in range(1, RUNS + 1):
                club = data.club(capacity=CAPACITY, guarded=False)
                members = data.members(ENTRIES, visits=1)
                statuses, _ = common.post_all(club, members, concurrency=20)
                assert statuses == {202: ENTRIES}, statuses
                data.wait_settled()
                load = httpx.get(f"{common.API}/v1/club-load/{club}", headers=common.AUTH).json()
                states = data.states(club)
                rows.append(
                    {
                        "mode": mode,
                        "run": run,
                        "entries": ENTRIES,
                        "capacity": CAPACITY,
                        "inside": load["inside"],
                        "admitted": load["admitted"],
                        "excess": max(0, load["inside"] - CAPACITY),
                        "done": states["done"],
                        "rejected": states["rejected"],
                        "failed": states["failed"],
                        "invariant_ok": load["invariant_ok"],
                    }
                )
                print(rows[-1], flush=True)
        common.write_csv(out / "runs.csv", rows)
        by_mode = {m: [r for r in rows if r["mode"] == m] for m in ("unprotected", "locked")}
        summary = {
            "settings": {
                "capacity": CAPACITY,
                "entries_per_run": ENTRIES,
                "runs_per_mode": RUNS,
                "WORKERS": WORKERS,
                "RACE_WINDOW_MS (unprotected only)": RACE_WINDOW_MS,
                "slow_call_ms": "100-400",
            },
            "environment": env,
            "modes": {
                m: {
                    "inside": [r["inside"] for r in rs],
                    "runs_with_violation": sum(not r["invariant_ok"] for r in rs),
                    "failed_requests": sum(r["failed"] for r in rs),
                }
                for m, rs in by_mode.items()
            },
        }
        summary["passed"] = (
            summary["modes"]["unprotected"]["runs_with_violation"] > 0
            and summary["modes"]["locked"]["runs_with_violation"] == 0
        )
        common.write_json(out / "summary.json", summary)


if __name__ == "__main__":
    main()
