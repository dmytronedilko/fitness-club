"""О4.3 and О4.4: the worker dies after the answer of the simulator and before its own commit.

One trial: a confirmed enrollment, the fault `after_external_before_commit` armed, one charge request. The
worker calls the simulator with the key equal to the id of the operation, gets the answer, dies. Docker starts
it, the broker gives the message again (the offset was not committed), the worker calls the simulator once more
with the same key and commits. Expected: the simulator remembers the answer of the key, so there is at most one
external effect; the credit is taken once; one notification; the operation is final.
"""

import time
from datetime import UTC, datetime, timedelta

from common import (
    charge,
    effects,
    enroll,
    experiment,
    logs,
    restart_sim,
    sim_calls,
    wait_final,
    write_csv,
    write_json,
)

# the simulator refuses a tenth of the visits at random; to see both ends of the chain with the fault
# it is told to accept every visit in the first series and to refuse every visit in the second
SERIES = (("accepted", 0, 5), ("rejected", 1, 4))


def trial(data, number: int, series: str) -> dict:
    (user,) = data.users(1)
    _, enrollment = enroll(data, user)
    time.sleep(1)  # the event enrollment.created is handled on its own
    since = (datetime.now(UTC) - timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    from common import arm

    arm("after_external_before_commit")
    started = time.monotonic()
    operation = charge(user, enrollment).json()["id"]
    final, _ = wait_final(user, operation)
    total = time.monotonic() - started
    time.sleep(1)
    log = logs("worker", since)
    sim = sim_calls(operation, since)
    marks = data.db.execute(
        "SELECT count(*) FROM processed_messages p JOIN outbox o ON o.id = p.event_id WHERE o.entity_id = %s",
        (operation,),
    ).fetchone()[0]
    return {
        "series": series,
        "trial": number,
        "outcome": final["state"],
        "reason": final["reason"] or "",
        "fault_hit": sum(1 for line in log if line.get("event") == "fault.hit"),
        "worker_starts": sum(1 for line in log if line.get("event") == "process.started"),
        "simulator_computed": sim["final"],
        "simulator_repeated": sim["repeat"],
        "external_effects": len(effects(operation)),
        "credits_taken": 10 - data.credits(user),
        "notifications": ",".join(data.notifications(user)),
        "processed_marks": marks,
        "operation_version": final["version"],
        "seconds_to_final": round(total, 2),
    }


def main() -> None:
    with experiment("worker-fault") as (data, out, env):
        rows = []
        try:
            for series, reject_share, count in SERIES:
                restart_sim(SIM_REJECT_SHARE=reject_share)
                for number in range(1, count + 1):
                    rows.append(trial(data, number, series))
                    print(rows[-1], flush=True)
        finally:
            restart_sim()
        write_csv(out / "trials.csv", rows)

        def consistent(r: dict) -> bool:
            if r["outcome"] == "succeeded":
                return (
                    r["external_effects"] == 1
                    and r["credits_taken"] == 1
                    and r["notifications"].count("visit.charged") == 1
                )
            return (
                r["external_effects"] == 0 and r["credits_taken"] == 0 and r["notifications"].count("visit.failed") == 1
            )

        write_json(
            out / "summary.json",
            {
                "environment": env,
                "trials": len(rows),
                "fault": "after_external_before_commit",
                "succeeded": sum(1 for r in rows if r["outcome"] == "succeeded"),
                "rejected": sum(1 for r in rows if r["outcome"] == "failed"),
                "max_external_effects_per_operation": max(r["external_effects"] for r in rows),
                "passed": all(r["fault_hit"] == 1 and consistent(r) for r in rows),
            },
        )


if __name__ == "__main__":
    main()
