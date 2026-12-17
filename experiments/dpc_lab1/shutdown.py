"""Д1.4: SIGTERM arrives while the queue is full.

Expected: passes sent after the signal get 503 with Retry-After, every accepted pass still reaches
a final state (none is `failed`), the log has the end of work, the process exits with code 0.

    uv run --project backend python experiments/dpc_lab1/shutdown.py
"""

import json
import subprocess
import time
from collections import Counter

import common
import httpx


def main() -> None:
    with common.experiment("shutdown") as (data, out):
        settings = common.restart(QUEUE_CAPACITY=50, WORKERS=4)
        env = common.environment()
        club = data.club(capacity=1000)
        members = data.members(300, visits=1)

        timeline: list[dict[str, object]] = []
        accepted: list[str] = []
        with httpx.Client(base_url=common.API, headers=common.AUTH, timeout=30) as client:
            member = iter(members)
            while True:  # fill the queue: stop at the first 429
                payload = common.body(club, next(member))
                response = client.post("/v1/entries", json=payload)
                if response.status_code == 429:
                    break
                assert response.status_code == 202, response.text
                accepted.append(payload["entry_id"])
            before = client.get("/metrics").json()

            signalled = time.monotonic()
            common.sh("docker", "kill", "--signal", "SIGTERM", common.CONTAINER)
            time.sleep(0.3)
            after: Counter[str] = Counter()
            retry_after = set()
            while True:
                t = time.monotonic() - signalled
                try:
                    response = client.post("/v1/entries", json=common.body(club, next(member)))
                except httpx.HTTPError:
                    timeline.append({"t_s": round(t, 2), "answer": "connection closed"})
                    break
                after[str(response.status_code)] += 1
                if response.status_code == 503:
                    retry_after.add(response.headers.get("retry-after"))
                timeline.append({"t_s": round(t, 2), "answer": response.status_code})
                time.sleep(0.2)

        exit_code = int(subprocess.check_output(["docker", "wait", common.CONTAINER], timeout=120).strip())
        exited_after = time.monotonic() - signalled
        logs = subprocess.run(
            ["docker", "logs", common.CONTAINER], capture_output=True, text=True, timeout=30
        ).stdout.splitlines()
        lifecycle = [
            json.loads(line)
            for line in logs
            if any(f'"event": "compute.{event}"' in line for event in ("started", "draining", "drained", "stopped"))
        ]
        rows = data.db.execute(
            "SELECT state, count(*) FROM entry_request WHERE entry_id = ANY(%s) GROUP BY state", (accepted,)
        ).fetchall()
        states = dict(rows)

        summary = {
            "settings": {k: settings[k] for k in ("QUEUE_CAPACITY", "WORKERS", "SLOW_MIN_MS", "SLOW_MAX_MS")},
            "environment": env,
            "accepted_before_signal": len(accepted),
            "queue_length_at_signal": before["queue_length"],
            "in_flight_at_signal": before["in_flight"],
            "answers_after_signal": dict(after),
            "retry_after_of_503": sorted(retry_after),
            "final_states_of_accepted": states,
            "exit_code": exit_code,
            "exited_after_s": round(exited_after, 1),
            "log": lifecycle,
        }
        summary["passed"] = (
            exit_code == 0
            and set(after) == {"503"}
            and sum(states.values()) == len(accepted)
            and set(states) <= {"done", "rejected"}
            and any(line["event"] == "compute.drained" for line in lifecycle)
        )
        common.write_csv(out / "after-signal.csv", timeline)
        common.write_json(out / "summary.json", summary)
        print(json.dumps({k: v for k, v in summary.items() if k != "log"}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
