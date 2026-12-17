"""О2.3: app-a commits an enrollment and dies before answering; the retry goes to app-b.

Five times: arm /faults/after_commit_before_response, send the main operation to app-a, repeat it
with the same Idempotency-Key through app-b, and count the rows.
"""

import sys
import time
import uuid

import httpx
from common import APP_A, APP_B, auth, environment, experiment, sh, wait_ready, write_csv, write_json

RUNS = 5


def main() -> int:
    wait_ready(APP_A, APP_B)
    rows = []
    with experiment("lost-response") as (data, out):
        class_id = data.gym_class(capacity=RUNS + 5)
        for run, user in enumerate(data.users(RUNS), start=1):
            since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1))
            sh("docker", "compose", "--profile", "core", "exec", "-T", "app-a",
               "touch", "/faults/after_commit_before_response")  # fmt: skip
            headers = {**auth(user), "Idempotency-Key": str(uuid.uuid4())}
            body = {"class_id": class_id}
            try:
                first = httpx.post(f"{APP_A}/v1/enrollments", headers=headers, json=body, timeout=15)
                first_outcome = str(first.status_code)
            except httpx.TransportError as error:
                first_outcome = type(error).__name__
            stored = data.db.execute(
                "SELECT id FROM enrollment WHERE user_id = %s AND status = 'enrolled'", (user,)
            ).fetchall()
            retry = httpx.post(f"{APP_B}/v1/enrollments", headers=headers, json=body, timeout=15)
            after = data.db.execute("SELECT id FROM enrollment WHERE user_id = %s", (user,)).fetchall()
            back_after = wait_ready(APP_A)
            logs = sh("docker", "compose", "--profile", "core", "logs", "--since", since, "app-a")
            rows.append(
                {
                    "run": run,
                    "first_attempt_app_a": first_outcome,
                    "committed_before_retry": len(stored),
                    "fault_hit_in_log": "fault.hit" in logs,
                    "retry_app_b": retry.status_code,
                    "replayed": retry.headers.get("idempotency-replayed", "false"),
                    "same_id": bool(stored) and retry.json().get("id") == stored[0][0],
                    "rows_after": len(after),
                    "app_a_ready_again_s": round(back_after, 1),
                }
            )
            print(rows[-1], flush=True)
        enrolled, _, enrolled_rows = data.counters(class_id)
        passed = enrolled == enrolled_rows == RUNS and all(
            not r["first_attempt_app_a"].isdigit()
            and r["committed_before_retry"] == r["rows_after"] == 1
            and r["fault_hit_in_log"] and r["retry_app_b"] == 201 and r["replayed"] == "true" and r["same_id"]
            for r in rows
        )
        write_csv(out / "runs.csv", rows)
        write_json(
            out / "summary.json",
            {"passed": passed, "enrolled_counter": enrolled, "enrolled_rows": enrolled_rows, "environment": environment()},
        )
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
