"""O4.5: a Spark executor is killed while the report is being computed.

    uv run --project backend python experiments/dpc_lab4/executor_kill.py

The report of `big` (sort-merge join, 200 partitions) is started through the API. When the master has granted
both executors, `kill -9` is sent to the executor process on spark-worker-1 after a delay (1.5, 3.5 or 5.5 s after the
executors appeared; 0 - control run without a kill). The experiment waits for the job and compares the published
report with the reference. From the history server: executors that were removed (and why), failed tasks, stage
attempts.
"""

import time

import common as c
import httpx

KILL = (
    "import os, signal\n"
    "for pid in filter(str.isdigit, os.listdir('/proc')):\n"
    "    try:\n"
    "        cmd = open(f'/proc/{pid}/cmdline').read()\n"
    "    except OSError:\n"
    "        continue\n"
    "    if 'CoarseGrainedExecutorBackend' in cmd and int(pid) != os.getpid():\n"
    "        os.kill(int(pid), signal.SIGKILL); print('killed', pid); break\n"
    "else:\n"
    "    print('no executor')\n"
)
PARAMS = {"dataset": "big", "join": "shuffle", "aqe": "off"}
DELAYS = [0.0, 1.5, 3.5, 5.5]


def cores_of(run: str) -> int:
    """Cores that the master has granted to the application of this run: 4 means both executors were launched."""
    master = httpx.get("http://localhost:8280/json/", timeout=5).json()
    return max((app["cores"] for app in master["activeapps"] if run in app["name"]), default=0)


def trial(http, delay: float, reference: list[dict]) -> dict:
    started = time.monotonic()
    answer = http.post("/v1/reports/main/refresh", json=PARAMS)
    answer.raise_for_status()
    run = answer.json()["job"]["run"]
    killed = "no kill"
    if delay:
        deadline = time.monotonic() + 60
        while cores_of(run) < 4 and time.monotonic() < deadline:
            time.sleep(0.2)
        time.sleep(delay)
        killed = c.compose_exec("spark-worker-1", "python", "-c", KILL).strip()
    while True:
        body = http.get("/v1/reports/main").json()
        if body["job"].get("run") == run and body["job"]["state"] in {"done", "failed"}:
            break
        time.sleep(0.5)
    stats = c.run_stats({"run": run, "wall_s": round(time.monotonic() - started, 2), "body": body})
    info = httpx.get(f"{c.HISTORY}/api/v1/applications/{stats['app_id']}", timeout=10)
    c.stage_table(stats["app_id"])  # waits until the history server has the finished application
    every = c.executors(stats["app_id"])
    stages = c.history_get(f"/applications/{stats['app_id']}/stages")
    removed = [e for e in every if e["id"] != "driver" and not e["isActive"]]
    return {
        "delay_s": delay, "killed": killed, "state": body["job"]["state"], "job_s": stats["job_s"],
        "equal": c.compare(body["rows"], reference)["equal"],
        "executors_started": len([e for e in every if e["id"] != "driver"]),
        "executors_lost": len(removed), "remove_reason": (removed[0].get("removeReason", "")[:120] if removed else ""),
        "failed_tasks": sum(s.get("numFailedTasks", 0) for s in stages),
        "stage_attempts_over_1": sum(1 for s in stages if s["attemptId"] > 0), "app_id": stats["app_id"],
        "history_status": info.status_code,
    }  # fmt: skip


def main() -> int:
    rows = []
    with c.experiment("executor-kill") as (http, out, env):
        c.dataset("big", 20_000_000)
        reference = http.get("/v1/reports/main/reference", params={"dataset": "big"}).json()["rows"]
        for delay in DELAYS:
            rows.append(trial(http, delay, reference))
            print(rows[-1], flush=True)
            time.sleep(3)
        c.write_csv(out / "trials.csv", rows)
        passed = all(r["state"] == "done" and r["equal"] for r in rows) and any(r["executors_lost"] for r in rows)
        c.write_json(out / "summary.json", {
            "experiment": "dpc-lab4/executor-kill", "environment": env, "params": PARAMS, "trials": rows,
            "passed": passed,
        })  # fmt: skip
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
