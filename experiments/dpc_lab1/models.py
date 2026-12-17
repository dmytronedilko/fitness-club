"""Д1.1: threads and coroutines on the same load.

For each pool size and each model the service is restarted, receives ENTRIES entries at once and
processes them; the two models alternate, REPEATS times. Measured: time from the first POST to the
last final state (database clock), throughput, processor time of the process and its OS threads.

    uv run --project backend python experiments/dpc_lab1/models.py
"""

import statistics
import threading
import time

import common

CASES = ((4, 400), (32, 1600))  # (WORKERS, ENTRIES)
REPEATS = 3


def process_stats() -> tuple[float, int]:
    """(user + system seconds, OS threads) of PID 1 in the container."""
    text = common.sh("docker", "exec", common.CONTAINER, "sh", "-c", "cat /proc/1/stat; grep Threads /proc/1/status")
    stat, threads = text.strip().splitlines()
    fields = stat.rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / 100, int(threads.split()[1])


def main() -> None:
    with common.experiment("models") as (data, out):
        env = common.environment()
        rows: list[dict[str, object]] = []
        for workers, entries in CASES:
            for repeat in range(1, REPEATS + 1):
                for model in ("threads", "async"):
                    common.restart(WORKER_MODEL=model, WORKERS=workers, QUEUE_CAPACITY=entries)
                    club = data.club(capacity=1_000_000)
                    members = data.members(entries, visits=1)
                    cpu_before, _ = process_stats()
                    peak = [0]
                    stop = threading.Event()

                    def sample(peak=peak, stop=stop) -> None:
                        while not stop.is_set():
                            peak[0] = max(peak[0], process_stats()[1])
                            time.sleep(1)

                    sampler = threading.Thread(target=sample)
                    sampler.start()
                    statuses, _ = common.post_all(club, members, concurrency=20)
                    assert statuses == {202: entries}, statuses
                    data.wait_settled()
                    stop.set()
                    sampler.join()
                    cpu_after, _ = process_stats()
                    span, p50, p95, failed = data.db.execute(
                        """SELECT extract(epoch FROM max(finished_at) - min(created_at))::float,
                                  percentile_cont(0.5) WITHIN GROUP
                                      (ORDER BY extract(epoch FROM finished_at - created_at)),
                                  percentile_cont(0.95) WITHIN GROUP
                                      (ORDER BY extract(epoch FROM finished_at - created_at)),
                                  count(*) FILTER (WHERE state = 'failed')
                             FROM entry_request WHERE club_id = %s""",
                        (club,),
                    ).fetchone()
                    rows.append(
                        {
                            "workers": workers,
                            "model": model,
                            "repeat": repeat,
                            "entries": entries,
                            "seconds": round(span, 2),
                            "per_second": round(entries / span, 1),
                            "latency_p50_s": round(p50, 2),
                            "latency_p95_s": round(p95, 2),
                            "cpu_s": round(cpu_after - cpu_before, 2),
                            "os_threads_peak": peak[0],
                            "failed": failed,
                        }
                    )
                    print(rows[-1], flush=True)
        common.write_csv(out / "runs.csv", rows)
        medians = []
        for workers, _ in CASES:
            for model in ("threads", "async"):
                group = [r for r in rows if r["workers"] == workers and r["model"] == model]
                medians.append(
                    {
                        "workers": workers,
                        "model": model,
                        "per_second_median": statistics.median(r["per_second"] for r in group),
                        "per_second_min": min(r["per_second"] for r in group),
                        "per_second_max": max(r["per_second"] for r in group),
                        "cpu_s_median": statistics.median(r["cpu_s"] for r in group),
                        "os_threads_peak": max(r["os_threads_peak"] for r in group),
                        "failed": sum(r["failed"] for r in group),
                    }
                )
        common.write_json(
            out / "summary.json",
            {
                "settings": {"cases (WORKERS, entries)": CASES, "repeats": REPEATS, "slow_call_ms": "100-400"},
                "environment": env,
                "medians": medians,
                "passed": all(m["failed"] == 0 for m in medians),
            },
        )


if __name__ == "__main__":
    main()
