"""О2.3: speed-up of the integral, the profile of the processes and a test of one hypothesis.

1. Measurement: n = 20 000 000 parts of the whole day, 1, 2 and 4 processes, 7 runs each, taken in turns
   so that a slow minute of the machine does not belong to one series. Median, spread, Sp = T1/Tp,
   Ep = Sp/p, and what the time consists of (starting the processes, computing, collecting the sums).
2. Profile: py-spy in the container (with the child processes) while 4-process requests are repeated.
3. Hypothesis from the profile (see the report): the processes do nothing but compute and the sequential
   part is negligible, so the loss of Ep comes from the hardware that runs several busy cores slower.
   The one thing changed is the way of loading the cores: instead of one request with p processes, p
   independent single-process requests at the same time (COMPUTE_MAX_JOBS=4). If one request then takes
   about as much longer as a part of the parallel run, the code of the parallel run adds nothing.
"""

import subprocess
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from common import REPO, client, compute, experiment, median, restart, sh, spread, write_csv, write_json

N, ROUNDS, WORKERS = 20_000_000, 7, (1, 2, 4)
DAY = {"a": 0, "b": 16, "n": N, "method": "midpoint", "order": "pairwise"}


def cpu_info() -> dict[str, object]:
    def sysctl(name: str) -> str:
        return subprocess.run(["sysctl", "-n", name], capture_output=True, text=True).stdout.strip()

    return {
        "cpu": sysctl("machdep.cpu.brand_string"),
        "physical_cores": int(sysctl("hw.physicalcpu")),
        "performance_cores": int(sysctl("hw.perflevel0.physicalcpu") or 0),
        "efficiency_cores": int(sysctl("hw.perflevel1.physicalcpu") or 0),
    }


def measure(http) -> list[dict]:
    rows = []
    for _ in range(3):  # warm-up: the first requests start the forkserver and fill the caches
        compute(http, **DAY, workers=4)
    for round_no in range(1, ROUNDS + 1):
        for workers in WORKERS:
            r = compute(http, **DAY, workers=workers)
            assert r["within_tolerance"]
            busy = [b["busy_s"] for b in r["busy"]]
            rows.append(
                {
                    "round": round_no,
                    "workers": workers,
                    "wall_s": r["wall_s"],
                    "start_s": r["phases"]["start_s"],
                    "compute_s": r["phases"]["compute_s"],
                    "collect_s": r["phases"]["collect_s"],
                    "merge_s": r["phases"]["merge_s"],
                    "busiest_part_s": max(busy),
                    "least_busy_part_s": min(busy),
                    "relative_error": r["error"],
                }
            )
    write_csv(RESULT_DIR / "runs.csv", rows)
    return rows


def table(rows: list[dict]) -> list[dict]:
    t1 = median([r["wall_s"] for r in rows if r["workers"] == 1])
    out = []
    for workers in WORKERS:
        mine = [r for r in rows if r["workers"] == workers]
        walls = [r["wall_s"] for r in mine]
        speed = t1 / median(walls)
        out.append(
            {
                "workers": workers,
                "runs": len(mine),
                "median_s": median(walls),
                "min_max_s": spread(walls),
                "speedup": speed,
                "efficiency": speed / workers,
                "start_s": median([r["start_s"] for r in mine]),
                "compute_s": median([r["compute_s"] for r in mine]),
                "collect_and_merge_s": median([r["collect_s"] + r["merge_s"] for r in mine]),
                "busiest_part_s": median([r["busiest_part_s"] for r in mine]),
                "least_busy_part_s": median([r["least_busy_part_s"] for r in mine]),
            }
        )
    write_csv(RESULT_DIR / "speedup.csv", out)
    return out


def profile() -> dict[str, object]:
    """py-spy samples of every process of the container while 4-process requests run one after another."""
    stop = threading.Event()

    def load() -> None:
        with client() as http:
            while not stop.is_set():
                compute(http, **DAY, workers=4)

    thread = threading.Thread(target=load)
    thread.start()
    time.sleep(1)
    try:
        sh(
            "docker", "compose", "--profile", "core", "exec", "-T", "compute", "py-spy", "record", "--pid", "1",
            "--subprocesses", "--rate", "200", "--duration", "6", "--format", "raw", "-o", "/tmp/profile.txt",
        )  # fmt: skip
    finally:
        stop.set()
        thread.join()
    raw = sh("docker", "compose", "--profile", "core", "exec", "-T", "compute", "cat", "/tmp/profile.txt")
    (RESULT_DIR / "profile.raw.txt").write_text(raw, encoding="utf-8")

    roles, leaves = Counter(), Counter()
    for line in raw.splitlines():
        stack, _, count = line.rpartition(" ")
        frames = stack.split(";")
        ours = [f for f in frames if "fitclub/compute" in f]
        if any(f.startswith("_worker (fitclub/compute/parallel.py") for f in frames):
            roles["part process"] += int(count)
            leaves[ours[-1].split(" (")[0] + " " + ours[-1].split("/")[-1].rstrip(")")] += int(count)
        elif ours:
            roles["service process"] += int(count)
        else:
            roles["forkserver"] += int(count)
    total = sum(leaves.values())
    rows = [
        {"where": key, "share_of_part_time": count / total, "samples": count} for key, count in leaves.most_common(8)
    ]
    write_csv(RESULT_DIR / "profile.csv", rows)
    return {"samples_by_role": dict(roles), "top": rows}


def control() -> list[dict]:
    """k independent single-process requests at once, k = 1, 2, 4: how much slower does one of them get."""
    restart(COMPUTE_MAX_JOBS=4)
    rows = []
    try:
        with client() as http:
            for _ in range(3):
                compute(http, **DAY, workers=1)
            for round_no in range(1, ROUNDS + 1):
                for k in WORKERS:
                    with ThreadPoolExecutor(k) as pool:
                        results = list(pool.map(lambda _: compute(client(), **DAY, workers=1), range(k)))
                    rows.append(
                        {
                            "round": round_no,
                            "concurrent_requests": k,
                            "median_wall_s": median([r["wall_s"] for r in results]),
                            "max_wall_s": max(r["wall_s"] for r in results),
                            "median_busy_s": median([r["busy"][0]["busy_s"] for r in results]),
                        }
                    )
    finally:
        restart()
    write_csv(RESULT_DIR / "control-runs.csv", rows)
    t1 = median([r["median_wall_s"] for r in rows if r["concurrent_requests"] == 1])
    out = []
    for k in WORKERS:
        mine = [r for r in rows if r["concurrent_requests"] == k]
        slowest = median([r["median_wall_s"] for r in mine])
        out.append(
            {
                "concurrent_requests": k,
                "median_wall_s_of_one": slowest,
                "min_max_s": spread([r["median_wall_s"] for r in mine]),
                "slowdown": slowest / t1,
                "efficiency_of_the_cores": t1 / slowest,
            }
        )
    write_csv(RESULT_DIR / "control.csv", out)
    return out


RESULT_DIR = REPO / "results" / "dpc-lab2" / "speedup"


def main() -> None:
    with experiment("speedup") as (out, env), client() as http:
        cores = cpu_info()
        rows = measure(http)
        summary_rows = table(rows)
        for row in summary_rows:
            print(row, flush=True)
        profiled = profile()
        print(profiled, flush=True)
        controlled = control()
        for row in controlled:
            print(row, flush=True)
        t1 = summary_rows[0]["median_s"]
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "cpu": cores,
                "n": N,
                "rounds": ROUNDS,
                "speedup": summary_rows,
                "profile": profiled,
                "control": controlled,
                "passed": t1 >= 1.0
                and all(r["runs"] >= 3 for r in summary_rows)
                and sum(profiled["samples_by_role"].values()) > 1000,
            },
        )


if __name__ == "__main__":
    main()
