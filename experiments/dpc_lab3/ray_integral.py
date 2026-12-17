"""Д3.2: the integral of lab 2 on the nodes of the Ray cluster.

The same request (n = 20 000 000 parts of the whole day) with 1, 2 and 4 parts, `backend=processes`
(processes of the container compute) and `backend=ray` (tasks on the nodes ray-head and ray-worker),
3 rounds in turns.

Prediction (written before the run). The result must be the same to the last digits as the sum is built
from the same parts in the same order. Time: the cluster has 5 CPUs on 3 nodes and shares the 10 CPUs of
the virtual machine with everything else, so with 4 parts I expect Ray to be NOT faster than the local
processes: the parts are the same work and Ray adds the start of its workers and the transfer of the
partial sums (a few hundred ms). With 4 parts the parts must be spread over at least 2 nodes.
"""

import statistics

from common import client, environment, experiment, restart, write_csv, write_json

N, ROUNDS, WORKERS = 20_000_000, 3, (1, 2, 4)
DAY = {"a": 0, "b": 16, "n": N, "method": "midpoint", "order": "pairwise"}

with experiment("ray-integral") as (data, out):
    env = environment()
    restart()
    http = client()
    rows, nodes_seen = [], {}
    for _ in range(2):  # warm-up of both ways
        for backend in ("processes", "ray"):
            http.post("/v1/compute", json={**DAY, "workers": 4, "backend": backend}).raise_for_status()
    for round_no in range(1, ROUNDS + 1):
        for workers in WORKERS:
            for backend in ("processes", "ray"):
                job = http.post("/v1/compute", json={**DAY, "workers": workers, "backend": backend}).json()
                r = job["result"]
                nodes = sorted({b.get("node", "local") for b in r["busy"]})
                nodes_seen[(backend, workers)] = nodes
                rows.append(
                    {
                        "round": round_no,
                        "backend": backend,
                        "workers": workers,
                        "wall_s": round(r["wall_s"], 3),
                        "value": repr(r["value"]),
                        "within_tolerance": r["within_tolerance"],
                        "nodes": len(nodes),
                        "busy_max_s": round(max(b["busy_s"] for b in r["busy"]), 3),
                    }
                )
                print(rows[-1], flush=True)
    write_csv(out / "runs.csv", rows)
    table = []
    for workers in WORKERS:
        local = [r for r in rows if r["backend"] == "processes" and r["workers"] == workers]
        ray = [r for r in rows if r["backend"] == "ray" and r["workers"] == workers]
        table.append(
            {
                "workers": workers,
                "processes_s_median": round(statistics.median(r["wall_s"] for r in local), 3),
                "ray_s_median": round(statistics.median(r["wall_s"] for r in ray), 3),
                "same_value": len({r["value"] for r in local + ray}) == 1,
                "ray_nodes": sorted(nodes_seen[("ray", workers)]),
            }
        )
    passed = all(r["within_tolerance"] for r in rows) and all(t["same_value"] for t in table)
    write_json(out / "summary.json", {"environment": env, "table": table, "passed": passed})
    print(table, "passed" if passed else "FAILED")
