"""O4.1: the data set of the report - size, seed, the share of the hot key, reproducibility.

    uv run --project backend python experiments/dpc_lab4/dataset.py

Checks: the rows count and the real size on disk, the generator seed, the measured share of the hot trainer
(the spec says 30 %), and that the same command with the same seed and the same dependency versions gives a
data set with the same content (a hash of all rows ordered by visit_id; the Parquet files themselves may differ
in metadata, so the hash is of the rows).
"""

import json

import common as c

HASH = """
import duckdb, json, sys
name = sys.argv[1]
con = duckdb.connect()
src = f"read_parquet('/data/{name}/history/*.parquet')"
rows, hot, first, last = con.execute(
    f"select count(*), count(*) filter (where trainer_id = 't-star'), min(start), max(start) from {src}").fetchone()
digest = con.execute(
    "select md5(string_agg(concat_ws('|', visit_id, club_id, member_id, trainer_id, start, minutes), ',' "
    f"order by visit_id)) from {src}"
).fetchone()[0]
print(json.dumps({"rows": rows, "hot": hot, "first": str(first), "last": str(last), "md5": digest}))
"""


def describe(name: str) -> dict:
    out = c.compose_exec("compute", "python", "-c", HASH, name)
    info = json.loads(out.strip().splitlines()[-1])
    size = int(c.compose_exec("spark-runner", "sh", "-c", f"du -sb /data/{name}/history | cut -f1").strip())
    files = int(c.compose_exec("spark-runner", "sh", "-c", f"ls /data/{name}/history | wc -l").strip())
    return {**info, "size_bytes": size, "files": files, "hot_share": round(info["hot"] / info["rows"], 4)}


def main() -> int:
    spec = json.load(open(c.REPO / "analytics/gen/history.json", encoding="utf-8"))
    with c.experiment("dataset") as (_, out, env):
        small = c.dataset("small", 120_000)
        big = c.dataset("big", 20_000_000)
        rows = []
        for name in ("small", "big"):
            rows.append({"dataset": name, **describe(name)})
        # reproducibility: the same command again into another folder
        c.compose_exec(
            "spark-runner", "sh", "-c",
            "cd /generator && python generate_history.py /spec/history.json --out /data/small-again "
            "--extend /spec/club_columns.py --rows 120000 --jobs 4",
        )  # fmt: skip
        again = describe("small-again")
        c.compose_exec("spark-runner", "rm", "-rf", "/data/small-again")
        same = again["md5"] == rows[0]["md5"]
        c.write_csv(out / "datasets.csv", rows)
        summary = {
            "experiment": "dpc-lab4/dataset", "environment": env, "seed": spec["seed"],
            "command": "python generate_history.py /spec/history.json --out /data/<name> "
                       "--extend /spec/club_columns.py --rows <N> --jobs 4",
            "datasets": rows, "reproducible": same, "md5_small": rows[0]["md5"], "md5_small_again": again["md5"],
            "passed": same and small["rows"] >= 100_000 and big["rows"] == 20_000_000
            and all(abs(r["hot_share"] - 0.30) < 0.01 for r in rows),
        }  # fmt: skip
        c.write_json(out / "summary.json", summary)
        for row in rows:
            print(row)
        print("reproducible:", same)
        return 0 if summary["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
