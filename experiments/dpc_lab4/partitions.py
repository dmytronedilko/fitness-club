"""D4.4: one factor - the number of shuffle partitions (spark.sql.shuffle.partitions).

    uv run --project backend python experiments/dpc_lab4/partitions.py

Everything else is fixed: data `big`, sort-merge join, AQE off, 4 cores of the cluster. Values 4, 16, 200, 1000;
3 interleaved repeats each. Compared: the duration of the job, the tasks of the join stage, the longest task.
"""

from variants import run_variants

VARIANTS = {f"p{n}": {"join": "shuffle", "aqe": "off", "partitions": n} for n in (4, 16, 200, 1000)}

if __name__ == "__main__":
    raise SystemExit(run_variants("partitions", "shuffle partitions", VARIANTS, repeats=3))
