"""D4.2: the reference (200 trainers) is broadcast to the executors, or both sides are shuffled (sort-merge join).

    uv run --project backend python experiments/dpc_lab4/broadcast.py

Same data (`big`), AQE off in both variants, 5 interleaved repeats. Compared: the join of the final plan, the number
of Exchange nodes, the shuffled volume, the duration of the job. The result is equal to the reference in both.
"""

from variants import run_variants

VARIANTS = {
    "broadcast": {"join": "broadcast", "aqe": "off"},
    "shuffle": {"join": "shuffle", "aqe": "off"},
}

if __name__ == "__main__":
    raise SystemExit(run_variants("broadcast", "broadcast vs shuffle join", VARIANTS, repeats=5))
