"""Д2.7: the plan of the list query on 100 000 enrollments, without and with its index.

Everything happens in a scratch schema inside one transaction that is rolled back at the end.
The query is the one the API runs, taken from the code.
"""

import json
import os
import statistics
import sys

import psycopg
from common import DB, REPO, environment, experiment, write_csv, write_json

sys.path.insert(0, str(REPO / "backend"))
os.environ.setdefault("DATABASE_URL", DB)
from fitclub.web.enrollments import _SELECT  # noqa: E402

ROWS, USERS, CLASSES, REPEATS = 100_000, 200, 200, 15
QUERY = _SELECT + " WHERE e.user_id = 'user-7' ORDER BY e.created_at DESC, e.id DESC LIMIT 21"

SETUP = f"""
CREATE SCHEMA lab2_explain;
SET LOCAL search_path = lab2_explain;
CREATE TABLE club (LIKE public.club INCLUDING ALL);
CREATE TABLE gym_class (LIKE public.gym_class INCLUDING ALL);
CREATE TABLE enrollment (LIKE public.enrollment INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
ALTER TABLE enrollment ADD PRIMARY KEY (id);
INSERT INTO club VALUES ('club-1', 'Дослід', 'Europe/Kyiv');
INSERT INTO gym_class (id, club_id, trainer_id, title, starts_at, duration_min, capacity, price_kopecks)
  SELECT 'class-' || n, 'club-1', 'trainer', 'Дослід', now(), 60, 100, 25000 FROM generate_series(0, {CLASSES - 1}) n;
INSERT INTO enrollment (id, user_id, class_id, status, payment, price_kopecks, currency, created_at)
  SELECT md5(n::text), 'user-' || (n % {USERS}), 'class-' || ((n / {USERS}) % {CLASSES}),
         'cancelled', 'membership', 0, 'UAH', timestamptz '2026-01-01' + n * interval '1 minute'
    FROM generate_series(1, {ROWS}) n;
ANALYZE club; ANALYZE gym_class; ANALYZE enrollment;
"""


def nodes(plan: dict) -> list[str]:
    name = plan["Node Type"]
    if "Index Name" in plan:
        name += f" using {plan['Index Name']}"
    elif "Relation Name" in plan:
        name += f" on {plan['Relation Name']}"
    return [name] + [n for child in plan.get("Plans", []) for n in nodes(child)]


def measure(conn, variant: str) -> tuple[list[dict], dict, str]:
    rows, plans = [], []
    for run in range(REPEATS + 1):
        [(result,)] = conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + QUERY).fetchall()
        plan = result[0]
        if run:  # the first run fills the cache and is not counted
            rows.append({"variant": variant, "run": run, "execution_ms": plan["Execution Time"]})
            plans.append(plan)
    text = "\n".join(line for (line,) in conn.execute("EXPLAIN (ANALYZE, BUFFERS) " + QUERY).fetchall())
    root = plans[-1]["Plan"]
    summary = {
        "median_ms": round(statistics.median(r["execution_ms"] for r in rows), 3),
        "min_ms": round(min(r["execution_ms"] for r in rows), 3),
        "max_ms": round(max(r["execution_ms"] for r in rows), 3),
        "shared_buffers": root.get("Shared Hit Blocks", 0) + root.get("Shared Read Blocks", 0),
        "nodes": nodes(root),
    }
    return rows, summary, text


def main() -> int:
    with experiment("explain") as (_, out), psycopg.connect(DB) as conn:
        conn.execute("SET LOCAL statement_timeout = '120s'")
        conn.execute(SETUP)
        count = conn.execute("SELECT count(*) FROM enrollment").fetchone()[0]
        before_rows, before, before_text = measure(conn, "without_index")
        conn.execute("CREATE INDEX enrollment_of_user ON enrollment (user_id, created_at DESC, id DESC)")
        conn.execute("ANALYZE enrollment")
        after_rows, after, after_text = measure(conn, "with_index")
        conn.rollback()
        (out / "plan-without-index.txt").write_text(before_text + "\n", encoding="utf-8")
        (out / "plan-with-index.txt").write_text(after_text + "\n", encoding="utf-8")
        write_csv(out / "runs.csv", before_rows + after_rows)
        summary = {
            "passed": count == ROWS and after["median_ms"] < before["median_ms"]
            and any("enrollment_of_user" in n for n in after["nodes"]),
            "rows": count, "rows_of_the_user": ROWS // USERS, "repeats": REPEATS, "query": " ".join(QUERY.split()),
            "without_index": before, "with_index": after, "environment": environment(),
        }  # fmt: skip
        print(json.dumps(summary, ensure_ascii=False, indent=1), flush=True)
        write_json(out / "summary.json", summary)
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
