"""О4.2: several publishers share the outbox with FOR UPDATE SKIP LOCKED.

N rows are written into the outbox while the publisher is stopped. Then 1, 2 or 3 publishers are started and
we measure how long they need to empty the table, and check that every row was sent exactly once (the column
`attempts` counts how many times a row was marked, so 1 everywhere means no row was taken by two publishers) and
that the topic holds exactly N messages of the series with every event id once.
"""

import time

from common import (
    COMPOSE,
    compose_up,
    end_offsets,
    experiment,
    messages_since,
    sh,
    write_csv,
    write_json,
)

ROWS = 30000
PUBLISHERS = (1, 2, 3)


def fill(data, series: str) -> None:
    data.db.execute(
        """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
           SELECT gen_random_uuid(), 'domain-events', %(tag)s || '-' || n, 'x.load', %(tag)s || '-' || n, 1,
                  jsonb_build_object('specversion', '1.0', 'id', gen_random_uuid(), 'type', 'x.load', 'series', %(tag)s)
             FROM generate_series(1, %(rows)s) AS n""",
        {"tag": series, "rows": ROWS},
    )
    data.db.execute(
        "UPDATE outbox SET envelope = jsonb_set(envelope, '{id}', to_jsonb(id::text)) WHERE entity_id LIKE %s",
        (series + "-%",),
    )


def run(data, count: int) -> dict:
    series = f"{data.tag}-p{count}"
    sh(*COMPOSE, "stop", "publisher")
    fill(data, series)
    before = end_offsets("domain-events")
    started = time.monotonic()
    compose_up("publisher", scale={"publisher": count})
    while True:
        left = data.db.execute(
            "SELECT count(*) FROM outbox WHERE entity_id LIKE %s AND published_at IS NULL", (series + "-%",)
        ).fetchone()[0]
        if left == 0:
            break
        if time.monotonic() - started > 300:
            raise RuntimeError("the outbox was not emptied")
        time.sleep(0.1)
    elapsed = time.monotonic() - started
    stats = data.db.execute(
        "SELECT min(published_at), max(published_at), max(attempts), count(*) FROM outbox WHERE entity_id LIKE %s",
        (series + "-%",),
    ).fetchone()
    spread = (stats[1] - stats[0]).total_seconds()
    time.sleep(1)
    topic = [m for m in messages_since(before) if m["event"].get("series") == series]
    ids = [m["event"]["id"] for m in topic]
    return {
        "publishers": count,
        "rows": ROWS,
        "seconds_to_empty": round(elapsed, 2),
        "seconds_first_to_last_mark": round(spread, 2),
        "rows_per_second": round(ROWS / spread, 1) if spread else 0,
        "max_attempts_of_a_row": stats[2],
        "messages_in_topic": len(topic),
        "distinct_event_ids": len(set(ids)),
    }


def main() -> None:
    with experiment("skip-locked") as (data, out, env):
        rows = []
        try:
            for count in PUBLISHERS:
                rows.append(run(data, count))
                print(rows[-1], flush=True)
        finally:
            sh(*COMPOSE, "up", "-d", "--no-deps", "--force-recreate", "--scale", "publisher=1", "publisher")
        write_csv(out / "runs.csv", rows)
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "rows": ROWS,
                "runs": rows,
                "passed": all(
                    r["max_attempts_of_a_row"] == 1
                    and r["messages_in_topic"] == ROWS
                    and r["distinct_event_ids"] == ROWS
                    for r in rows
                ),
            },
        )


if __name__ == "__main__":
    main()
