"""О5.3: why the feed has a position per user that is counted under a lock, and not the serial id of the table.

16 writers add 50 rows each for the same user. Each writer's transaction does some other work after the insert
(a pause of 0-20 ms) and only then commits, as a worker does. One reader polls every 5 ms and moves a cursor
forward: `WHERE key > cursor ORDER BY key`. Two ways to get the key:
- serial: the key is `bigserial` of a table (what the sequence gives at the moment of INSERT);
- counter: the key is the position taken from the row `notification_feed` of the user (fitclub.realtime.feed.append),
  a row lock that is held until the commit.
We count the rows that were committed but never shown by the reader, and the time all 800 inserts took. Last, the
same 800 inserts for 16 different users (the counter does not make different users wait for each other).
"""

import asyncio
import random
import time
import uuid

import psycopg
from common import DB, experiment, write_csv, write_json
from psycopg.rows import dict_row

from fitclub.realtime import feed

WRITERS, ROWS_EACH = 16, 50
TOTAL = WRITERS * ROWS_EACH


async def connect() -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(DB, row_factory=dict_row)


async def run(variant: str, users: list[str]) -> dict:
    rng = random.Random(7)
    seen: set[int] = set()
    cursor_log: list[int] = []
    done = asyncio.Event()

    async def writer(n: int) -> None:
        user = users[n % len(users)]
        async with await connect() as conn:
            for k in range(ROWS_EACH):
                async with conn.transaction():
                    if variant == "serial":
                        await conn.execute("INSERT INTO x_naive (user_id, n) VALUES (%s, %s)", (user, n * 1000 + k))
                    else:
                        await feed.append(conn, user, "seat.offered", {"n": k}, str(uuid.uuid4()))
                    await asyncio.sleep(rng.uniform(0, 0.02))

    async def reader() -> None:
        cursor = 0
        async with await connect() as conn:
            while True:
                finished = done.is_set()
                if variant == "serial":
                    rows = await (
                        await conn.execute(
                            "SELECT id AS key FROM x_naive WHERE user_id = %s AND id > %s ORDER BY id",
                            (users[0], cursor),
                        )
                    ).fetchall()
                else:
                    rows = await (
                        await conn.execute(
                            "SELECT pos AS key FROM notifications WHERE user_id = %s AND pos > %s ORDER BY pos",
                            (users[0], cursor),
                        )
                    ).fetchall()
                for row in rows:
                    seen.add(row["key"])
                    cursor = max(cursor, row["key"])
                    cursor_log.append(cursor)
                if finished:
                    return
                await asyncio.sleep(0.005)

    started = time.monotonic()
    read_task = asyncio.create_task(reader())
    await asyncio.gather(*(writer(n) for n in range(WRITERS)))
    elapsed = time.monotonic() - started
    done.set()
    await read_task
    async with await connect() as conn:
        if variant == "serial":
            keys = [
                r["id"]
                for r in await (await conn.execute("SELECT id FROM x_naive WHERE user_id = %s", (users[0],))).fetchall()
            ]
        else:
            keys = [
                r["pos"]
                for r in await (
                    await conn.execute("SELECT pos FROM notifications WHERE user_id = %s", (users[0],))
                ).fetchall()
            ]
    committed_for_first = len(keys)
    return {
        "key": variant,
        "users": len(users),
        "rows_committed_for_the_read_user": committed_for_first,
        "rows_the_reader_never_showed": len(set(keys) - seen),
        "all_rows_inserted": TOTAL,
        "seconds_for_all_inserts": round(elapsed, 2),
        "inserts_per_second": round(TOTAL / elapsed),
    }


def main() -> None:
    with experiment("positions") as (data, out, env):
        users_one = data.users(1)
        users_many = data.users(WRITERS)
        data.db.execute("DROP TABLE IF EXISTS x_naive")
        data.db.execute("CREATE TABLE x_naive (id bigserial PRIMARY KEY, user_id text NOT NULL, n int NOT NULL)")
        rows = []
        try:
            rows.append({"case": "one user, serial id", **asyncio.run(run("serial", users_one))})
            rows.append({"case": "one user, counter under lock", **asyncio.run(run("counter", users_one))})
            rows.append({"case": "16 users, counter under lock", **asyncio.run(run("counter", users_many))})
        finally:
            data.db.execute("DROP TABLE IF EXISTS x_naive")
        for row in rows:
            print(row, flush=True)
        write_csv(out / "keys.csv", rows)
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "writers": WRITERS,
                "rows_each": ROWS_EACH,
                "rows": rows,
                "passed": rows[1]["rows_the_reader_never_showed"] == 0 and rows[2]["rows_the_reader_never_showed"] == 0,
            },
        )


if __name__ == "__main__":
    main()
