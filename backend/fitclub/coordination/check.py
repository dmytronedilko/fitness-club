"""Checks of the history of the resource (DPC lab 6, O6.3 and D6.2): one command, one answer.

    python -m fitclub.coordination.check            # exit code 0: the invariants hold, 1: they are broken
    python -m fitclub.coordination.check --after 120   # report only the operations after seq 120 (a test run)

The history is read in the order of commits (`seq`). Invariants:
  I1  registered generations only grow;
  I2  after the registration of generation G no accepted `assign` or `skip` of an older generation appears;
  I3  one released seat (`release_id`) has at most one accepted assignment;
  I4  the Lamport timestamps of the resource grow with `seq` (the resource is one process of the clock);
  I5  the generation of every accepted assignment was registered by its owner (the table of generations).
"""

import asyncio
import json
import sys
from typing import Any

from ..platform import db


def report(problems: list[str], before: bool, message: str) -> None:
    if not before:
        problems.append(message)


def verify(history: list[dict[str, Any]], after: int = 0) -> list[str]:
    """The violations found in `history`; an empty list means all invariants hold.

    The whole history is walked (the state of the generations comes from it), but only the operations with
    `seq > after` are reported: that is how one run of a test is separated from what was written before it."""
    problems: list[str] = []
    registered: dict[int, str] = {}
    newest = 0
    last_lamport = 0
    assigned: dict[str, int] = {}
    for row in sorted(history, key=lambda r: r["seq"]):
        before = row["seq"] <= after
        if row["lamport"] <= last_lamport:
            report(
                problems, before, f"I4 seq {row['seq']}: lamport {row['lamport']} does not grow (was {last_lamport})"
            )
        last_lamport = max(last_lamport, row["lamport"])
        if not row["accepted"]:
            continue
        if row["op"] == "register":
            if row["generation"] <= newest:
                report(problems, before, f"I1 seq {row['seq']}: generation {row['generation']} after {newest}")
            newest = max(newest, row["generation"])
            registered[row["generation"]] = row["owner"]
            continue
        if row["generation"] < newest:
            report(
                problems,
                before,
                f"I2 seq {row['seq']}: {row['op']} of generation {row['generation']} ({row['owner']}) accepted "
                f"after generation {newest} was registered",
            )
        if registered.get(row["generation"]) != row["owner"]:
            report(
                problems,
                before,
                f"I5 seq {row['seq']}: generation {row['generation']} was not registered by {row['owner']}",
            )
        if row["op"] == "assign":
            count = assigned[row["release_id"]] = assigned.get(row["release_id"], 0) + 1
            if count > 1:
                report(
                    problems,
                    before,
                    f"I3 seq {row['seq']}: seat released by {row['release_id']} assigned {count} times",
                )
    return problems


async def read_history(limit: int | None = None, after: int = 0) -> list[dict[str, Any]]:
    sql = "SELECT * FROM seat_history WHERE seq > %s ORDER BY seq" + (f" LIMIT {int(limit)}" if limit else "")
    async with db.connection() as conn:
        return await (await conn.execute(sql, (after,))).fetchall()


async def main(after: int = 0) -> int:
    await db.open_pool(size=1, min_size=1)
    try:
        history = await read_history()
    finally:
        await db.close_pool()
    problems = verify(history, after)
    accepted = sum(1 for r in history if r["accepted"] and r["op"] == "assign")
    print(json.dumps({"operations": len(history), "accepted_assignments": accepted, "violations": problems},
                     ensure_ascii=False, indent=2))  # fmt: skip
    return 1 if problems else 0


if __name__ == "__main__":
    option = sys.argv[sys.argv.index("--after") + 1] if "--after" in sys.argv else "0"
    sys.exit(asyncio.run(main(int(option))))
