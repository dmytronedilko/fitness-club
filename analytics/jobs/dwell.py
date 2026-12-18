"""Dwell time of a visit (DPC lab 5, D5.2): own state per (club, member) with a session timeout.

A session opens with the first `in` of a member in a club and closes
  * with the next `out` of that member: dwell time = out - in, closed_by = 'out';
  * or, when no `out` comes, by the TIMEOUT: --session-timeout-minutes of event time after the `in`.
    The timeout is an event-time timer: it fires when the WATERMARK passes it, so it needs events that move the clock.
    The dwell time of such a session is unknown (the member may have left without a turnstile pass): left_at and
    seconds stay empty, closed_by = 'timeout'.
A second `in` while a session is open and an `out` without a session are ignored (a repeated delivery is harmless).
The state of a member is one number (the time of the `in`), it is removed when the session closes.

    spark-submit dwell.py --topic entries --table dwell_session --checkpoint /data/checkpoints/dwell
"""

import argparse
import os
import re
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pandas as pd
import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import LongType, StringType, StructField, StructType

EVENT = StructType([StructField(n, StringType()) for n in ("event_id", "member_id", "club_id", "direction", "event_time")])
OUT = StructType([StructField(n, StringType()) for n in ("club_id", "member_id", "entered", "left_at", "closed_by")]
                 + [StructField("seconds", LongType())])  # fmt: skip
STATE = StructType([StructField("entered_ms", LongType())])
TABLE = re.compile(r"^dwell_[a-z0-9_]{1,40}$")


def iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def make_tracker(timeout_ms: int):
    def track(key: tuple[str, str], frames: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
        club, member = key
        rows: list[dict[str, Any]] = []
        if state.hasTimedOut:
            (entered,) = state.get
            state.remove()
            rows.append({"club_id": club, "member_id": member, "entered": iso(entered), "left_at": None,
                         "closed_by": "timeout", "seconds": None})  # fmt: skip
            yield pd.DataFrame(rows, columns=[f.name for f in OUT])
            return
        entered = state.get[0] if state.exists else None
        events = pd.concat(list(frames)).sort_values("event_time")
        for direction, moment in zip(events["direction"], events["event_time"], strict=True):
            at = int(pd.Timestamp(moment).timestamp() * 1000)
            if direction == "in" and entered is None:
                entered = at
            elif direction == "out" and entered is not None:
                rows.append({"club_id": club, "member_id": member, "entered": iso(entered), "left_at": iso(at),
                             "closed_by": "out", "seconds": (at - entered) // 1000})  # fmt: skip
                entered = None
        if entered is None:
            state.remove()
        else:
            state.update((entered,))
            state.setTimeoutTimestamp(entered + timeout_ms)
        yield pd.DataFrame(rows, columns=[f.name for f in OUT])

    return track


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--topic", default=os.environ.get("EVENTS_TOPIC", "entries"))
    parser.add_argument("--table", default="dwell_session")
    parser.add_argument("--checkpoint", default="/data/checkpoints/dwell")
    parser.add_argument("--name")
    parser.add_argument("--watermark-minutes", type=float, default=float(os.environ.get("WATERMARK_MINUTES", "5")))
    parser.add_argument("--session-timeout-minutes", type=float, default=180)
    parser.add_argument("--trigger-s", type=float, default=2.0)
    parser.add_argument("--idle-exit-s", type=float, default=0.0)
    parser.add_argument("--shuffle-partitions", type=int, default=4)
    args = parser.parse_args(argv)
    if not TABLE.match(args.table):
        parser.error("--table must look like dwell_<name>")
    args.name = args.name or args.table
    return args


class Sink:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.url = os.environ.get("DATABASE_URL", "postgresql://app:app@postgres:5432/app")
        if args.table != "dwell_session":
            with psycopg.connect(self.url, autocommit=True) as conn:
                conn.execute(f"CREATE TABLE IF NOT EXISTS {args.table} (LIKE dwell_session INCLUDING ALL)")

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        rows = [r.asDict() for r in batch.collect()]
        with psycopg.connect(self.url) as conn:
            for row in rows:
                conn.execute(
                    f"""INSERT INTO {self.args.table} (club_id, member_id, entered, left_at, seconds, closed_by, batch_id)
                        VALUES (%(club_id)s, %(member_id)s, %(entered)s, %(left_at)s, %(seconds)s, %(closed_by)s, %(b)s)
                        ON CONFLICT (club_id, member_id, entered) DO UPDATE
                           SET left_at = EXCLUDED.left_at, seconds = EXCLUDED.seconds, closed_by = EXCLUDED.closed_by,
                               batch_id = EXCLUDED.batch_id, written_at = clock_timestamp()""",
                    {**row, "b": batch_id},
                )  # fmt: skip
            conn.execute(
                """INSERT INTO panel_batch_log (query_name, batch_id, window_rows) VALUES (%s, %s, %s)
                   ON CONFLICT (query_name, batch_id) DO UPDATE
                      SET attempts = panel_batch_log.attempts + 1, last_written_at = clock_timestamp()""",
                (self.args.name, batch_id, len(rows)),
            )
        print(f"batch {batch_id}: {len(rows)} sessions closed", flush=True)


def main(argv: list[str]) -> int:
    args = parse(argv)
    spark = (
        SparkSession.builder.appName(f"fitclub-dwell-{args.name}")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "broker:9092"))
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), EVENT).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.try_to_timestamp("event_time"))
        .filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull() & F.col("member_id").isNotNull())
        .withWatermark("event_time", f"{round(args.watermark_minutes * 60)} seconds")
    )
    sessions = events.groupBy("club_id", "member_id").applyInPandasWithState(
        make_tracker(round(args.session_timeout_minutes * 60 * 1000)),
        OUT,
        STATE,
        "append",
        GroupStateTimeout.EventTimeTimeout,
    )
    query = (
        sessions.writeStream.outputMode("append")
        .queryName(args.name)
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=f"{args.trigger_s} seconds")
        .foreachBatch(Sink(args))
        .start()
    )
    seen, active = -1, time.time()
    while query.isActive:
        time.sleep(0.5)
        progress = query.lastProgress
        if progress and progress["batchId"] != seen:
            seen = progress["batchId"]
            active = time.time() if progress["numInputRows"] else active
        elif args.idle_exit_s and seen >= 0 and time.time() - active > args.idle_exit_s:
            query.stop()
    if query.exception():
        raise SystemExit(str(query.exception()))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
