"""Streaming job over the `entries` topic (DPC lab 5): turnstile events -> load panel.

event: {event_id, member_id, club_id, direction in|out, event_time}
  1. event_time is parsed; a line that is not JSON or has no id or time is counted as invalid and dropped.
  2. withWatermark(event_time, delay): the watermark is the largest event time seen minus the delay.
  3. dropDuplicatesWithinWatermark(event_id): a repeat of an id is dropped while the id is inside the watermark
     horizon; the state is bounded by the same watermark (no unbounded state).
  4. tumbling window of `--window` minutes (sliding with `--slide`), key club_id, separate counters in / out.
     A window [start, end) takes the event with start <= t < end: an event exactly on the end belongs to the next one.
  5. output mode append: a window leaves the aggregation only when the watermark has passed its end, i.e. it is
     FINALIZED. foreachBatch writes the finalized windows into PostgreSQL with an upsert by (club_id, window_start).

The last window of a finite input is finalized by an event whose time is `window end + delay` or later
(the generator's "tick" event): until then it stays in the state and the panel does not show it.

    spark-submit stream.py --topic entries --table panel_window --checkpoint /data/checkpoints/stream
"""

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("member_id", StringType()),
        StructField("club_id", StringType()),
        StructField("direction", StringType()),
        StructField("event_time", StringType()),
    ]
)
TABLE = re.compile(r"^panel_[a-z0-9_]{1,40}$")
ISO = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--topic", default=os.environ.get("EVENTS_TOPIC", "entries"))
    parser.add_argument("--table", default="panel_window", help="result table, panel_<name>")
    parser.add_argument("--checkpoint", default="/data/checkpoints/stream")
    parser.add_argument("--name", help="name of the query in panel_batch_log (default: the table)")
    parser.add_argument("--watermark-minutes", type=float, default=float(os.environ.get("WATERMARK_MINUTES", "5")))
    parser.add_argument("--window-minutes", type=int, default=int(os.environ.get("WINDOW_MINUTES", "15")))
    parser.add_argument("--slide-minutes", type=int, help="sliding window: step of the window (default: tumbling)")
    parser.add_argument("--dedup", choices=("on", "off"), default="on")
    parser.add_argument("--sink", choices=("upsert", "naive"), default="upsert", help="naive: plain INSERT (experiment)")
    parser.add_argument("--trigger-s", type=float, default=2.0)
    parser.add_argument("--shuffle-partitions", type=int, default=4, help="the state is small: 200 tasks per batch only cost time")
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--max-offsets-per-trigger", type=int, help="events of one micro-batch (default: all that wait)")
    parser.add_argument("--idle-exit-s", type=float, default=0.0, help="stop after this many seconds without input")
    parser.add_argument("--crash-after-write", type=int, help="test fault: die right after the sink wrote this batch")
    parser.add_argument("--progress", help="JSONL file for the progress of every micro-batch")
    args = parser.parse_args(argv)
    if not TABLE.match(args.table):
        parser.error("--table must look like panel_<name>")
    if args.slide_minutes and args.slide_minutes >= args.window_minutes:
        parser.error("--slide-minutes must be less than --window-minutes")
    args.name = args.name or args.table
    return args


def pipeline(events: DataFrame, args: argparse.Namespace) -> DataFrame:
    parsed = (
        events.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.try_to_timestamp("event_time"))
        .filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull())
    )
    delay = f"{round(args.watermark_minutes * 60)} seconds"
    marked = parsed.withWatermark("event_time", delay)
    unique = marked.dropDuplicatesWithinWatermark(["event_id"]) if args.dedup == "on" else marked
    width = f"{args.window_minutes} minutes"
    slide = f"{args.slide_minutes} minutes" if args.slide_minutes else None
    window = F.window("event_time", width, slide) if slide else F.window("event_time", width)
    return (
        unique.groupBy(window.alias("w"), "club_id")
        .agg(
            F.count(F.when(F.col("direction") == "in", 1)).alias("in_count"),
            F.count(F.when(F.col("direction") == "out", 1)).alias("out_count"),
        )
        # a "tick" event moves the clock (it passes the watermark) but is not counted: its group has no in or out.
        # The filter must stand AFTER the aggregation: Spark pushes a filter placed before it below the watermark,
        # and then the tick would not advance the clock at all (found in the experiment, see the README).
        .filter((F.col("in_count") + F.col("out_count")) > 0)
        .select(
            "club_id",
            F.date_format("w.start", ISO).alias("window_start"),
            F.date_format("w.end", ISO).alias("window_end"),
            "in_count",
            "out_count",
        )
    )  # fmt: skip


class Sink:
    """foreachBatch: finalized windows -> PostgreSQL in ONE transaction together with the batch log."""

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.table = args.table
        self.url = os.environ.get("DATABASE_URL", "postgresql://app:app@postgres:5432/app")
        self.prepare()

    def prepare(self) -> None:
        if self.table == "panel_window" and self.args.sink == "upsert":
            return  # created by the migration
        like = "INCLUDING ALL" if self.args.sink == "upsert" else "INCLUDING DEFAULTS"  # naive: no primary key
        with psycopg.connect(self.url, autocommit=True) as conn:
            conn.execute(f"CREATE TABLE IF NOT EXISTS {self.table} (LIKE panel_window {like})")

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        rows = [r.asDict() for r in batch.collect()]
        with psycopg.connect(self.url) as conn:
            for row in rows:
                if self.args.sink == "upsert":
                    conn.execute(
                        f"""INSERT INTO {self.table} (club_id, window_start, window_end, in_count, out_count, batch_id)
                            VALUES (%(club_id)s, %(window_start)s, %(window_end)s, %(in_count)s, %(out_count)s, %(batch)s)
                            ON CONFLICT (club_id, window_start) DO UPDATE
                               SET window_end = EXCLUDED.window_end, in_count = EXCLUDED.in_count,
                                   out_count = EXCLUDED.out_count, batch_id = EXCLUDED.batch_id,
                                   written_at = clock_timestamp()""",
                        {**row, "batch": batch_id},
                    )  # fmt: skip
                else:
                    conn.execute(
                        f"""INSERT INTO {self.table} (club_id, window_start, window_end, in_count, out_count, batch_id)
                            VALUES (%(club_id)s, %(window_start)s, %(window_end)s, %(in_count)s, %(out_count)s, %(batch)s)""",
                        {**row, "batch": batch_id},
                    )  # fmt: skip
            conn.execute(
                """INSERT INTO panel_batch_log (query_name, batch_id, window_rows) VALUES (%s, %s, %s)
                   ON CONFLICT (query_name, batch_id) DO UPDATE
                      SET attempts = panel_batch_log.attempts + 1, last_written_at = clock_timestamp(),
                          window_rows = EXCLUDED.window_rows""",
                (self.args.name, batch_id, len(rows)),
            )
        print(f"batch {batch_id}: {len(rows)} finalized windows written to {self.table}", flush=True)
        if self.args.crash_after_write is not None and batch_id == self.args.crash_after_write:
            print(f"batch {batch_id}: test fault, the job dies before the checkpoint commit", flush=True)
            os._exit(137)


def watch(query: Any, args: argparse.Namespace) -> None:
    """Wait for the query; log every micro-batch progress; stop after --idle-exit-s without input."""
    out = Path(args.progress) if args.progress else None
    if out:
        out.parent.mkdir(parents=True, exist_ok=True)
    seen = -1
    active = time.time()
    while query.isActive:
        time.sleep(0.5)
        progress = query.lastProgress
        if not progress or progress["batchId"] == seen:
            if args.idle_exit_s and seen >= 0 and time.time() - active > args.idle_exit_s:
                query.stop()
            continue
        seen = progress["batchId"]
        state = (progress.get("stateOperators") or [{}])
        dropped = sum(op.get("numRowsDroppedByWatermark", 0) for op in state)
        if progress["numInputRows"]:
            active = time.time()
        if out:
            line = {
                "batch": seen, "at": progress["timestamp"], "input_rows": progress["numInputRows"],
                "dropped_by_watermark": dropped, "watermark": (progress.get("eventTime") or {}).get("watermark"),
                "state_rows": sum(op.get("numRowsTotal", 0) for op in state),
                "operators": {op.get("operatorName", "?"): op.get("numRowsTotal", 0) for op in state},
            }  # fmt: skip
            with out.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(line) + "\n")
    if query.exception():
        raise SystemExit(str(query.exception()))


def main(argv: list[str]) -> int:
    args = parse(argv)
    spark = (
        SparkSession.builder.appName(f"fitclub-stream-{args.name}")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .getOrCreate()
    )
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "broker:9092"))
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
    )
    if args.max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
    events = reader.load()
    query = (
        pipeline(events, args)
        .writeStream.outputMode("append")
        .queryName(args.name)
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime=f"{args.trigger_s} seconds")
        .foreachBatch(Sink(args))
        .start()
    )
    watch(query, args)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
