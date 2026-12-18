"""Batch report "visits by trainer and hour" (DPC lab 4).

history (Parquet: visit_id, club_id, member_id, trainer_id, start, minutes) is joined with the reference
`trainers` and grouped by trainer and the hour of the visit start. Counters and sums are integers; the
average is computed from the total and the count, never as a mean of partial means.

The result is written into a folder of its own and published by an atomic swap of the pointer
`<reports>/current.json` (see publish()): a reader sees either the previous report or the new one.

    spark-submit report.py --history /data/small/history --trainers /data/small/trainers \
        --reports /data/reports --run 20261218-101500-ab12cd --join auto --skew none
"""

import argparse
import contextlib
import io
import json
import os
import shutil
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

JOINS = ("auto", "broadcast", "shuffle")
SKEWS = ("none", "salt")


def parse(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--history", default="/data/small/history")
    parser.add_argument("--trainers", default="/data/small/trainers")
    parser.add_argument("--reports", default="/data/reports", help="folder of the published reports")
    parser.add_argument("--run", required=True, help="id of this run: the report goes into <reports>/<run>")
    parser.add_argument("--join", choices=JOINS, default="auto", help="auto: Spark decides by the threshold")
    parser.add_argument("--skew", choices=SKEWS, default="none", help="salt: salted join key")
    parser.add_argument("--salt-buckets", type=int, default=16)
    parser.add_argument("--partitions", type=int, help="spark.sql.shuffle.partitions")
    parser.add_argument("--aqe", choices=("on", "off"), default=os.environ.get("SPARK_AQE", "on"))
    parser.add_argument("--conf", action="append", default=[], help="key=value of a Spark setting, repeatable")
    parser.add_argument("--publish", choices=("atomic", "in-place"), default="atomic")
    parser.add_argument("--pause-s", type=float, default=0.0, help="wait before publishing (to watch the swap)")
    return parser.parse_args(argv)


def session(args: argparse.Namespace) -> SparkSession:
    builder = SparkSession.builder.appName(f"fitclub-report-{args.run}")
    aqe = args.aqe == "on"
    builder = builder.config("spark.sql.adaptive.enabled", aqe).config("spark.sql.adaptive.skewJoin.enabled", aqe)
    builder = builder.config("spark.sql.autoBroadcastJoinThreshold", os.environ.get("BROADCAST_THRESHOLD", "10m"))
    if args.partitions:
        builder = builder.config("spark.sql.shuffle.partitions", args.partitions)
    for item in args.conf:
        key, _, value = item.partition("=")
        builder = builder.config(key, value)
    return builder.getOrCreate()


def salted(facts: DataFrame, trainers: DataFrame, buckets: int, spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    """A salted key: every fact gets a bucket from its own id (the same on a retry of a task),
    and EVERY row of the reference is repeated once per bucket - a row of the hot key alone would not be enough."""
    facts = facts.withColumn("salt", F.pmod(F.hash("visit_id"), F.lit(buckets)))
    buckets_df = spark.range(buckets).select(F.col("id").cast("int").alias("salt"))
    return facts, trainers.crossJoin(buckets_df)


def build(spark: SparkSession, args: argparse.Namespace) -> DataFrame:
    facts = spark.read.parquet(args.history).select("visit_id", "trainer_id", "start", "minutes")
    trainers = spark.read.parquet(args.trainers).select("trainer_id", F.col("name").alias("trainer_name"))
    keys = ["trainer_id"]
    if args.skew == "salt":
        facts, trainers = salted(facts, trainers, args.salt_buckets, spark)
        keys.append("salt")
    if args.join == "broadcast":
        trainers = trainers.hint("broadcast")
    elif args.join == "shuffle":
        trainers = trainers.hint("merge")
    joined = facts.join(trainers, keys)
    return (
        joined.groupBy("trainer_id", "trainer_name", F.hour("start").alias("hour"))
        .agg(F.count(F.lit(1)).alias("visits"), F.sum("minutes").alias("total_minutes"))
        .withColumn("avg_minutes", F.col("total_minutes") / F.col("visits"))
    )


def plan_text(df: DataFrame) -> str:
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        df.explain("formatted")
    return out.getvalue()


def publish(reports: Path, run: str, staged: Path, mode: str, pause_s: float) -> None:
    """Atomic: the folder gets its final name by a rename and the pointer is replaced by a rename, so a reader
    that reads the pointer and then the folder never sees half a report. in-place (for the experiment only):
    the pointer is rewritten in place, as a naive implementation would do it."""
    final = reports / run
    staged.rename(final)
    pointer = reports / "current.json"
    body = json.dumps({"run": run, "published_at": time.time()})
    if pause_s:
        time.sleep(pause_s)
    if mode == "atomic":
        tmp = reports / f".current-{run}.tmp"
        tmp.write_text(body, encoding="utf-8")
        os.replace(tmp, pointer)
    else:
        with pointer.open("w", encoding="utf-8") as handle:  # truncates first: a reader may see an empty file
            handle.write("")
            handle.flush()
            time.sleep(0.2)
            handle.write(body)


def keep_last(reports: Path, current: str, keep: int = 5) -> None:
    folders = sorted((p for p in reports.iterdir() if p.is_dir() and not p.name.startswith(".")), key=lambda p: p.name)
    for old in folders[:-keep]:
        if old.name != current:
            shutil.rmtree(old, ignore_errors=True)


def main(argv: list[str]) -> int:
    args = parse(argv)
    reports = Path(args.reports)
    reports.mkdir(parents=True, exist_ok=True)
    staged = reports / f".{args.run}.staging"
    shutil.rmtree(staged, ignore_errors=True)
    staged.mkdir()

    spark = session(args)
    started = time.time()
    df = build(spark, args)
    (staged / "plan.txt").write_text(plan_text(df), encoding="utf-8")
    df.write.parquet(str(staged / "rows"))
    rows = spark.read.parquet(str(staged / "rows")).count()
    meta = {
        "run": args.run,
        "app_id": spark.sparkContext.applicationId,
        "args": vars(args),
        "rows": rows,
        "seconds": round(time.time() - started, 2),
        "spark": spark.version,
    }
    (staged / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    publish(reports, args.run, staged, args.publish, args.pause_s)
    keep_last(reports, args.run)
    print(f"report {args.run}: {rows} rows in {meta['seconds']} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
