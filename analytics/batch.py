import json
import time
from urllib.parse import quote
from urllib.request import urlopen
from collections import defaultdict
from contextlib import closing
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from psycopg2.extras import Json

from common import connect

SEED = 2606
TRAINERS = [(str(i), f"Тренер {i}") for i in range(10)]


def reference(size,hot=30):
    totals = defaultdict(lambda: [0, 0])
    for i in range(size):
        trainer = "0" if (i + SEED) % 100 < hot else str(1 + (i * 13 + SEED) % 9)
        hour = 7 + (i * 7 + SEED) % 16
        item = totals[trainer, hour]
        item[0] += 1
        item[1] += 20 + (i * 17 + SEED) % 101
    names = dict(TRAINERS)
    return [dict(trainer_id=k[0], trainer=names[k[0]], hour=k[1], visits=v[0],
                 minutes=v[1], mean_minutes=v[1]/v[0]) for k, v in sorted(totals.items())]


def stage_metrics(spark, group):
    context=spark.sparkContext
    tracker=context.statusTracker()
    stages=set()
    for job in tracker.getJobIdsForGroup(group):
        info=tracker.getJobInfo(job)
        if info:
            stages.update(info.stageIds)
    if not context.uiWebUrl:
        return []
    api=context.uiWebUrl+"/api/v1/applications/"+quote(context.applicationId,safe="")
    output=[]
    for stage in sorted(stages):
        try:
            with urlopen(f"{api}/stages/{stage}",timeout=2) as response:
                attempts=json.load(response)
            if not attempts:
                continue
            stats=attempts[-1]
            selected={key:stats.get(key) for key in ("stageId","attemptId","numTasks","shuffleReadBytes","executorRunTime")}
            with urlopen(f"{api}/stages/{stage}/{selected['attemptId']}/taskSummary?quantiles=0.5,0.95,1.0",timeout=2) as response:
                selected["task_executor_runtime_quantiles_ms"]=json.load(response).get("executorRunTime")
            output.append(selected)
        except (OSError,ValueError):
            continue
    return output


def run(spark, run_id, size, salt, partitions=8, hot=30, join="broadcast", aqe=False):
    folder = Path("/data/reports") / run_id
    i = F.col("id")
    visits = spark.range(size, numPartitions=partitions).select(
        i.cast("string").alias("visit_id"), F.lit("kyiv").alias("club_id"),
        F.concat(F.lit("member-"), (i % 2000).cast("string")).alias("member_id"),
        F.when((i + SEED) % 100 < hot, F.lit("0")).otherwise((1 + (i * 13 + SEED) % 9).cast("string")).alias("trainer_id"),
        F.to_timestamp(F.from_unixtime(F.lit(1767225600) + (i % 30) * 86400 +
                                      (7 + (i * 7 + SEED) % 16) * 3600)).alias("start"),
        (20 + (i * 17 + SEED) % 101).cast("int").alias("minutes"),
    )
    visits.write.mode("overwrite").parquet(str(folder / "visits"))
    spark.createDataFrame(TRAINERS, ["trainer_id", "trainer"]).write.mode("overwrite").parquet(str(folder / "trainers"))
    visits = spark.read.parquet(str(folder / "visits")).withColumn("hour", F.hour("start"))
    trainers = spark.read.parquet(str(folder / "trainers"))
    keys = ["trainer_id", "trainer", "hour"]
    spark.conf.set("spark.sql.shuffle.partitions",partitions)
    spark.conf.set("spark.sql.adaptive.enabled",str(aqe).lower())
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled",str(aqe).lower())
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold",-1)
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",65536)
    spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor",2)
    joined = visits.join(F.broadcast(trainers) if join=="broadcast" else trainers.hint("merge"), "trainer_id")
    if salt:
        partial = joined.withColumn("salt", F.pmod(F.xxhash64("visit_id"), F.lit(8))).groupBy(*keys,"salt").agg(
            F.count("*").alias("visits"), F.sum("minutes").alias("minutes"))
        result = partial.groupBy(*keys).agg(F.sum("visits").alias("visits"), F.sum("minutes").alias("minutes"))
    else:
        result = joined.groupBy(*keys).agg(F.count("*").alias("visits"), F.sum("minutes").alias("minutes"))
    ordered = result.withColumn("mean_minutes", F.col("minutes")/F.col("visits")).orderBy("trainer_id","hour")
    spark.sparkContext.setJobGroup(run_id,"Fitness grouped report "+run_id)
    started = time.perf_counter()
    data = [row.asDict() for row in ordered.collect()]
    elapsed = (time.perf_counter() - started) * 1000
    control = reference(size,hot)
    assert len(data) == len(control)
    for actual, expected in zip(data, control):
        assert all(actual[k] == expected[k] for k in expected if k != "mean_minutes")
        assert abs(actual["mean_minutes"] - expected["mean_minutes"]) <= 1e-9
    spark.sparkContext.clearJobGroup() if hasattr(spark.sparkContext,"clearJobGroup") else spark.sparkContext.setLocalProperty("spark.jobGroup.id",None)
    return dict(items=data, size=size, seed=SEED, salt=salt, partitions=partitions, join=join, aqe=aqe,
                directory=str(folder), stages=stage_metrics(spark,run_id),
                plan=ordered._jdf.queryExecution().executedPlan().toString(), query_ms=elapsed,
                parquet_bytes=sum(p.stat().st_size for p in folder.rglob("*.parquet")),
                hot_share=sum(row["visits"] for row in data if row["trainer_id"] == "0")/size,
                tolerance=1e-9), control


def main():
    spark = SparkSession.builder.appName("Fitness batch").config("spark.sql.session.timeZone","UTC").getOrCreate()
    Path("/data/reports").mkdir(parents=True, exist_ok=True)
    with closing(connect()) as conn, conn, conn.cursor() as cursor:
        cursor.execute("UPDATE report_runs SET status='pending' WHERE status='running'")
    while True:
        with closing(connect()) as conn, conn, conn.cursor() as cursor:
            cursor.execute("""UPDATE report_runs SET status='running' WHERE id=(
                SELECT id FROM report_runs WHERE status='pending'
                ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id,result""")
            selected = cursor.fetchone()
        if not selected:
            time.sleep(1)
            continue
        run_id, config = selected
        try:
            result, control = run(spark, run_id, **config)
        except Exception as error:
            status, result, control = "failed", {"reason": str(error)[:500]}, None
        else:
            status = "done"
        with closing(connect()) as conn, conn, conn.cursor() as cursor:
            cursor.execute("UPDATE report_runs SET status=%s,result=%s,reference=%s WHERE id=%s",
                           (status, Json(result), Json(control), run_id))
            if status=="done":
                cursor.execute("""INSERT INTO report_publication(name,run_id,directory) VALUES('main',%s,%s)
                    ON CONFLICT(name) DO UPDATE SET run_id=excluded.run_id,directory=excluded.directory,published_at=now()""",
                    (run_id,result["directory"]))


if __name__ == "__main__":
    main()
