import os
from contextlib import closing
from datetime import timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType

from common import connect
from stream_sessions import sessions_sink


def sink(table):
    assert table in ("stream_panel","stream_panel_short")
    def write(batch,batch_id):
        with closing(connect()) as connection, connection, connection.cursor() as cursor:
            for row in batch.toLocalIterator():
                if row.club_id == "__control__":
                    continue
                cursor.execute(f"""INSERT INTO {table}(club_id,window_start,window_end,ins,outs)
                    VALUES (%s,%s,%s,%s,%s) ON CONFLICT(club_id,window_start) DO UPDATE SET
                    window_end=excluded.window_end,ins=excluded.ins,outs=excluded.outs""",
                    (row.club_id, row.window.start.replace(tzinfo=timezone.utc),
                     row.window.end.replace(tzinfo=timezone.utc), row.ins, row.outs))
        if table=="stream_panel":
            print(f"stream.batch_committed id={batch_id}", flush=True)
    return write


def main():
    spark=SparkSession.builder.appName("Fitness event-time windows").config("spark.sql.session.timeZone","UTC").getOrCreate()
    schema=StructType().add("event_id","string").add("member_id","string").add("club_id","string").add("direction","string").add("event_time","string")
    raw=(spark.readStream.format("kafka").option("kafka.bootstrap.servers",os.getenv("KAFKA_BROKER","kafka:9092"))
         .option("subscribe","entries").option("startingOffsets","earliest").load()
         .select(F.from_json(F.col("value").cast("string"),schema).alias("event")).select("event.*")
         .withColumn("event_time",F.to_timestamp("event_time"))
         .where("event_id IS NOT NULL AND club_id IS NOT NULL AND member_id IS NOT NULL AND event_time IS NOT NULL "
                "AND direction IN ('in','out','watermark')"))
    events=raw.withWatermark("event_time",os.getenv("WATERMARK_DELAY","3 minutes")).dropDuplicates(["event_time","event_id"])

    def windows(duration,table,path):
        frame=events.groupBy(F.window("event_time",duration),"club_id").agg(
            F.sum(F.when(F.col("direction")=="in",1).otherwise(0)).alias("ins"),
            F.sum(F.when(F.col("direction")=="out",1).otherwise(0)).alias("outs"))
        return (frame.writeStream.outputMode("append").option("checkpointLocation",path)
                .trigger(processingTime="3 seconds").foreachBatch(sink(table)).start())

    queries=[windows("15 minutes","stream_panel","/checkpoint/entries")]
    if os.getenv("STREAM_EXTENSIONS","on")=="on":
        queries.append(windows("5 minutes","stream_panel_short","/checkpoint/entries-short"))
        queries.append(raw.writeStream.option("checkpointLocation","/checkpoint/sessions")
                       .trigger(processingTime="4 seconds").foreachBatch(sessions_sink).start())
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            query.stop()


if __name__=="__main__":
    main()
