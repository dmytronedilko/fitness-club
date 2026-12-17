"""Streaming job over the `entries` topic. Foundation: Kafka source, event schema, checkpoint;
each micro-batch is only counted. Windows and the panel are added with the analytics stage."""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CHECKPOINT = "/data/checkpoints/stream"

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("member_id", StringType()),
        StructField("club_id", StringType()),
        StructField("direction", StringType()),
        StructField("event_time", StringType()),
    ]
)


def log_batch(batch: DataFrame, batch_id: int) -> None:
    print(f"batch {batch_id}: {batch.count()} events")


def main() -> None:
    spark = SparkSession.builder.appName("fitclub-stream").getOrCreate()
    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "broker:9092"))
        .option("subscribe", os.environ.get("EVENTS_TOPIC", "entries"))
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )
    query = events.writeStream.option("checkpointLocation", CHECKPOINT).foreachBatch(log_batch).start()
    query.awaitTermination()


if __name__ == "__main__":
    main()
