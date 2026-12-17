"""Batch report "visits by trainer and hour": Spark session. The job body is added with the analytics stage."""

import os
import sys

from pyspark.sql import SparkSession


def session() -> SparkSession:
    aqe = os.environ.get("SPARK_AQE", "on") == "on"
    return (
        SparkSession.builder.appName("fitclub-report")
        .config("spark.sql.adaptive.enabled", aqe)
        .config("spark.sql.adaptive.skewJoin.enabled", aqe)
        .config("spark.sql.autoBroadcastJoinThreshold", os.environ.get("BROADCAST_THRESHOLD", "10m"))
        .getOrCreate()
    )


if __name__ == "__main__":
    spark = session()
    print(f"spark {spark.version}: session ok")
    spark.stop()
    sys.exit("the report is not implemented yet (PLAN.md, stage 9)")
