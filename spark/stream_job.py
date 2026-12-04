"""
Spark Structured Streaming job: keeps live shipment status up to date.

Flow per micro-batch (inside foreachBatch):
  1. MERGE every new event into silver/shipment_events (dedupe by event_id)
  2. Keep only the latest event per shipment inside the batch
  3. MERGE that into silver/shipment_status, updating ONLY if the new event is newer
     (this is what stops a late event from pushing a shipment backwards)

Run:  python stream_job.py
"""
import threading
import time
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

import config
from spark_session import get_spark

# ---- Contract with the simulator (person 1). Do not change without everyone agreeing.
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("shipment_id", StringType(), False),
    StructField("status", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("location", StringType(), True),
])

STATUS_SCHEMA = StructType([
    StructField("shipment_id", StringType(), False),
    StructField("status", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("location", StringType(), True),
    StructField("last_event_id", StringType(), True),
])


def ensure_tables(spark) -> None:
    """Create both Delta tables empty if they don't exist yet (required before the first MERGE)."""
    if not DeltaTable.isDeltaTable(spark, str(config.SILVER_EVENTS)):
        (spark.createDataFrame([], EVENT_SCHEMA).write.format("delta")
         .mode("overwrite").save(str(config.SILVER_EVENTS)))
    if not DeltaTable.isDeltaTable(spark, str(config.SILVER_STATUS)):
        (spark.createDataFrame([], STATUS_SCHEMA).write.format("delta")
         .mode("overwrite").save(str(config.SILVER_STATUS)))


def latest_per_shipment(df: DataFrame) -> DataFrame:
    """
    If one batch has several events for the same shipment, keep only the newest one.
    MERGE fails if the source has more than one row matching the same target row,
    so this step is required.
    """
    w = Window.partitionBy("shipment_id").orderBy(
        F.col("event_time").desc(), F.col("event_id").desc()
    )
    return (df.withColumn("rn", F.row_number().over(w))
              .filter(F.col("rn") == 1)
              .drop("rn"))


def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Runs once per micro-batch. This is where all the logic lives."""
    spark = batch_df.sparkSession
    batch_df = batch_df.persist()
    try:
        # 1) Events table: insert only event_ids we haven't seen (safe to replay)
        (DeltaTable.forPath(spark, str(config.SILVER_EVENTS)).alias("t")
            .merge(batch_df.alias("s"), "t.event_id = s.event_id")
            .whenNotMatchedInsertAll()
            .execute())

        # 2) One row per shipment inside this batch
        latest = latest_per_shipment(batch_df)

        # 3) Status table: update only when the incoming event is NEWER (late-event guard)
        (DeltaTable.forPath(spark, str(config.SILVER_STATUS)).alias("t")
            .merge(latest.alias("s"), "t.shipment_id = s.shipment_id")
            .whenMatchedUpdate(
                condition="s.event_time > t.event_time",
                set={
                    "status": "s.status",
                    "event_time": "s.event_time",
                    "location": "s.location",
                    "last_event_id": "s.event_id",
                },
            )
            .whenNotMatchedInsert(values={
                "shipment_id": "s.shipment_id",
                "status": "s.status",
                "event_time": "s.event_time",
                "location": "s.location",
                "last_event_id": "s.event_id",
            })
            .execute())

        print(f"[batch {batch_id}] processed at {datetime.now(timezone.utc).isoformat()}")
    finally:
        batch_df.unpersist()


def write_heartbeat() -> None:
    """Tell the Airflow supervisor the job is alive, even when no new data arrives."""
    config.HEARTBEAT.parent.mkdir(parents=True, exist_ok=True)
    config.HEARTBEAT.write_text(datetime.now(timezone.utc).isoformat(), encoding="utf-8")


def heartbeat_loop(query, every_seconds: int = 30) -> None:
    """Runs in a background thread while the stream is active."""
    while query.isActive:
        write_heartbeat()
        time.sleep(every_seconds)


def main() -> None:
    spark = get_spark()
    ensure_tables(spark)

    stream = (
        spark.readStream
        .schema(EVENT_SCHEMA)                    # schema is required for file streams
        .option("maxFilesPerTrigger", 50)
        .json(str(config.BRONZE_EVENTS))
    )

    query = (
        stream.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", str(config.CHECKPOINT))
        .trigger(processingTime="10 seconds")
        .start()
    )

    threading.Thread(target=heartbeat_loop, args=(query,), daemon=True).start()
    print("stream started. Ctrl+C to stop.")
    query.awaitTermination()


if __name__ == "__main__":
    main()
