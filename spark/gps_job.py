"""
Spark Structured Streaming job: آخر GPS ping لكل شحنة -> silver/last_ping
MERGE بالـ shipment_id، والتحديث بس لو الـ ping الجديد أحدث (ping_time).
Run: python gps_job.py
"""
import threading
import time
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType

import config
from spark_session import get_spark

GPS_SCHEMA = StructType([
    StructField("shipment_id", StringType(), False),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("ping_time", TimestampType(), True),
    StructField("ingest_time", TimestampType(), True),
])

LAST_PING_SCHEMA = StructType([
    StructField("shipment_id", StringType(), False),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("ping_time", TimestampType(), True),
])


def ensure_table(spark) -> None:
    if not DeltaTable.isDeltaTable(spark, str(config.SILVER_LAST_PING)):
        (spark.createDataFrame([], LAST_PING_SCHEMA).write.format("delta")
         .mode("overwrite").save(str(config.SILVER_LAST_PING)))


def latest_per_shipment(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("shipment_id").orderBy(F.col("ping_time").desc())
    return (df.withColumn("rn", F.row_number().over(w))
              .filter(F.col("rn") == 1)
              .drop("rn"))


def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    spark = batch_df.sparkSession
    batch_df = batch_df.persist()
    try:
        latest = latest_per_shipment(batch_df.select(
            "shipment_id", "lat", "lon", "speed_kmh", "ping_time"))
        (DeltaTable.forPath(spark, str(config.SILVER_LAST_PING)).alias("t")
            .merge(latest.alias("s"), "t.shipment_id = s.shipment_id")
            .whenMatchedUpdate(
                condition=("s.ping_time IS NOT NULL AND "
                           "(t.ping_time IS NULL OR s.ping_time > t.ping_time)"),
                set={"lat": "s.lat", "lon": "s.lon",
                     "speed_kmh": "s.speed_kmh", "ping_time": "s.ping_time"})
            .whenNotMatchedInsertAll()
            .execute())
        print(f"[gps batch {batch_id}] {datetime.now(timezone.utc).isoformat()}")
    finally:
        batch_df.unpersist()


def heartbeat_loop(query, every_seconds: int = 30) -> None:
    config.HEARTBEAT_GPS.parent.mkdir(parents=True, exist_ok=True)
    while query.isActive:
        config.HEARTBEAT_GPS.write_text(
            datetime.now(timezone.utc).isoformat(), encoding="utf-8")
        time.sleep(every_seconds) 


def main() -> None:
    spark = get_spark()
    ensure_table(spark)

    config.BRONZE_GPS.mkdir(parents=True, exist_ok=True)
    stream = (spark.readStream
              .schema(GPS_SCHEMA)
              .option("maxFilesPerTrigger", 50)
              .json(str(config.BRONZE_GPS)))

    query = (stream.writeStream
             .foreachBatch(process_batch)
             .option("checkpointLocation", str(config.CHECKPOINT_GPS))
             .trigger(processingTime="10 seconds")
             .start())

    threading.Thread(target=heartbeat_loop, args=(query,), daemon=True).start()
    print("gps stream started. Ctrl+C to stop.")
    query.awaitTermination()


if __name__ == "__main__":
    main()