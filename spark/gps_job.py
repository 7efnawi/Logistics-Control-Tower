"""
Spark Structured Streaming job: Bronze GPS pings -> Silver last_ping.

Maintains one row per shipment_id with the latest ping_time, rejecting null keys
and out-of-order late pings while writing atomically via Delta MERGE.
"""
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

try:
    from spark import config
    from spark.spark_session import ensure_delta_table, get_spark, heartbeat_loop
except ImportError:  # pragma: no cover - direct script execution from inside spark/
    import config
    from spark_session import ensure_delta_table, get_spark, heartbeat_loop

GPS_SCHEMA = StructType([
    StructField("shipment_id", StringType(), False),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("ping_time", TimestampType(), True),
    StructField("ingest_time", TimestampType(), True),
])

LAST_PING_SCHEMA = GPS_SCHEMA


def ensure_table(spark) -> None:
    """Create the empty silver/last_ping Delta table if missing."""
    ensure_delta_table(spark, config.SILVER_LAST_PING, LAST_PING_SCHEMA)


def latest_per_shipment(df: DataFrame) -> DataFrame:
    """Pick a single latest ping per shipment_id with deterministic tie-breakers."""
    order_cols = [F.col("ping_time").desc_nulls_last()]
    if "ingest_time" in df.columns:
        order_cols.append(F.col("ingest_time").desc_nulls_last())
    order_cols.extend([
        F.col("lat").desc_nulls_last(),
        F.col("lon").desc_nulls_last(),
        F.col("speed_kmh").desc_nulls_last(),
    ])
    w = Window.partitionBy("shipment_id").orderBy(*order_cols)
    return (
        df.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Upsert latest valid GPS pings per shipment_id into silver/last_ping."""
    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession
    ping_cols = [field.name for field in LAST_PING_SCHEMA.fields]
    valid_pings = (
        batch_df.select(*ping_cols)
        .filter(F.col("shipment_id").isNotNull() & F.col("ping_time").isNotNull())
    )
    if valid_pings.isEmpty():
        return

    latest = latest_per_shipment(valid_pings)
    (
        DeltaTable.forPath(spark, config.to_spark_uri(config.SILVER_LAST_PING)).alias("t")
        .merge(latest.alias("s"), "t.shipment_id = s.shipment_id")
        .whenMatchedUpdate(
            condition="s.ping_time IS NOT NULL AND (t.ping_time IS NULL OR s.ping_time > t.ping_time)",
            set={
                "lat": "s.lat",
                "lon": "s.lon",
                "speed_kmh": "s.speed_kmh",
                "ping_time": "s.ping_time",
                "ingest_time": "s.ingest_time",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def main() -> None:
    """Start the GPS streaming job and keep its supervisor heartbeat refreshed."""
    spark = get_spark("gps-streaming")
    ensure_table(spark)
    if not config.is_remote_uri(config.BRONZE_GPS):
        Path(config.BRONZE_GPS).mkdir(parents=True, exist_ok=True)

    stream = (
        spark.readStream.schema(GPS_SCHEMA)
        .option("maxFilesPerTrigger", 50)
        .json(config.to_spark_uri(config.BRONZE_GPS))
    )
    query = (
        stream.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", config.to_spark_uri(config.CHECKPOINT_GPS))
        .trigger(processingTime="5 seconds")
        .start()
    )
    heartbeat_loop(query, config.HEARTBEAT_GPS, every_seconds=30)


if __name__ == "__main__":
    main()
