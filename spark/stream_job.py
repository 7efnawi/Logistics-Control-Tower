"""
Spark Structured Streaming job: Bronze status events -> Silver shipment_events + shipment_status.

Guarantees:
1. Event log (silver/shipment_events): deduplicated on event_id (in-batch + MERGE).
2. Current status (silver/shipment_status): late events never overwrite newer state,
   and malformed null-key / null-timestamp events never freeze status.
3. Restart safety: Delta checkpointing + atomic local heartbeat.
"""
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

try:
    from spark import config
    from spark.spark_session import ensure_delta_table, get_spark, heartbeat_loop
except ImportError:  # pragma: no cover - direct script execution from inside spark/
    import config
    from spark_session import ensure_delta_table, get_spark, heartbeat_loop

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("shipment_id", StringType(), False),
    StructField("status", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("location", StringType(), True),
    StructField("ingest_time", TimestampType(), True),
])

# Canonical 11-column silver/shipment_status schema, shared with eta_job.
# stream_job owns columns 1-6; eta_job owns columns 7-11 (NULL until enriched).
STATUS_SCHEMA = config.STATUS_SCHEMA


def ensure_tables(spark) -> None:
    """Create empty Silver Delta tables if missing."""
    ensure_delta_table(spark, config.SILVER_EVENTS, EVENT_SCHEMA)
    ensure_delta_table(spark, config.SILVER_STATUS, STATUS_SCHEMA)


def latest_per_shipment(df: DataFrame) -> DataFrame:
    """Pick the single newest event per shipment in a micro-batch (avoiding MERGE ambiguity)."""
    order_cols = [F.col("event_time").desc_nulls_last()]
    if "ingest_time" in df.columns:
        order_cols.append(F.col("ingest_time").desc_nulls_last())
    order_cols.append(F.col("event_id").desc())
    w = Window.partitionBy("shipment_id").orderBy(*order_cols)
    return (
        df.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Apply one micro-batch to shipment_events and shipment_status via idempotent Delta MERGE."""
    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession
    event_cols = [field.name for field in EVENT_SCHEMA.fields]
    valid_events = (
        batch_df.select(*event_cols)
        .filter(F.col("event_id").isNotNull() & F.col("shipment_id").isNotNull())
    )
    if valid_events.isEmpty():
        return

    # Order before dropDuplicates? Not critical because duplicate deliveries share event_id & event_time,
    # and in-batch dedupe prevents Delta MERGE multiple-source-row errors.
    deduped_events = valid_events.dropDuplicates(["event_id"]).persist()
    try:
        (
            DeltaTable.forPath(spark, config.to_spark_uri(config.SILVER_EVENTS)).alias("t")
            .merge(deduped_events.alias("s"), "t.event_id = s.event_id")
            .whenNotMatchedInsertAll()
            .execute()
        )

        status_candidates = deduped_events.filter(F.col("event_time").isNotNull())
        if status_candidates.isEmpty():
            return

        latest = latest_per_shipment(status_candidates)
        (
            DeltaTable.forPath(spark, config.to_spark_uri(config.SILVER_STATUS)).alias("t")
            .merge(latest.alias("s"), "t.shipment_id = s.shipment_id")
            .whenMatchedUpdate(
                condition="s.event_time IS NOT NULL AND (t.event_time IS NULL OR s.event_time > t.event_time)",
                set={
                    "status": "s.status",
                    "event_time": "s.event_time",
                    "location": "s.location",
                    "last_event_id": "s.event_id",
                    "ingest_time": "s.ingest_time",
                },
            )
            .whenNotMatchedInsert(
                values={
                    "shipment_id": "s.shipment_id",
                    "status": "s.status",
                    "event_time": "s.event_time",
                    "location": "s.location",
                    "last_event_id": "s.event_id",
                    "ingest_time": "s.ingest_time",
                    # Columns 7-11 are owned by Role 3 (eta_job); initialise NULL
                    # so the table keeps the canonical 11-column shape even when
                    # stream_job creates it first.
                    "promised_date": F.lit(None),
                    "avg_speed_kmh": F.lit(None),
                    "ETA": F.lit(None),
                    "at_risk": F.lit(False),
                    "delay_risk_score": F.lit(None),
                }
            )
            .execute()
        )
    finally:
        deduped_events.unpersist()


def main() -> None:
    """Start the status streaming job and keep its supervisor heartbeat refreshed."""
    spark = get_spark()
    ensure_tables(spark)
    if not config.is_remote_uri(config.BRONZE_EVENTS):
        Path(config.BRONZE_EVENTS).mkdir(parents=True, exist_ok=True)

    stream = (
        spark.readStream.schema(EVENT_SCHEMA)
        .option("maxFilesPerTrigger", 50)
        .json(config.to_spark_uri(config.BRONZE_EVENTS))
    )
    query = (
        stream.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", config.to_spark_uri(config.CHECKPOINT))
        .trigger(processingTime="5 seconds")
        .start()
    )
    heartbeat_loop(query, config.HEARTBEAT, every_seconds=30)


if __name__ == "__main__":
    main()
