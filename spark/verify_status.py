"""Verify silver/shipment_status matches the latest event per shipment in silver/shipment_events."""
from pyspark.sql import functions as F

try:
    from spark import config
    from spark.spark_session import get_spark
except ImportError:  # pragma: no cover - direct script execution from inside spark/
    import config
    from spark_session import get_spark


def main() -> None:
    spark = get_spark("verify-status")
    try:
        events = spark.read.format("delta").load(config.to_spark_uri(config.SILVER_EVENTS))
        status = spark.read.format("delta").load(config.to_spark_uri(config.SILVER_STATUS))

        latest = (
            events.filter(F.col("event_time").isNotNull())
            .groupBy("shipment_id")
            .agg(F.max("event_time").alias("max_event_time"))
        )

        # Left join from latest so shipments present in events but missing from status are flagged.
        joined = latest.join(status, "shipment_id", "left")
        print(f"expected shipments: {latest.count()}")
        print(f"status rows: {status.count()}")

        mismatch = joined.filter(~F.col("event_time").eqNullSafe(F.col("max_event_time")))
        print(f"shipments with missing or stale status: {mismatch.count()}")
        mismatch.show(10, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
