"""Quick row counts for the silver Delta tables."""
try:
    from spark import config
    from spark.spark_session import get_spark
except ImportError:  # pragma: no cover - direct script execution from inside spark/
    import config
    from spark_session import get_spark


def main() -> None:
    spark = get_spark("check-counts")
    try:
        for name, path in [
            ("shipment_events", config.SILVER_EVENTS),
            ("shipment_status", config.SILVER_STATUS),
            ("last_ping", config.SILVER_LAST_PING),
        ]:
            count = spark.read.format("delta").load(config.to_spark_uri(path)).count()
            print(f"{name}: {count}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
