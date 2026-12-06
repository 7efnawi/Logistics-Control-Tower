"""Quick row counts for the silver Delta tables."""
import config
from spark_session import get_spark

spark = get_spark()

for name, path in [
    ("shipment_events", config.SILVER_EVENTS),
    ("shipment_status", config.SILVER_STATUS),
    ("last_ping", config.SILVER_LAST_PING),
]:
    print(f"{name}: {spark.read.format('delta').load(str(path)).count()}")

spark.stop()