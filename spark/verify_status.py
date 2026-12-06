import config
from spark_session import get_spark
from pyspark.sql import functions as F

spark = get_spark()
events = spark.read.format("delta").load(str(config.SILVER_EVENTS))
status = spark.read.format("delta").load(str(config.SILVER_STATUS))

latest = (events.groupBy("shipment_id")
          .agg(F.max("event_time").alias("max_event_time")))

joined = status.join(latest, "shipment_id")
print(f"status rows: {status.count()}")
print(f"joined rows: {joined.count()}")   # لازم = 100

mismatch = joined.filter(F.col("event_time") != F.col("max_event_time"))
print(f"shipments with wrong status: {mismatch.count()}")
mismatch.show(10, truncate=False)

spark.stop()