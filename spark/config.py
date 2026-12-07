"""Shared paths and the canonical Silver shipment_status schema for Spark streaming jobs.

Canonical 11-column ``silver/shipment_status`` schema (shared by stream_job and eta_job):

1. shipment_id   (NOT NULL)  primary key
2. status
3. event_time
4. location
5. last_event_id
6. ingest_time
7. promised_date (NULL until Role 3 enriches)
8. avg_speed_kmh (NULL until Role 3 enriches)
9. ETA           (NULL until Role 3 enriches)
10. at_risk      (false until Role 3 enriches)
11. delay_risk_score (NULL/0 until Role 3 enriches)

Both jobs initialise the full 11 columns so either job can create the Delta table
first without the other job later failing on a missing column.
"""
try:
    from spark.batch_config import build_batch_paths, is_remote_uri, join_lakehouse_path, to_spark_uri
except ImportError:  # pragma: no cover - direct script execution from inside spark/
    from batch_config import build_batch_paths, is_remote_uri, join_lakehouse_path, to_spark_uri

from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
    BooleanType,
    DoubleType,
)

_PATHS = build_batch_paths()

ROOT = _PATHS.root
DATA = _PATHS.data_dir

# Input: JSON Lines written by simulator/generate.py (stream mode)
BRONZE_EVENTS = _PATHS.bronze_events_dir
BRONZE_GPS = _PATHS.bronze_gps_dir

# Output: Delta tables
SILVER_EVENTS = _PATHS.silver_shipment_events   # every event, deduplicated by event_id
SILVER_STATUS = _PATHS.silver_shipment_status   # one row per shipment, latest state
SILVER_LAST_PING = _PATHS.silver_last_ping      # one row per shipment, latest GPS ping

# Stream bookkeeping (one checkpoint per streaming job)
CHECKPOINT = join_lakehouse_path(DATA, "_checkpoints", "status")
CHECKPOINT_GPS = join_lakehouse_path(DATA, "_checkpoints", "gps")

# Heartbeat files for the stream supervisor (one per job)
HEARTBEAT = join_lakehouse_path(DATA, "_heartbeat", "stream_job.txt")
HEARTBEAT_GPS = join_lakehouse_path(DATA, "_heartbeat", "gps_job.txt")

# Canonical 11-column silver/shipment status schema shared by stream_job and eta_job.
STATUS_SCHEMA = StructType(
    [
        StructField("shipment_id", StringType(), False),
        StructField("status", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("location", StringType(), True),
        StructField("last_event_id", StringType(), True),
        StructField("ingest_time", TimestampType(), True),
        StructField("promised_date", TimestampType(), True),  # NULL until Role 3 enriches
        StructField("avg_speed_kmh", DoubleType(), True),  # NULL until Role 3 enriches
        StructField("ETA", TimestampType(), True),  # NULL until Role 3 enriches
        StructField("at_risk", BooleanType(), True),  # false until Role 3 enriches
        StructField("delay_risk_score", DoubleType(), True),  # NULL/0 until Role 3 enriches
    ]
)

__all__ = [
    "BRONZE_EVENTS",
    "BRONZE_GPS",
    "CHECKPOINT",
    "CHECKPOINT_GPS",
    "DATA",
    "HEARTBEAT",
    "HEARTBEAT_GPS",
    "ROOT",
    "SILVER_EVENTS",
    "SILVER_LAST_PING",
    "SILVER_STATUS",
    "STATUS_SCHEMA",
    "is_remote_uri",
    "to_spark_uri",
]
