"""Shared paths for Spark streaming jobs, aligned with batch_config and docs/data_contract.md."""
try:
    from spark.batch_config import build_batch_paths, is_remote_uri, join_lakehouse_path, to_spark_uri
except ImportError:  # pragma: no cover - direct script execution from inside spark/
    from batch_config import build_batch_paths, is_remote_uri, join_lakehouse_path, to_spark_uri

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
    "is_remote_uri",
    "to_spark_uri",
]
