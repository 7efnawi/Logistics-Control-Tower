"""
All paths live here. Nobody hardcodes a path anywhere else.

ROOT resolves to the repo root locally (spark/ -> repo) and to /opt/airflow
inside the Airflow container (spark/ -> /opt/airflow), so the same code works in both.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("TOWER_DATA_DIR", ROOT / "data"))

# Input: JSON files written by generate.py (stream mode)
BRONZE_EVENTS = DATA / "stream" / "events"
BRONZE_GPS = DATA / "stream" / "gps"

# Output: Delta tables
SILVER_EVENTS = DATA / "silver" / "shipment_events"   # every event, no duplicates
SILVER_STATUS = DATA / "silver" / "shipment_status"   # one row per shipment, latest state
SILVER_LAST_PING = DATA / "silver" / "last_ping"      # latest GPS ping per shipment

# Stream bookkeeping (one checkpoint per streaming job)
CHECKPOINT = DATA / "_checkpoints" / "status"
CHECKPOINT_GPS = DATA / "_checkpoints" / "gps"

# "I'm alive" files for the Airflow supervisor (one per job)
HEARTBEAT = DATA / "_heartbeat" / "stream_job.txt"
HEARTBEAT_GPS = DATA / "_heartbeat" / "gps_job.txt"