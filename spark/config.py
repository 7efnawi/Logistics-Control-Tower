"""
All paths live here. Nobody hardcodes a path anywhere else.

ROOT resolves to the repo root locally (spark/ -> repo) and to /opt/airflow
inside the Airflow container (spark/ -> /opt/airflow), so the same code works in both.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("TOWER_DATA_DIR", ROOT / "data"))

# Input: JSON files written by the simulator (person 1)
BRONZE_EVENTS = DATA / "bronze" / "status_events"

# Output: Delta tables
SILVER_EVENTS = DATA / "silver" / "shipment_events"   # every event, no duplicates
SILVER_STATUS = DATA / "silver" / "shipment_status"   # one row per shipment, latest state

# Stream bookkeeping
CHECKPOINT = DATA / "_checkpoints" / "status"          # Spark's memory of what it processed
HEARTBEAT = DATA / "_heartbeat" / "stream_job.txt"     # "I'm alive" file for the Airflow supervisor
