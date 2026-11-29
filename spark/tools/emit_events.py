"""
Test helper: writes ONE event as a JSON file into bronze, the same way the simulator will.

Usage:
  python tools/emit_events.py e1 S001 picked_up 2026-11-20T08:00:00 Alexandria
"""
import json
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "spark"))
import config  # noqa: E402

event_id, shipment_id, status, event_time, location = sys.argv[1:6]
event = {
    "event_id": event_id,
    "shipment_id": shipment_id,
    "status": status,
    "event_time": event_time,
    "location": location,
}

config.BRONZE_EVENTS.mkdir(parents=True, exist_ok=True)
# Unique file name so two writes never collide
path = config.BRONZE_EVENTS / f"{event_id}_{uuid.uuid4().hex[:8]}.json"
path.write_text(json.dumps(event), encoding="utf-8")
print("written:", path.name)
