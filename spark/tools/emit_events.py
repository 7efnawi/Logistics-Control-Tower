"""
Test helper: writes one status event JSON file atomically into bronze/stream/events.

Usage:
  python spark/tools/emit_events.py e1 S001 picked_up 2026-11-20T08:00:00Z Alexandria [2026-11-20T08:00:05Z]
"""
from datetime import datetime, timezone
import json
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from spark import config  # noqa: E402


def main() -> None:
    if len(sys.argv) < 6:
        raise SystemExit(
            "Usage: python spark/tools/emit_events.py "
            "<event_id> <shipment_id> <status> <event_time> <location> [ingest_time]"
        )

    event_id, shipment_id, status, event_time, location = sys.argv[1:6]
    ingest_time = (
        sys.argv[6]
        if len(sys.argv) >= 7
        else datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    )
    event = {
        "event_id": event_id,
        "shipment_id": shipment_id,
        "status": status,
        "event_time": event_time,
        "location": location,
        "ingest_time": ingest_time,
    }

    if config.is_remote_uri(config.BRONZE_EVENTS):
        raise SystemExit(f"emit_events.py only writes to local folders, got: {config.BRONZE_EVENTS}")

    out_dir = Path(config.BRONZE_EVENTS)
    out_dir.mkdir(parents=True, exist_ok=True)
    final_path = out_dir / f"{event_id}_{uuid.uuid4().hex[:8]}.json"
    tmp_path = final_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(event) + "\n", encoding="utf-8")
    tmp_path.replace(final_path)
    print("written:", final_path.name)


if __name__ == "__main__":
    main()
