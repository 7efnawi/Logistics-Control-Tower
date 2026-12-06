# Spark Streaming (Live Shipment Status & GPS)

## Files
- `config.py`: streaming paths aligned with `batch_config.py` and `docs/data_contract.md`
- `spark_session.py`: shared Delta SparkSession + safe `ensure_delta_table` and local atomic `heartbeat_loop`
- `stream_job.py`: Bronze status events -> `silver/shipment_events` + `silver/shipment_status` (dedupe + late-event guard)
- `gps_job.py`: Bronze GPS pings -> `silver/last_ping` (latest ping guard)
- `tools/emit_events.py`: atomically writes one test event JSON into `data/bronze/stream/events/`
- `check_counts.py`: prints row counts of the three silver Delta tables
- `verify_status.py`: verifies every shipment's `silver/shipment_status` matches its latest `silver/shipment_events` timestamp
- `tests/test_late_events.py`: unit/regression tests for `stream_job.py`, `gps_job.py`, `config.py`, and table safety guards

## Run (from repo root, using `.venv` and Java 17)
```powershell
# 1. Run Spark test suite
.\.venv\Scripts\pytest.exe spark/tests/ -v

# 2. Start the streams (separate terminals)
.\.venv\Scripts\python.exe -m spark.stream_job
.\.venv\Scripts\python.exe -m spark.gps_job

# 3. Emit a single test event or run simulator stream mode
.\.venv\Scripts\python.exe spark/tools/emit_events.py e1 S001 picked_up 2026-11-20T08:00:00Z Alexandria

# 4. Inspect Silver table counts and status consistency
.\.venv\Scripts\python.exe -m spark.check_counts
.\.venv\Scripts\python.exe -m spark.verify_status
```

## Outputs
- `data/silver/shipment_events/`: deduplicated event log (Delta)
- `data/silver/shipment_status/`: one row per shipment, latest event_time state (Delta)
- `data/silver/last_ping/`: one row per shipment, latest GPS ping_time (Delta)
- `data/_heartbeat/stream_job.txt` & `data/_heartbeat/gps_job.txt`: UTC heartbeat timestamps refreshed every 30s
