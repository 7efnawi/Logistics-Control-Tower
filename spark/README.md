# Spark streaming (live shipment status)

## Files
- `config.py`: every path in one place
- `spark_session.py`: Spark + Delta session
- `stream_job.py`: the stream job (MERGE + late-event guard + heartbeat)
- `tools/emit_events.py`: writes one test event into bronze
- `tests/test_late_events.py`: tests for the core rules

## Run
```bash
# 1. from repo root, with .venv active and Java 17 installed
pip install pyspark==3.5.1 delta-spark==3.2.0 pytest

# 2. tests (run from spark/)
cd spark && pytest tests/ -v

# 3. start the stream (keep it running)
python stream_job.py

# 4. in another terminal, send events
python tools/emit_events.py e1 S001 picked_up 2026-11-20T08:00:00 Alexandria
```

## Outputs
- `data/silver/shipment_events/`: every event (Delta)
- `data/silver/shipment_status/`: one row per shipment (Delta)
- `data/_heartbeat/stream_job.txt`: timestamp refreshed every 30s while the stream runs
