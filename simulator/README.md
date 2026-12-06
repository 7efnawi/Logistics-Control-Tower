# Simulator

Generates synthetic logistics data: shipments, status events and GPS pings, with deliberate chaos
(late events, duplicate events, stuck shipments, silent GPS). Needs only Python 3.9+ (no extra packages).
The seed is fixed (`--seed 42`), so everyone gets identical data.

## Run (from the repo root)

```
python simulator/generate.py --mode sample       # 20 shipments, for quick tests
python simulator/generate.py --mode backfill     # 3000 shipments over 90 days (history for scorecards)
python simulator/generate.py --mode stream       # drops small files every few seconds (Ctrl+C to stop)
```

Useful options: `--shipments N`, `--days N` (backfill), `--out FOLDER`, `--dup-prob P` (0 to 1),
`--interval SECONDS` and `--speed SIM_SECONDS_PER_REAL_SECOND` (stream).

By default the output goes to the data folder: `$TOWER_DATA_DIR` if set, otherwise `<repo root>/data`.
Everything is written under `<out>/bronze/` (the layout in `docs/data_contract.md`, Seam 1), so the
simulator, `scripts/load_local_sample.py`, `spark/eta_job.py` and `spark/stream_job.py` work together
with no `--out` flag. Do not pass `--out data/bronze` (that would create `data/bronze/bronze/`).
For an isolated run, use a fresh `--out` folder (with `TOWER_DATA_DIR` set to it); deleting only `<out>/bronze/` does not reset downstream state such as the `silver/` Delta tables. The simulator and `scripts/load_local_sample.py` both read `TOWER_DATA_DIR` (default `<repo root>/data`). If you pass `--out FOLDER` to the simulator, set `TOWER_DATA_DIR` to that same folder before running the loader; otherwise leave both at the default.

## Output

JSON Lines (one JSON record per line, files end with `.json`):

```
data/bronze/batch/carriers.json
data/bronze/batch/ports.json
data/bronze/batch/shipments.json
data/bronze/stream/events/events_000001.json     status events
data/bronze/stream/gps/gps_000001.json           GPS pings
```

Files are written under a hidden temp name and then renamed, so Spark never reads a half-written file.

## Schemas

| File | Columns |
|---|---|
| carriers | carrier_id, name |
| ports | port_id, name, country, lat, lon |
| shipments | shipment_id, origin_port_id, origin, origin_lat, origin_lon, destination, dest_lat, dest_lon, carrier_id, lane, pickup_time, promised_date |
| status events | **event_id**, shipment_id, status, event_time, **location**, ingest_time |
| gps pings | shipment_id, lat, lon, speed_kmh, ping_time, ingest_time |

- `event_id = shipment_id:status`, e.g. `S000001:at_port`. Unique and stable: a re-delivered event keeps the same id.
- `location`: the origin port name for `picked_up`, `at_port`, `customs`; the destination city for `out_for_delivery`, `delivered`.
- Status order: `picked_up -> at_port -> customs -> out_for_delivery -> delivered`.
- All timestamps are UTC ISO strings (`2026-11-27T10:00:00Z`).
- `ingest_time` is extra information for debugging; the Spark job ignores it.

## Chaos built in

- ~5% of status events arrive late (`ingest_time` is 1-48h after `event_time`), so they can come after a newer status.
- ~2% of status events are delivered twice with the same `event_id` (tests deduplication).
- ~8% of shipments are stuck more than 48h in one status.
- ~6% of shipments have a GPS gap of 7-12h (silent).
- Carriers differ in speed and delay (SlowWave is the slowest), so scorecards show real differences.

## Stream mode note

Timestamps in stream mode are simulated time (accelerated by `--speed`), not your real clock.
Always use `event_time`, not `ingest_time`, for business logic.
