"""
Local Development Warehouse Loader (Role 4 — $0 Offline Adapter)

Reads synthetic Bronze JSON Lines produced by `simulator/generate.py`
and materializes:
  1. `data/gold/daily_shipment_facts/daily_shipment_facts.parquet`
  2. `raw.{carriers, ports, shipments, daily_shipment_facts}` in `data/local_warehouse.duckdb`

This lets Role 4 develop and test all dbt staging, intermediate, and mart models
locally while waiting for Role 3's Spark Batch job (`gold/daily_shipment_facts`).

Usage:
    .\.venv\Scripts\python.exe simulator/generate.py --mode backfill --days 100 --shipments 600
    .\.venv\Scripts\python.exe scripts/load_local_sample.py
"""
import argparse
import json
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = Path(os.environ.get("TOWER_DATA_DIR") or (ROOT / "data"))
BRONZE_DIR = DATA_DIR / "bronze"
GOLD_PARQUET = DATA_DIR / "gold" / "daily_shipment_facts" / "daily_shipment_facts.parquet"
DUCKDB_PATH = Path(os.environ.get("DUCKDB_PATH") or (DATA_DIR / "local_warehouse.duckdb"))


def load_jsonl(path: Path) -> list[dict]:
    with open(path, "r", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def build_daily_facts_rows(shipments: list[dict], events: list[dict]) -> list[dict]:
    """Pivot shipment status events into 1 fact row per shipment_id (using earliest event_time per status)."""
    milestones: dict[str, dict[str, str]] = {}
    latest_status: dict[str, tuple[str, str]] = {}

    for ev in events:
        sid = ev["shipment_id"]
        status = ev["status"]
        et = ev["event_time"]

        shp_m = milestones.setdefault(sid, {})
        if status not in shp_m or et < shp_m[status]:
            shp_m[status] = et

        if sid not in latest_status or et > latest_status[sid][0]:
            latest_status[sid] = (et, status)

    rows = []
    for shp in shipments:
        sid = shp["shipment_id"]
        m = milestones.get(sid, {})
        last_et, cur_status = latest_status.get(sid, (shp["pickup_time"], "picked_up"))
        rows.append(
            {
                "shipment_id": sid,
                "fact_date": last_et[:10],
                "carrier_id": shp["carrier_id"],
                "origin_port_id": shp["origin_port_id"],
                "origin": shp["origin"],
                "destination": shp["destination"],
                "lane": shp["lane"],
                "pickup_time": shp["pickup_time"],
                "promised_date": shp["promised_date"],
                "picked_up_at": m.get("picked_up"),
                "at_port_at": m.get("at_port"),
                "customs_at": m.get("customs"),
                "out_for_delivery_at": m.get("out_for_delivery"),
                "delivered_at": m.get("delivered"),
                "current_status": cur_status,
                "is_delivered": 1 if m.get("delivered") else 0,
            }
        )
    return rows


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Load local Bronze data into DuckDB (and Gold Parquet)")
    parser.add_argument(
        "--skip-parquet",
        action="store_true",
        help="Skip writing daily_shipment_facts.parquet (when Spark daily_facts.py already wrote Gold)",
    )
    args = parser.parse_args(argv)

    batch_dir = BRONZE_DIR / "batch"
    events_dir = BRONZE_DIR / "stream" / "events"
    if not (batch_dir / "shipments.json").exists():
        raise FileNotFoundError(
            f"Missing simulator data in {BRONZE_DIR}. Run simulator/generate.py first."
        )

    shipments = load_jsonl(batch_dir / "shipments.json")
    events: list[dict] = []
    for file in sorted(events_dir.glob("events_*.json")):
        events.extend(load_jsonl(file))

    facts_rows = build_daily_facts_rows(shipments, events)
    GOLD_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    facts_tmp_json = GOLD_PARQUET.parent / "_tmp_daily_facts.jsonl"
    with open(facts_tmp_json, "w", encoding="utf-8") as fh:
        for row in facts_rows:
            fh.write(json.dumps(row) + "\n")

    con = duckdb.connect(str(DUCKDB_PATH))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.carriers AS
            SELECT carrier_id, name
            FROM read_json_auto('{(batch_dir / "carriers.json").as_posix()}');
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.ports AS
            SELECT port_id, name, country, lat, lon
            FROM read_json_auto('{(batch_dir / "ports.json").as_posix()}');
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.shipments AS
            SELECT *
            FROM read_json_auto('{(batch_dir / "shipments.json").as_posix()}');
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.daily_shipment_facts AS
            SELECT
                cast(shipment_id as varchar) as shipment_id,
                cast(fact_date as date) as fact_date,
                cast(carrier_id as varchar) as carrier_id,
                cast(origin_port_id as varchar) as origin_port_id,
                cast(origin as varchar) as origin,
                cast(destination as varchar) as destination,
                cast(lane as varchar) as lane,
                cast(pickup_time as timestamp) as pickup_time,
                cast(promised_date as timestamp) as promised_date,
                cast(picked_up_at as timestamp) as picked_up_at,
                cast(at_port_at as timestamp) as at_port_at,
                cast(customs_at as timestamp) as customs_at,
                cast(out_for_delivery_at as timestamp) as out_for_delivery_at,
                cast(delivered_at as timestamp) as delivered_at,
                cast(current_status as varchar) as current_status,
                cast(is_delivered as integer) as is_delivered
            FROM read_json_auto('{facts_tmp_json.as_posix()}');
            """
        )
        if not args.skip_parquet:
            con.execute(
                f"COPY raw.daily_shipment_facts TO '{GOLD_PARQUET.as_posix()}' (FORMAT PARQUET);"
            )
        counts = con.execute(
            """
            SELECT
                (SELECT count(*) FROM raw.carriers) AS carriers,
                (SELECT count(*) FROM raw.ports) AS ports,
                (SELECT count(*) FROM raw.shipments) AS shipments,
                (SELECT count(*) FROM raw.daily_shipment_facts) AS facts
            """
        ).fetchone()
    finally:
        con.close()
        facts_tmp_json.unlink(missing_ok=True)

    parquet_note = "skipped Parquet" if args.skip_parquet else f"Parquet ({GOLD_PARQUET.name})"
    print(
        f"Loaded local DuckDB ({DUCKDB_PATH.name}) & {parquet_note}: "
        f"carriers={counts[0]}, ports={counts[1]}, shipments={counts[2]}, facts={counts[3]}"
    )


if __name__ == "__main__":
    main()
