"""Export clean, deduplicated Star Schema CSVs from local DuckDB + Silver Delta for Power BI.

Reads:
  1. `data/local_warehouse.duckdb` (`main.int_shipment_milestones`, `raw.carriers`, `raw.ports`, `raw.shipments`)
  2. Active files (from `_delta_log/*.json`) of `data/silver/shipment_status` and `data/silver/last_ping`
     — NEVER reads raw `*.parquet` directly, because unvacuumed Delta folders retain superseded files.

Writes UTF-8 CSVs (without BOM) to `powerbi/data/`:
  - dim_date.csv
  - dim_carrier.csv
  - dim_port.csv
  - dim_lane.csv
  - fact_shipments.csv
  - fact_live_exceptions.csv

Usage:
    .\\.venv\\Scripts\\python.exe scripts/export_powerbi_data.py
"""
from __future__ import annotations

import argparse
import csv
import json
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA_DIR = Path(os.environ.get("TOWER_DATA_DIR") or (ROOT / "data"))
DEFAULT_OUT_DIR = ROOT / "powerbi" / "data"

STATUS_ORDER = {
    "picked_up": 1,
    "at_port": 2,
    "customs": 3,
    "out_for_delivery": 4,
    "delivered": 5,
}
STATUS_LABEL = {
    "picked_up": "Picked Up",
    "at_port": "At Port",
    "customs": "Customs",
    "out_for_delivery": "Out for Delivery",
    "delivered": "Delivered",
}


def read_delta_active_files(table_dir: Path) -> list[Path]:
    """Return active Parquet file paths by replaying Delta `_delta_log/*.json` add/remove actions.

    Raises RuntimeError if a checkpoint Parquet exists so callers can use PySpark instead of
    silently reading stale or incomplete log state.
    """
    log_dir = table_dir / "_delta_log"
    if not log_dir.exists():
        raise FileNotFoundError(f"Missing Delta transaction log: {log_dir}")

    checkpoints = sorted(log_dir.glob("*.checkpoint*.parquet"))
    if checkpoints:
        raise RuntimeError(
            f"Delta table {table_dir} contains checkpoint file(s) ({checkpoints[0].name}). "
            "Use PySpark or deltalake to resolve active files."
        )

    commit_logs = sorted(p for p in log_dir.glob("*.json") if not p.name.startswith("."))
    if not commit_logs:
        raise FileNotFoundError(f"No JSON commit logs found in {log_dir}")

    active: dict[str, Path] = {}
    for log_file in commit_logs:
        with open(log_file, "r", encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                entry = json.loads(line)
                if "add" in entry:
                    rel = unquote(entry["add"]["path"])
                    active[rel] = (table_dir / rel).resolve()
                elif "remove" in entry:
                    rel = unquote(entry["remove"]["path"])
                    active.pop(rel, None)

    missing = [p for p in active.values() if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Active Delta parquet file missing: {missing[0]}")
    return sorted(active.values())


def load_delta_into_duckdb(con: duckdb.DuckDBPyConnection, view_name: str, table_dir: Path) -> list[str]:
    """Register a temporary DuckDB view over only the active files of a Delta table."""
    files = read_delta_active_files(table_dir)
    if not files:
        raise ValueError(f"Delta table {table_dir} has zero active parquet files.")
    quoted_files = ", ".join("'" + p.as_posix().replace("'", "''") + "'" for p in files)
    con.execute(
        f"CREATE OR REPLACE TEMP VIEW {view_name} AS "
        f"SELECT * FROM read_parquet([{quoted_files}], union_by_name=true);"
    )
    return [r[0] for r in con.execute(f"DESCRIBE {view_name}").fetchall()]


def _format_cell(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            val = val.astimezone(timezone.utc).replace(tzinfo=None)
        return val.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(val, date):
        return val.strftime("%Y-%m-%d")
    if isinstance(val, float):
        if val != val:  # NaN
            return ""
        return f"{val:.6f}".rstrip("0").rstrip(".")
    return str(val)


def write_csv(path: Path, headers: list[str], rows: list[tuple[Any, ...]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        for row in rows:
            writer.writerow([_format_cell(v) for v in row])
    return len(rows)


def build_dim_date_rows(min_dt: date, max_dt: date) -> list[tuple[Any, ...]]:
    start = date(min_dt.year, min_dt.month, 1)
    # Full end month
    if max_dt.month == 12:
        end = date(max_dt.year, 12, 31)
    else:
        end = date(max_dt.year, max_dt.month + 1, 1) - timedelta(days=1)

    rows: list[tuple[Any, ...]] = []
    cur = start
    while cur <= end:
        quarter_num = ((cur.month - 1) // 3) + 1
        month_start = date(cur.year, cur.month, 1)
        rows.append(
            (
                cur,
                cur.year,
                f"Q{quarter_num} {cur.year}",
                cur.month,
                cur.strftime("%b"),
                cur.strftime("%b %Y"),
                month_start,
                cur.year * 100 + cur.month,
            )
        )
        cur += timedelta(days=1)
    return rows


def _to_naive_utc(val: Any) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            return val.astimezone(timezone.utc).replace(tzinfo=None)
        return val
    return None


def classify_exception_type(is_at_risk: int, is_stuck: int, is_silent: int) -> str:
    flags = []
    if is_at_risk:
        flags.append("At Risk")
    if is_stuck:
        flags.append("Stuck")
    if is_silent:
        flags.append("Silent")
    if not flags:
        return "Healthy"
    return " + ".join(flags)


def classify_risk_band(score: float | None) -> str:
    if score is None:
        return "Low (<20)"
    if score >= 70:
        return "Critical (70+)"
    if score >= 40:
        return "High (40-69)"
    if score >= 20:
        return "Moderate (20-39)"
    return "Low (<20)"


def export_powerbi_data(data_dir: Path, out_dir: Path, duckdb_path: Path | None = None) -> dict[str, int]:
    db_path = duckdb_path or (data_dir / "local_warehouse.duckdb")
    if not db_path.exists():
        raise FileNotFoundError(f"DuckDB warehouse not found: {db_path}")

    silver_status_dir = data_dir / "silver" / "shipment_status"
    silver_ping_dir = data_dir / "silver" / "last_ping"

    con = duckdb.connect(str(db_path), read_only=True)
    counts: dict[str, int] = {}
    try:
        status_cols = load_delta_into_duckdb(con, "tmp_silver_status", silver_status_dir)
        ping_cols = load_delta_into_duckdb(con, "tmp_silver_ping", silver_ping_dir)

        has_location = "location" in status_cols
        has_risk_score = "delay_risk_score" in status_cols
        has_speed = "avg_speed_kmh" in status_cols
        has_eta = "ETA" in status_cols
        has_at_risk = "at_risk" in status_cols
        has_promised = "promised_date" in status_cols

        location_expr = "CAST(s.location AS VARCHAR)" if has_location else "CAST(NULL AS VARCHAR)"
        risk_expr = "CAST(s.delay_risk_score AS DOUBLE)" if has_risk_score else "CAST(NULL AS DOUBLE)"
        speed_expr = "CAST(s.avg_speed_kmh AS DOUBLE)" if has_speed else "CAST(NULL AS DOUBLE)"
        eta_expr = "CAST(s.ETA AS TIMESTAMP)" if has_eta else "CAST(NULL AS TIMESTAMP)"
        at_risk_expr = "CASE WHEN COALESCE(CAST(s.at_risk AS BOOLEAN), FALSE) THEN 1 ELSE 0 END" if has_at_risk else "0"
        promised_expr = "CAST(s.promised_date AS TIMESTAMP)" if has_promised else "CAST(sh.promised_date AS TIMESTAMP)"

        # Defensive checks for last_ping columns
        assert "shipment_id" in ping_cols and "ping_time" in ping_cols

        # 1. dim_carrier
        carrier_rows = con.execute(
            """
            SELECT
                carrier_id,
                name AS carrier_name,
                carrier_id || ' · ' || name AS carrier_label
            FROM raw.carriers
            ORDER BY carrier_id
            """
        ).fetchall()
        counts["dim_carrier"] = write_csv(
            out_dir / "dim_carrier.csv",
            ["carrier_id", "carrier_name", "carrier_label"],
            carrier_rows,
        )

        # 2. dim_port
        port_rows = con.execute(
            """
            SELECT port_id, name AS port_name, country, lat, lon
            FROM raw.ports
            ORDER BY port_id
            """
        ).fetchall()
        counts["dim_port"] = write_csv(
            out_dir / "dim_port.csv",
            ["port_id", "port_name", "country", "lat", "lon"],
            port_rows,
        )

        # 3. dim_lane
        lane_rows = con.execute(
            """
            SELECT DISTINCT
                sh.lane,
                sh.origin_port_id,
                COALESCE(p.name, sh.origin) AS origin_port_name,
                sh.destination AS destination_city,
                CAST(sh.dest_lat AS DOUBLE) AS dest_lat,
                CAST(sh.dest_lon AS DOUBLE) AS dest_lon
            FROM raw.shipments sh
            LEFT JOIN raw.ports p ON sh.origin_port_id = p.port_id
            ORDER BY sh.lane
            """
        ).fetchall()
        counts["dim_lane"] = write_csv(
            out_dir / "dim_lane.csv",
            ["lane", "origin_port_id", "origin_port_name", "destination_city", "dest_lat", "dest_lon"],
            lane_rows,
        )

        # 4. fact_shipments (1 row per shipment_id from dbt int_shipment_milestones + silver status)
        fact_raw = con.execute(
            f"""
            SELECT
                m.shipment_id,
                m.carrier_id,
                m.origin_port_id,
                m.lane,
                m.destination_city,
                m.current_status,
                m.is_delivered,
                m.is_on_time,
                CAST(m.scheduled_pickup_at AS DATE) AS pickup_date,
                CAST(m.delivered_at AS DATE) AS delivery_date,
                CAST(m.pickup_month AS DATE) AS pickup_month,
                CAST(m.delivery_month AS DATE) AS delivery_month,
                CAST(m.scheduled_pickup_at AS TIMESTAMP) AS scheduled_pickup_at,
                CAST(m.promised_at AS TIMESTAMP) AS promised_at,
                CAST(m.picked_up_at AS TIMESTAMP) AS picked_up_at,
                CAST(m.at_port_at AS TIMESTAMP) AS at_port_at,
                CAST(m.customs_at AS TIMESTAMP) AS customs_at,
                CAST(m.out_for_delivery_at AS TIMESTAMP) AS out_for_delivery_at,
                CAST(m.delivered_at AS TIMESTAMP) AS delivered_at,
                ROUND(CAST(m.port_dwell_hours AS DOUBLE), 2) AS port_dwell_hours,
                ROUND(CAST(m.customs_hours AS DOUBLE), 2) AS customs_hours,
                ROUND(CAST(m.total_transit_hours AS DOUBLE), 2) AS total_transit_hours,
                ROUND(CAST(m.delay_hours AS DOUBLE), 2) AS delay_hours,
                ROUND({speed_expr}, 2) AS avg_speed_kmh,
                ROUND({risk_expr}, 0) AS delay_risk_score,
                {at_risk_expr} AS at_risk
            FROM main.int_shipment_milestones m
            LEFT JOIN tmp_silver_status s
                ON m.shipment_id = s.shipment_id
            ORDER BY m.shipment_id
            """
        ).fetchall()

        fact_rows: list[tuple[Any, ...]] = []
        for r in fact_raw:
            status = r[5] or "picked_up"
            fact_rows.append(
                (
                    r[0],  # shipment_id
                    r[1],  # carrier_id
                    r[2],  # origin_port_id
                    r[3],  # lane
                    r[4],  # destination_city
                    status,
                    STATUS_LABEL.get(status, status),
                    STATUS_ORDER.get(status, 0),
                    r[6],  # is_delivered
                    r[7],  # is_on_time
                    r[8],  # pickup_date
                    r[9],  # delivery_date
                    r[10],  # pickup_month
                    r[11],  # delivery_month
                    r[12],  # scheduled_pickup_at
                    r[13],  # promised_at
                    r[14],  # picked_up_at
                    r[15],  # at_port_at
                    r[16],  # customs_at
                    r[17],  # out_for_delivery_at
                    r[18],  # delivered_at
                    r[19],  # port_dwell_hours
                    r[20],  # customs_hours
                    r[21],  # total_transit_hours
                    r[22],  # delay_hours
                    r[23],  # avg_speed_kmh
                    r[24],  # delay_risk_score
                    r[25],  # at_risk
                )
            )

        counts["fact_shipments"] = write_csv(
            out_dir / "fact_shipments.csv",
            [
                "shipment_id",
                "carrier_id",
                "origin_port_id",
                "lane",
                "destination_city",
                "current_status",
                "status_label",
                "status_stage_order",
                "is_delivered",
                "is_on_time",
                "pickup_date",
                "delivery_date",
                "pickup_month",
                "delivery_month",
                "scheduled_pickup_at",
                "promised_at",
                "picked_up_at",
                "at_port_at",
                "customs_at",
                "out_for_delivery_at",
                "delivered_at",
                "port_dwell_hours",
                "customs_hours",
                "total_transit_hours",
                "delay_hours",
                "avg_speed_kmh",
                "delay_risk_score",
                "at_risk",
            ],
            fact_rows,
        )

        # 5. dim_date (covers min pickup through max promised/delivered)
        min_dt, max_dt = con.execute(
            """
            SELECT
                MIN(CAST(scheduled_pickup_at AS DATE)),
                MAX(GREATEST(
                    CAST(scheduled_pickup_at AS DATE),
                    COALESCE(CAST(promised_at AS DATE), CAST(scheduled_pickup_at AS DATE)),
                    COALESCE(CAST(delivered_at AS DATE), CAST(scheduled_pickup_at AS DATE))
                ))
            FROM main.int_shipment_milestones
            """
        ).fetchone()
        date_rows = build_dim_date_rows(min_dt, max_dt)
        counts["dim_date"] = write_csv(
            out_dir / "dim_date.csv",
            ["Date", "Year", "Quarter", "MonthNum", "Month", "MonthYear", "MonthStart", "YearMonthKey"],
            date_rows,
        )

        # 6. fact_live_exceptions (mirrors sql/exception_report.sql exactly with replay ref_time = MAX(event_time))
        ref_time_raw = con.execute("SELECT MAX(CAST(event_time AS TIMESTAMP)) FROM tmp_silver_status").fetchone()[0]
        ref_time = _to_naive_utc(ref_time_raw)
        if ref_time is None:
            raise ValueError("silver/shipment_status has no non-null event_time values.")

        live_raw = con.execute(
            f"""
            WITH latest_ping AS (
                SELECT
                    shipment_id,
                    ARG_MAX(CAST(lat AS DOUBLE), CAST(ping_time AS TIMESTAMP)) AS ping_lat,
                    ARG_MAX(CAST(lon AS DOUBLE), CAST(ping_time AS TIMESTAMP)) AS ping_lon,
                    MAX(CAST(ping_time AS TIMESTAMP)) AS last_ping_time
                FROM tmp_silver_ping
                GROUP BY shipment_id
            )
            SELECT
                s.shipment_id,
                sh.carrier_id,
                sh.origin_port_id,
                sh.lane,
                sh.destination AS destination_city,
                s.status,
                CAST(s.event_time AS TIMESTAMP) AS event_time,
                {location_expr} AS location,
                {promised_expr} AS promised_date,
                {eta_expr} AS ETA,
                ROUND({speed_expr}, 2) AS avg_speed_kmh,
                {at_risk_expr} AS at_risk_flag,
                ROUND({risk_expr}, 0) AS delay_risk_score,
                p.last_ping_time,
                COALESCE(p.ping_lat, CAST(sh.origin_lat AS DOUBLE)) AS current_lat,
                COALESCE(p.ping_lon, CAST(sh.origin_lon AS DOUBLE)) AS current_lon
            FROM tmp_silver_status s
            INNER JOIN raw.shipments sh
                ON s.shipment_id = sh.shipment_id
            LEFT JOIN latest_ping p
                ON s.shipment_id = p.shipment_id
            WHERE COALESCE(s.status, '') <> 'delivered'
            ORDER BY COALESCE({risk_expr}, 0) DESC, s.shipment_id
            """
        ).fetchall()

        cutoff_48h = ref_time - timedelta(hours=48)
        cutoff_6h = ref_time - timedelta(hours=6)

        live_rows: list[tuple[Any, ...]] = []
        for r in live_raw:
            (
                shipment_id,
                carrier_id,
                origin_port_id,
                lane,
                dest_city,
                status,
                event_time_raw,
                location,
                promised_raw,
                eta_raw,
                avg_speed,
                at_risk_flag,
                risk_score,
                last_ping_raw,
                cur_lat,
                cur_lon,
            ) = r

            event_time = _to_naive_utc(event_time_raw)
            promised_dt = _to_naive_utc(promised_raw)
            eta_dt = _to_naive_utc(eta_raw)
            last_ping_dt = _to_naive_utc(last_ping_raw)

            is_at_risk = 1 if (at_risk_flag == 1 or (eta_dt is not None and promised_dt is not None and eta_dt > promised_dt)) else 0
            is_stuck = 1 if (event_time is not None and event_time < cutoff_48h) else 0
            is_silent = 1 if (
                (last_ping_dt is None and event_time is not None and event_time < cutoff_6h)
                or (last_ping_dt is not None and last_ping_dt < cutoff_6h)
            ) else 0
            is_any = 1 if (is_at_risk or is_stuck or is_silent) else 0

            hours_in_status = (
                None
                if (event_time is None or ref_time < event_time)
                else round((ref_time - event_time).total_seconds() / 3600.0, 2)
            )
            hours_since_ping = (
                None
                if (last_ping_dt is None or ref_time < last_ping_dt)
                else round((ref_time - last_ping_dt).total_seconds() / 3600.0, 2)
            )

            live_rows.append(
                (
                    shipment_id,
                    carrier_id,
                    origin_port_id,
                    lane,
                    dest_city,
                    status,
                    STATUS_LABEL.get(status, status),
                    STATUS_ORDER.get(status, 0),
                    event_time,
                    location or dest_city,
                    promised_dt,
                    eta_dt,
                    avg_speed,
                    risk_score,
                    classify_risk_band(risk_score),
                    last_ping_dt,
                    hours_in_status,
                    hours_since_ping,
                    is_at_risk,
                    is_stuck,
                    is_silent,
                    is_any,
                    classify_exception_type(is_at_risk, is_stuck, is_silent),
                    round(cur_lat, 5) if cur_lat is not None else None,
                    round(cur_lon, 5) if cur_lon is not None else None,
                    ref_time,
                )
            )

        counts["fact_live_exceptions"] = write_csv(
            out_dir / "fact_live_exceptions.csv",
            [
                "shipment_id",
                "carrier_id",
                "origin_port_id",
                "lane",
                "destination_city",
                "status",
                "status_label",
                "status_stage_order",
                "event_time",
                "location",
                "promised_date",
                "ETA",
                "avg_speed_kmh",
                "delay_risk_score",
                "risk_band",
                "last_ping_time",
                "hours_in_status",
                "hours_since_ping",
                "is_at_risk",
                "is_stuck",
                "is_silent",
                "is_any_exception",
                "exception_type",
                "current_lat",
                "current_lon",
                "ref_time",
            ],
            live_rows,
        )
    finally:
        con.close()

    return counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Export clean Star Schema CSVs for Power BI")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    args = parser.parse_args(argv)

    counts = export_powerbi_data(args.data_dir, args.out_dir)
    print(f"Exported Power BI CSVs to {args.out_dir}: {counts}")


if __name__ == "__main__":
    main()
