"""Contract & parity tests for Power BI Star Schema CSV export (`scripts/export_powerbi_data.py`)."""
from __future__ import annotations

import csv
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data"
OUT_DIR = ROOT / "powerbi" / "data"
DUCKDB_PATH = DATA_DIR / "local_warehouse.duckdb"


def _read_csv(name: str) -> list[dict[str, str]]:
    path = OUT_DIR / f"{name}.csv"
    assert path.exists(), f"Missing exported CSV: {path}"
    with open(path, "r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


@pytest.fixture(scope="module")
def exports() -> dict[str, list[dict[str, str]]]:
    names = [
        "dim_date",
        "dim_carrier",
        "dim_port",
        "dim_lane",
        "fact_shipments",
        "fact_live_exceptions",
    ]
    return {name: _read_csv(name) for name in names}


def test_row_counts_and_unique_keys(exports: dict[str, list[dict[str, str]]]) -> None:
    assert len(exports["dim_carrier"]) == 4
    assert len(exports["dim_port"]) == 3
    assert len(exports["dim_lane"]) > 0
    assert len(exports["dim_date"]) >= 90
    assert len(exports["fact_shipments"]) == 3000

    for table, pk in [
        ("dim_date", "Date"),
        ("dim_carrier", "carrier_id"),
        ("dim_port", "port_id"),
        ("dim_lane", "lane"),
        ("fact_shipments", "shipment_id"),
        ("fact_live_exceptions", "shipment_id"),
    ]:
        keys = [r[pk] for r in exports[table]]
        assert all(keys), f"Blank primary key {pk} in {table}"
        assert len(keys) == len(set(keys)), f"Duplicate primary key {pk} in {table}"


def test_referential_integrity(exports: dict[str, list[dict[str, str]]]) -> None:
    dates = {r["Date"] for r in exports["dim_date"]}
    carriers = {r["carrier_id"] for r in exports["dim_carrier"]}
    ports = {r["port_id"] for r in exports["dim_port"]}
    lanes = {r["lane"] for r in exports["dim_lane"]}

    for row in exports["fact_shipments"]:
        assert row["carrier_id"] in carriers
        assert row["origin_port_id"] in ports
        assert row["lane"] in lanes
        assert row["pickup_date"] in dates
        if row["delivery_date"]:
            assert row["delivery_date"] in dates

    for row in exports["fact_live_exceptions"]:
        assert row["carrier_id"] in carriers
        assert row["origin_port_id"] in ports
        assert row["lane"] in lanes


def test_on_time_delivery_parity_with_dbt_mart(exports: dict[str, list[dict[str, str]]]) -> None:
    con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
    try:
        mart_rows = con.execute(
            """
            SELECT
                CAST(delivery_month AS DATE)::VARCHAR AS m,
                delivered_shipments,
                on_time_shipments,
                CAST(on_time_delivery_pct AS DOUBLE) AS pct
            FROM main.mart_on_time_delivery
            ORDER BY m
            """
        ).fetchall()
    finally:
        con.close()

    by_month: dict[str, list[int]] = {}
    for row in exports["fact_shipments"]:
        if row["is_delivered"] == "1" and row["delivery_month"] and row["is_on_time"] in ("0", "1"):
            by_month.setdefault(row["delivery_month"], []).append(int(row["is_on_time"]))

    assert len(mart_rows) >= 3
    for month_str, delivered_cnt, on_time_cnt, pct in mart_rows:
        vals = by_month[month_str]
        assert len(vals) == delivered_cnt
        assert sum(vals) == on_time_cnt
        assert round(sum(vals) * 100.0 / len(vals), 2) == pct


def test_live_exceptions_contract_and_no_delivered(exports: dict[str, list[dict[str, str]]]) -> None:
    live = exports["fact_live_exceptions"]
    assert len(live) > 0
    for row in live:
        assert row["status"] != "delivered"
        is_at_risk = int(row["is_at_risk"])
        is_stuck = int(row["is_stuck"])
        is_silent = int(row["is_silent"])
        assert is_at_risk in (0, 1)
        assert is_stuck in (0, 1)
        assert is_silent in (0, 1)
        assert int(row["is_any_exception"]) == (1 if (is_at_risk or is_stuck or is_silent) else 0)
        if row["hours_in_status"]:
            assert float(row["hours_in_status"]) >= 0
        if row["hours_since_ping"]:
            assert float(row["hours_since_ping"]) >= 0
        assert row["current_lat"] != "" and row["current_lon"] != ""
