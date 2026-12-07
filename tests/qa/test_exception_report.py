"""Role 5 QA tests executing sql/exception_report.sql contracts and logic locally ($0).

Translates T-SQL dialect constructs in sql/exception_report.sql to SQLite so both
the detailed query and summary-count query run directly against test fixtures and
simulator/generate.py backfill output.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import json
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
EXCEPTION_SQL = REPO_ROOT / "sql" / "exception_report.sql"
SIMULATOR_PY = REPO_ROOT / "simulator" / "generate.py"


def _tsql_to_sqlite_batches(sql_text: str) -> list[str]:
    """Convert sql/exception_report.sql T-SQL batches into executable SQLite statements."""
    cleaned = re.sub(r"(?m)^\s*--.*$", "", sql_text)
    cleaned = re.sub(r"(?im)^\s*USE\s+\w+;\s*$", "", cleaned)
    cleaned = re.sub(r"(?im)^\s*GO\s*$", "", cleaned)
    cleaned = re.sub(r"(?im)^\s*DECLARE\s+@ref_time\s+.*?;\s*$", "", cleaned)
    cleaned = re.sub(r";\s*WITH\b", "WITH", cleaned, flags=re.IGNORECASE)
    cleaned = cleaned.replace("dbo.vw_shipment_status_live", "vw_shipment_status_live")
    cleaned = cleaned.replace("dbo.vw_last_ping_live", "vw_last_ping_live")
    cleaned = re.sub(r"CAST\(([^)]+?)\s+AS\s+DATETIME2\)", r"datetime(\1)", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(
        r"CAST\(\s*(.*?)\s+AS\s+DECIMAL\(\d+,\s*\d+\)\s*\)",
        r"ROUND(\1, 2)",
        cleaned,
        flags=re.IGNORECASE | re.DOTALL,
    )
    cleaned = re.sub(
        r"DATEADD\(\s*HOUR\s*,\s*(-?\d+)\s*,\s*@ref_time\s*\)",
        r"datetime(?, '\1 hours')",
        cleaned,
        flags=re.IGNORECASE,
    )
    cleaned = re.sub(
        r"DATEDIFF\(\s*SECOND\s*,\s*([^,]+?)\s*,\s*([^)]+?)\s*\)",
        r"(strftime('%s', \2) - strftime('%s', \1))",
        cleaned,
        flags=re.IGNORECASE,
    )
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


def _run_exception_report(
    status_rows: list[dict],
    ping_rows: list[dict],
    ref_time_iso: str,
) -> tuple[list[dict], dict]:
    """Execute both queries from sql/exception_report.sql in in-memory SQLite."""
    batches = _tsql_to_sqlite_batches(EXCEPTION_SQL.read_text(encoding="utf-8"))
    if len(batches) != 2:
        raise AssertionError(f"Expected 2 SQL statements (detail + summary), got {len(batches)}")

    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    try:
        con.execute(
            """
            CREATE TABLE vw_shipment_status_live (
                shipment_id TEXT PRIMARY KEY,
                status TEXT,
                event_time TEXT,
                promised_date TEXT,
                ETA TEXT,
                at_risk INTEGER
            )
            """
        )
        con.execute(
            """
            CREATE TABLE vw_last_ping_live (
                shipment_id TEXT,
                ping_time TEXT
            )
            """
        )
        con.executemany(
            """
            INSERT INTO vw_shipment_status_live
                (shipment_id, status, event_time, promised_date, ETA, at_risk)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    r["shipment_id"],
                    r.get("status"),
                    r.get("event_time"),
                    r.get("promised_date"),
                    r.get("ETA"),
                    1 if r.get("at_risk") else 0,
                )
                for r in status_rows
            ],
        )
        con.executemany(
            "INSERT INTO vw_last_ping_live (shipment_id, ping_time) VALUES (?, ?)",
            [(p["shipment_id"], p["ping_time"]) for p in ping_rows],
        )

        detail_sql = batches[0].replace("@ref_time", "datetime(?)")
        summary_sql = batches[1].replace("@ref_time", "datetime(?)")
        detail_rows = [
            dict(r) for r in con.execute(detail_sql, [ref_time_iso] * detail_sql.count("?")).fetchall()
        ]
        summary_row = dict(
            con.execute(summary_sql, [ref_time_iso] * summary_sql.count("?")).fetchone()
        )
        return detail_rows, summary_row
    finally:
        con.close()


def _latest_records(files: list[Path], time_key: str) -> dict[str, dict]:
    """Read JSONL files and retain the latest record per shipment_id by time_key."""
    latest: dict[str, dict] = {}
    for path in files:
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            sid = row["shipment_id"]
            if sid not in latest or row[time_key] > latest[sid][time_key]:
                latest[sid] = row
    return latest


def _parse_utc(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


class TestExceptionReportContract(unittest.TestCase):
    """Verify sql/exception_report.sql adheres to Role 4/5 architectural seams."""

    def test_queries_serverless_views_only(self) -> None:
        sql_text = EXCEPTION_SQL.read_text(encoding="utf-8")
        lowered = sql_text.lower()
        self.assertIn("dbo.vw_shipment_status_live", lowered)
        self.assertIn("dbo.vw_last_ping_live", lowered)
        self.assertNotIn("openrowset", lowered)

    def test_uses_dateadd_cutoffs_and_left_join_and_excludes_delivered(self) -> None:
        sql_text = EXCEPTION_SQL.read_text(encoding="utf-8")
        upper = sql_text.upper()
        self.assertIn("DATEADD(HOUR, -48", upper)
        self.assertIn("DATEADD(HOUR, -6", upper)
        self.assertNotIn("DATEDIFF(HOUR", upper)
        self.assertIn("LEFT JOIN", upper)
        self.assertIn("<> 'DELIVERED'", upper)


class TestExceptionClassificationQA(unittest.TestCase):
    """Verify At Risk, Stuck (>48h), Silent (>6h), summary counts, and edge cases."""

    def test_delivered_shipments_are_excluded(self) -> None:
        results, summary = _run_exception_report(
            status_rows=[
                {
                    "shipment_id": "S_DELIV",
                    "status": "delivered",
                    "event_time": "2026-12-01T00:00:00Z",
                    "promised_date": "2026-12-02T00:00:00Z",
                    "ETA": "2026-12-05T00:00:00Z",
                    "at_risk": True,
                }
            ],
            ping_rows=[],
            ref_time_iso="2026-12-10T00:00:00Z",
        )
        self.assertEqual(results, [])
        self.assertEqual(summary["total_exceptions"], 0)

    def test_stuck_silent_boundaries_and_future_timestamp_guards(self) -> None:
        ref_time = "2026-12-10T12:00:00Z"
        results, summary = _run_exception_report(
            status_rows=[
                {"shipment_id": "S_STUCK", "status": "customs", "event_time": "2026-12-08T11:59:00Z"},
                {"shipment_id": "S_OK", "status": "customs", "event_time": "2026-12-08T12:01:00Z"},
                {"shipment_id": "S_NO_PING", "status": "picked_up", "event_time": "2026-12-10T02:00:00Z"},
                # Future event_time with silent ping -> hours_in_status must stay NULL (not negative)
                {"shipment_id": "S_FUTURE", "status": "at_port", "event_time": "2026-12-10T13:00:00Z"},
            ],
            ping_rows=[
                {"shipment_id": "S_STUCK", "ping_time": "2026-12-10T11:00:00Z"},
                {"shipment_id": "S_OK", "ping_time": "2026-12-10T06:01:00Z"},
                {"shipment_id": "S_FUTURE", "ping_time": "2026-12-10T05:00:00Z"},
            ],
            ref_time_iso=ref_time,
        )
        by_id = {r["shipment_id"]: r for r in results}
        self.assertEqual(set(by_id.keys()), {"S_STUCK", "S_NO_PING", "S_FUTURE"})
        self.assertEqual((by_id["S_STUCK"]["is_stuck"], by_id["S_STUCK"]["is_silent"]), (1, 0))
        self.assertEqual(by_id["S_NO_PING"]["is_silent"], 1)
        self.assertIsNone(by_id["S_NO_PING"]["hours_since_ping"])
        self.assertIsNone(by_id["S_FUTURE"]["hours_in_status"])
        self.assertEqual(summary, {"at_risk_count": 0, "stuck_count": 1, "silent_count": 2, "total_exceptions": 3})

    def test_at_risk_branches_isolated_before_promised_date(self) -> None:
        results, summary = _run_exception_report(
            status_rows=[
                # Branch 1: at_risk=0, but ETA > promised_date
                {
                    "shipment_id": "S_ETA",
                    "status": "at_port",
                    "event_time": "2026-12-10T10:00:00Z",
                    "promised_date": "2026-12-12T00:00:00Z",
                    "ETA": "2026-12-13T06:00:00Z",
                    "at_risk": False,
                },
                # Branch 2: at_risk=1 even when ETA is NULL
                {
                    "shipment_id": "S_FLAG",
                    "status": "customs",
                    "event_time": "2026-12-10T10:00:00Z",
                    "promised_date": "2026-12-12T00:00:00Z",
                    "ETA": None,
                    "at_risk": True,
                },
            ],
            ping_rows=[
                {"shipment_id": "S_ETA", "ping_time": "2026-12-10T11:30:00Z"},
                {"shipment_id": "S_FLAG", "ping_time": "2026-12-10T11:30:00Z"},
            ],
            ref_time_iso="2026-12-10T12:00:00Z",
        )
        self.assertEqual({r["shipment_id"] for r in results}, {"S_ETA", "S_FLAG"})
        self.assertTrue(all(r["is_at_risk"] == 1 and r["is_stuck"] == 0 and r["is_silent"] == 0 for r in results))
        self.assertEqual(summary["at_risk_count"], 2)

    def test_simulator_backfill_matches_independent_exception_expectations(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            out_dir = Path(tmpdir)
            subprocess.run(
                [
                    sys.executable,
                    str(SIMULATOR_PY),
                    "--mode",
                    "backfill",
                    "--shipments",
                    "100",
                    "--days",
                    "10",
                    "--seed",
                    "42",
                    "--out",
                    str(out_dir),
                ],
                check=True,
                capture_output=True,
                text=True,
            )

            bronze_dir = out_dir / "bronze"
            event_files = sorted((bronze_dir / "stream" / "events").glob("events_*.json"))
            gps_files = sorted((bronze_dir / "stream" / "gps").glob("gps_*.json"))
            self.assertTrue(event_files)
            self.assertTrue(gps_files)

            latest_status = _latest_records(event_files, "event_time")
            latest_ping = _latest_records(gps_files, "ping_time")
            self.assertGreaterEqual(len(latest_status), 90)
            self.assertGreater(len(latest_ping), 0)

            max_clock = max(r["event_time"] for r in latest_status.values())
            ref_dt = _parse_utc(max_clock)
            expected: dict[str, tuple[int, int]] = {}
            for sid, row in latest_status.items():
                if row["status"] == "delivered":
                    continue
                ev_dt = _parse_utc(row["event_time"])
                ping_dt = _parse_utc(latest_ping[sid]["ping_time"]) if sid in latest_ping else None
                stuck = int(ev_dt < ref_dt - timedelta(hours=48))
                silent = int(
                    (ping_dt is None and ev_dt < ref_dt - timedelta(hours=6))
                    or (ping_dt is not None and ping_dt < ref_dt - timedelta(hours=6))
                )
                if stuck or silent:
                    expected[sid] = (stuck, silent)

            self.assertGreater(len(expected), 0, "Expected non-empty active exceptions in seeded backfill")

            results, summary = _run_exception_report(
                status_rows=list(latest_status.values()),
                ping_rows=list(latest_ping.values()),
                ref_time_iso=max_clock,
            )
            actual = {r["shipment_id"]: (r["is_stuck"], r["is_silent"]) for r in results}
            self.assertEqual(len(results), len(actual))
            self.assertEqual(actual, expected)
            self.assertEqual(summary["total_exceptions"], len(expected))
            self.assertEqual(summary["stuck_count"], sum(s for s, _ in expected.values()))
            self.assertEqual(summary["silent_count"], sum(si for _, si in expected.values()))


if __name__ == "__main__":
    unittest.main()
