"""Role 5 QA tests for sql/exception_report.sql contract & classification logic.

Runs 100% locally ($0) using Python stdlib (unittest + sqlite3) and
simulator/generate.py backfill data.
"""
from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
EXCEPTION_SQL = REPO_ROOT / "sql" / "exception_report.sql"
SIMULATOR_PY = REPO_ROOT / "simulator" / "generate.py"


def _classify_exceptions(
    status_rows: list[dict],
    ping_rows: list[dict],
    ref_time_iso: str,
) -> list[dict]:
    """Mirror sql/exception_report.sql classification in in-memory SQLite."""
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
                shipment_id TEXT PRIMARY KEY,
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
                    r["status"],
                    r["event_time"],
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

        rows = con.execute(
            """
            WITH status_base AS (
                SELECT *
                FROM vw_shipment_status_live
                WHERE COALESCE(status, '') <> 'delivered'
            ),
            classified AS (
                SELECT
                    s.shipment_id,
                    s.status,
                    CASE
                        WHEN s.at_risk = 1
                          OR (s.ETA IS NOT NULL AND s.promised_date IS NOT NULL
                              AND datetime(s.ETA) > datetime(s.promised_date))
                        THEN 1 ELSE 0
                    END AS is_at_risk,
                    CASE
                        WHEN s.event_time IS NOT NULL
                         AND datetime(s.event_time) < datetime(?, '-48 hours')
                        THEN 1 ELSE 0
                    END AS is_stuck,
                    CASE
                        WHEN (p.ping_time IS NULL AND s.event_time IS NOT NULL
                              AND datetime(s.event_time) < datetime(?, '-6 hours'))
                          OR (p.ping_time IS NOT NULL
                              AND datetime(p.ping_time) < datetime(?, '-6 hours'))
                        THEN 1 ELSE 0
                    END AS is_silent
                FROM status_base AS s
                LEFT JOIN vw_last_ping_live AS p
                  ON s.shipment_id = p.shipment_id
            )
            SELECT * FROM classified
            WHERE is_at_risk = 1 OR is_stuck = 1 OR is_silent = 1
            ORDER BY shipment_id
            """,
            (ref_time_iso, ref_time_iso, ref_time_iso),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        con.close()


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
    """Verify At Risk, Stuck (>48h), Silent (>6h), and edge cases."""

    def test_delivered_shipments_are_excluded(self) -> None:
        results = _classify_exceptions(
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

    def test_stuck_and_silent_exact_hour_boundaries(self) -> None:
        ref_time = "2026-12-10T12:00:00Z"
        results = _classify_exceptions(
            status_rows=[
                # 48h 01m old -> stuck
                {
                    "shipment_id": "S_STUCK",
                    "status": "customs",
                    "event_time": "2026-12-08T11:59:00Z",
                },
                # 47h 59m old, ping 5h 59m old -> healthy
                {
                    "shipment_id": "S_OK",
                    "status": "customs",
                    "event_time": "2026-12-08T12:01:00Z",
                },
                # 10h old, no ping -> silent via LEFT JOIN
                {
                    "shipment_id": "S_NO_PING",
                    "status": "picked_up",
                    "event_time": "2026-12-10T02:00:00Z",
                },
            ],
            ping_rows=[
                {"shipment_id": "S_STUCK", "ping_time": "2026-12-10T11:00:00Z"},
                {"shipment_id": "S_OK", "ping_time": "2026-12-10T06:01:00Z"},
            ],
            ref_time_iso=ref_time,
        )
        by_id = {r["shipment_id"]: r for r in results}
        self.assertEqual(set(by_id.keys()), {"S_STUCK", "S_NO_PING"})
        self.assertEqual(by_id["S_STUCK"]["is_stuck"], 1)
        self.assertEqual(by_id["S_STUCK"]["is_silent"], 0)
        self.assertEqual(by_id["S_NO_PING"]["is_silent"], 1)

    def test_at_risk_flagged_before_promised_date(self) -> None:
        # Current ref_time is BEFORE promised_date, yet ETA > promised_date
        results = _classify_exceptions(
            status_rows=[
                {
                    "shipment_id": "S_RISK",
                    "status": "at_port",
                    "event_time": "2026-12-10T10:00:00Z",
                    "promised_date": "2026-12-12T00:00:00Z",
                    "ETA": "2026-12-13T06:00:00Z",
                    "at_risk": True,
                }
            ],
            ping_rows=[
                {"shipment_id": "S_RISK", "ping_time": "2026-12-10T11:30:00Z"}
            ],
            ref_time_iso="2026-12-10T12:00:00Z",
        )
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["is_at_risk"], 1)
        self.assertEqual(results[0]["is_stuck"], 0)
        self.assertEqual(results[0]["is_silent"], 0)

    def test_simulator_backfill_zero_duplicates_and_exceptions(self) -> None:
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
            latest_status: dict[str, dict] = {}
            for ev_file in sorted((bronze_dir / "stream" / "events").glob("events_*.json")):
                for line in ev_file.read_text(encoding="utf-8").splitlines():
                    if not line.strip():
                        continue
                    ev = json.loads(line)
                    sid = ev["shipment_id"]
                    if sid not in latest_status or ev["event_time"] > latest_status[sid]["event_time"]:
                        latest_status[sid] = ev

            latest_ping: dict[str, dict] = {}
            for gp_file in sorted((bronze_dir / "stream" / "gps").glob("gps_*.json")):
                for line in gp_file.read_text(encoding="utf-8").splitlines():
                    if not line.strip():
                        continue
                    gp = json.loads(line)
                    sid = gp["shipment_id"]
                    if sid not in latest_ping or gp["ping_time"] > latest_ping[sid]["ping_time"]:
                        latest_ping[sid] = gp

            # Most of the 100 shipments have arrived by "now" (some near-now events may still be in flight)
            self.assertGreaterEqual(len(latest_status), 90)
            self.assertLessEqual(len(latest_status), 100)
            max_clock = max(r["event_time"] for r in latest_status.values())

            results = _classify_exceptions(
                status_rows=list(latest_status.values()),
                ping_rows=list(latest_ping.values()),
                ref_time_iso=max_clock,
            )
            # Every returned shipment must be active (not delivered) and unique
            returned_ids = [r["shipment_id"] for r in results]
            self.assertEqual(len(returned_ids), len(set(returned_ids)))
            for r in results:
                self.assertNotEqual(r["status"], "delivered")


if __name__ == "__main__":
    unittest.main()
