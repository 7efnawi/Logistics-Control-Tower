# Logistics Control Tower — QA Verification Report (Role 5)

> **Owner:** Faiza (Role 5 — SQL Exception Report + QA + Docs)  
> **Scope:** Local (`$0`) QA verification of `sql/exception_report.sql` (detail + summary queries) and cross-reference to upstream Role 2/3/4 test suites.

---

## 1. Exception Report & Seam QA (`tests/qa/test_exception_report.py`)

Executed `python -m unittest tests/qa/test_exception_report.py -v` (**6/6 passed**):

| Check | Verified Behavior | Status |
|---|---|---|
| **View-Only Seam** | `sql/exception_report.sql` queries `dbo.vw_shipment_status_live` & `dbo.vw_last_ping_live` only (no raw `OPENROWSET`) | **PASS** |
| **Hour-Boundary & Future-Time Guards** | Uses `DATEADD(HOUR, -48, @ref_time)` and `DATEADD(HOUR, -6, @ref_time)` instead of `DATEDIFF(HOUR, ...)`, and returns `NULL` durations when `ref_time < event_time` | **PASS** |
| **Missing-Ping `LEFT JOIN`** | Active shipments with `NULL` ping and `event_time < ref_time - 6h` are flagged `is_silent = 1` with `hours_since_ping = NULL` | **PASS** |
| **Delivered Exclusion** | `delivered` shipments are excluded from both detail and summary counts even when timestamps are older than 48h or `at_risk = 1` | **PASS** |
| **Isolated `At Risk` Branches** | Both `at_risk = 0` with `ETA > promised_date` and `at_risk = 1` with `ETA IS NULL` are flagged `is_at_risk = 1` **before** `promised_date` arrives | **PASS** |
| **Simulator Backfill QA** | 100-shipment backfill (`--seed 42`) emits GPS + event files, yields zero duplicate `shipment_id`s, and `sql/exception_report.sql` detail + summary counts match independent expectations | **PASS** |

---

## 2. Upstream Streaming & Batch QA Cross-Reference

- **Late-Event Protection (Role 2):** Covered by `spark/tests/test_late_events.py` (`s.event_time > t.event_time` guard ensures out-of-order `at_port` events never regress `delivered`).
- **ETA & `at_risk` Enrichment (Role 3):** Covered by `spark/tests/test_eta_job.py`, `spark/tests/test_eta_math.py`, and `spark/tests/test_risk_eval.py`.
- **Analytical KPI Marts (Role 4):** `dbt build --target local` (DuckDB) verified `mart_on_time_delivery`, `mart_port_dwell_time`, `mart_customs_time`, and `mart_carrier_scorecards` (≥ 3 months history).

---

## 3. Pending Live Azure Verification (Role 5 — Part 4)

- Run `sql/exception_report.sql` on `lct_live` (Built-in Serverless SQL) once Role 2 populates `silver/` Delta tables and Role 4 deploys `01_serverless_views.sql`.
- Capture the 4 demo proof screenshots (late-event immunity, early `at_risk`, 3+ month `mart_carrier_scorecards`, and `sql/exception_report.sql` + Airflow DAGs).
