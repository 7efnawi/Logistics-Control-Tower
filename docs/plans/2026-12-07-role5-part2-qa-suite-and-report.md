# Role 5 — Part 2: Local Exception Report QA Suite & QA Report ($0) Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a zero-cost (`$0`) local QA test suite (`tests/qa/test_exception_report.py`) verifying `sql/exception_report.sql` contracts and exception classification rules against `simulator/generate.py` data, and document the QA findings in `docs/qa_report.md`.

**Architecture:** `tests/qa/test_exception_report.py` validates both static SQL contract rules on `sql/exception_report.sql` (view-only seam, `DATEADD` cutoffs, `LEFT JOIN`, `'delivered'` exclusion) and dynamic execution of both the detail and summary queries from `sql/exception_report.sql` (via a deterministic T-SQL-to-SQLite adapter) against boundary fixtures and `simulator/generate.py` backfill data. `docs/qa_report.md` summarizes the local QA evidence and cross-references `spark/tests/` and `dbt/` test suites.

**Tech Stack:** Python (`unittest`, `sqlite3`, `subprocess`), `simulator/generate.py`, `sql/exception_report.sql`.

**Spec:** [role5_sql_qa_docs_tasks.md](../role5_sql_qa_docs_tasks.md) & [data_contract.md](../data_contract.md)

## Global Constraints

- **View-Only Seam:** Verify `sql/exception_report.sql` queries `dbo.vw_shipment_status_live` and `dbo.vw_last_ping_live` (never raw `OPENROWSET`).
- **Boundary Isolation:** Do NOT modify `simulator/`, `spark/`, `dbt/`, or `sql/synapse/`.
- **Local-First ($0):** All QA tests run offline without Azure compute.

---

### Task 1: Create Local QA Test Suite (`tests/qa/test_exception_report.py`)

**Files:**
- Create: `tests/qa/__init__.py`
- Create: `tests/qa/test_exception_report.py`
- Reference: `sql/exception_report.sql:1-190`
- Reference: `simulator/generate.py:55-120`

**Interfaces:**
- Consumes: `sql/exception_report.sql`, `simulator/generate.py` (`--mode backfill --shipments 100 --days 10 --seed 42`).
- Produces: Automated QA test suite runnable via `python -m unittest tests/qa/test_exception_report.py -v` or `pytest`.

- [x] **Step 1: Write `tests/qa/__init__.py` and `tests/qa/test_exception_report.py`**
  Include:
  1. Static SQL contract tests on `sql/exception_report.sql` (uses `dbo.vw_shipment_status_live` & `dbo.vw_last_ping_live`, no `OPENROWSET`, uses `DATEADD(HOUR, -48` and `DATEADD(HOUR, -6`, uses `LEFT JOIN`, excludes `'delivered'`).
  2. Direct detail + summary query execution tests (`48h 01m` stuck vs `47h 59m` not stuck; `6h 01m` silent vs `5h 59m` not silent; active shipment with `NULL` ping > 6h flagged `Silent`; `ref_time < event_time` `NULL` duration guard; `delivered` shipment excluded even if old; isolated `at_risk = 0` with `ETA > promised_date` and `at_risk = 1` branches).
  3. Simulator backfill QA integration test (`100` shipments, `10` days, `seed 42`): verifies GPS + event files exist, zero duplicate `shipment_id`s, and exact match between `sql/exception_report.sql` output/summary counts and independently derived `Stuck`/`Silent` expectations at the replay clock.
- [x] **Step 2: Run the QA test suite and confirm all tests pass**
  Run: `python -m unittest tests/qa/test_exception_report.py -v`
  Expected: `OK` (6/6 tests pass).

---

### Task 2: Write QA Report (`docs/qa_report.md`)

**Files:**
- Create: `docs/qa_report.md`

- [x] **Step 1: Write `docs/qa_report.md`**
  Document:
  - Test execution scope and observed results from `tests/qa/test_exception_report.py` (`6/6 passed`).
  - Cross-reference to existing `spark/tests/` (`test_late_events.py`, `test_eta_job.py`, `test_risk_eval.py`) and `dbt` KPI models/tests.
  - Pending Azure live verification items (Part 4: running `sql/exception_report.sql` against `lct_live` once `silver/` Delta tables are live).
