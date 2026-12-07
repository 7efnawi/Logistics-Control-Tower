# Logistics Control Tower — Role 5 (SQL Exception Report + QA + Docs) Master Plan

> **For agentic workers:** This is the **master roadmap** for **Role 5 (Faiza — SQL Exception Report + QA + Docs)**. Do **not** execute tasks directly from this file; when starting any part below, first write its dedicated bite-sized implementation plan in `docs/plans/YYYY-MM-DD-role5-partN-<name>.md` using the `writing-plans` skill, then execute it task-by-task.

**Goal:** Complete the remaining Role 5 deliverables—locking `docs/data_contract.md` with the unified 11-column `silver/shipment_status` schema, adding a local QA test suite & QA report (`$0`), writing the full `README.md`, and preparing the Demo Script & Dry-run (Days 19–21).

**Architecture:** `sql/exception_report.sql` queries Role 4's Synapse Serverless SQL views (`lct_live.dbo.vw_shipment_status_live`, `dbo.vw_last_ping_live`) and is orchestrated hourly by `airflow/dags/hourly_exceptions_dag.py`. Role 5 owns the contract sign-off, QA verification (`At risk`, `Stuck > 48h`, `Silent > 6h`, late-event safety, KPI parity), `README.md`, and demo artifacts.

**Tech Stack:** Azure Synapse Serverless SQL (`lct_live`, T-SQL), `pytest==8.3.4`, `duckdb==2.0.1` (local SQL QA), Markdown / Mermaid.

**Source Spec:** [role5_sql_qa_docs_tasks.md](../role5_sql_qa_docs_tasks.md), [architecture.md](../architecture.md), & [data_contract.md](../data_contract.md)

## Global Constraints

- **View-Only Seam:** `sql/exception_report.sql` MUST query `dbo.vw_shipment_status_live` and `dbo.vw_last_ping_live`—never raw ADLS `OPENROWSET` paths.
- **Boundary Isolation:** Do NOT modify `simulator/`, `spark/`, `dbt/`, or `sql/synapse/`.
- **Local-First ($0 Dev):** Build and run all QA tests locally against `simulator/generate.py` data before executing on Azure Serverless SQL.
- **Branch Protection:** `main` is protected (`Ruleset 28378185`); all changes go through feature branches and PRs.

---

## Current Baseline (Already Completed on `origin/main` `d391cc5`)

- [x] `sql/exception_report.sql`: Implemented with `At Risk` (`at_risk = 1 OR ETA > promised_date`), `Stuck` (`DATEADD(HOUR, -48, @ref_time)`), `Silent` (`LEFT JOIN` + `DATEADD(HOUR, -6, @ref_time)`), detailed + summary queries.
- [x] `airflow/dags/hourly_exceptions_dag.py`: Wired `run_exception_report` (`sqlcmd` on Synapse Serverless SQL `lct_live` via `SYNAPSE_SERVERLESS_*`) → XCom JSON → `send_sla_alerts`.
- [x] `docs/architecture.md`: Architecture Diagram v1 (Mermaid) & 5-role seam table.
- [x] `spark/tests/` (Roles 2–3 baseline): Automated tests for `test_late_events.py`, `test_eta_job.py`, `test_risk_eval.py`.

---

## Remaining Work Breakdown (4 Parts)

### Part 1: Data Contract Alignment & Sign-Off (`docs/data_contract.md`)
- **Objective:** Update `docs/data_contract.md` to reflect the unified 11-column `silver/shipment_status` schema (from `spark/config.py` / `2f0a506`) and lock the contract status once reviewed.
- **Deliverables:**
  - Updated `docs/data_contract.md` (11-column `silver/shipment_status` schema, `lct_live` view columns, KPI parity check, signed-off status).
- **Dedicated Plan (Part 1):** [2026-12-07-role5-part1-data-contract-signoff.md](./2026-12-07-role5-part1-data-contract-signoff.md)

### Part 2: Local Exception Report QA Suite & QA Report ($0)
- **Objective:** Verify `sql/exception_report.sql` classification logic (`At risk`, `Stuck > 48h`, `Silent > 6h`, active-only filter, `LEFT JOIN` missing-ping handling, zero duplicates) locally against `simulator/generate.py` data and document QA results.
- **Deliverables:**
  - `tests/qa/test_exception_report.py` (DuckDB/Python QA verification against synthetic `simulator/generate.py` data + `sql/exception_report.sql` contract checks).
  - `docs/qa_report.md` (documenting late-event protection, `at_risk` before `promised_date`, `Stuck`/`Silent` chaos rates vs. simulator, zero duplicates, and dbt KPI parity).
- **Dedicated Plan (when starting Part 2):** `docs/plans/YYYY-MM-DD-role5-part2-qa-suite-and-report.md`

### Part 3: Final Project `README.md`
- **Objective:** Replace the 1-line placeholder in `README.md` with complete, production-ready project documentation.
- **Deliverables:**
  - `README.md`: Project overview (Stream vs. Batch), final Architecture Diagram, repository structure (`simulator/`, `spark/`, `dbt/`, `airflow/`, `sql/`, `docs/`), Local (`$0`) & Azure Synapse quickstart, and the 5 team roles.
- **Dedicated Plan (when starting Part 3):** `docs/plans/YYYY-MM-DD-role5-part3-readme.md`

### Part 4: Demo Script, Azure Serverless Verification & Dry-Run (Days 19–21)
- **Objective:** Prepare the live demo runbook & 4 proof screenshots, validate `sql/exception_report.sql` on live Azure `lct_live` (`Built-in` Serverless SQL), and lead the Days 19–20 Dry-run and Day 21 Final Delivery.
- **Trigger / Blocker:** Role 2 `silver/` Delta tables + Role 4 `01_serverless_views.sql` deployed on Azure.
- **Deliverables:**
  - `docs/demo_script.md` (4 required proof points: late-event protection in `vw_shipment_status_live`, early `at_risk` flagging, `mart_carrier_scorecards` ≥ 3 months, `sql/exception_report.sql` + Airflow DAGs).
  - Live Azure `lct_live` validation & screenshots for Dry-run (Days 19–20) and Final Delivery (Day 21).
- **Dedicated Plan (when starting Part 4):** `docs/plans/YYYY-MM-DD-role5-part4-demo-and-dry-run.md`

---

## Execution Order & Dependency Flow

```text
[Part 1: Data Contract Sign-Off] ──► [Part 2: Local QA Suite & QA Report ($0)]
                                                   │
                                                   ▼
                                      [Part 3: Final README.md]
                                                   │
                                                   ▼
                  (Azure silver/ + Views Ready) ──► [Part 4: Live Serverless Check, Demo Script & Dry-Run]
```
