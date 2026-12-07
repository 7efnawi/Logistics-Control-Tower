# Role 5 — Part 1: Data Contract Alignment & Sign-Off Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Align `docs/data_contract.md` with the unified 11-column `silver/shipment_status` schema in `spark/config.py` and the implemented `sql/exception_report.sql` predicates, and update the contract status to signed-off.

**Architecture:** `docs/data_contract.md` serves as the single canonical contract across Roles 1–5. Updating Section 2 (`Seam 2`) to document all 11 `STATUS_SCHEMA` columns (`cols 1–6` Role 2, `cols 7–11` Role 3) and the `LEFT JOIN` missing-ping rule in `Silent GPS` keeps docs, Spark, Synapse views, and QA aligned.

**Tech Stack:** Markdown, PySpark `STATUS_SCHEMA` (`spark/config.py`), T-SQL (`sql/exception_report.sql`).

**Spec:** [2026-12-07-role5-qa-docs-master-plan.md](./2026-12-07-role5-qa-docs-master-plan.md)

## Global Constraints

- **Boundary Isolation:** Do NOT modify `simulator/`, `spark/`, `dbt/`, or `sql/synapse/`.
- **Exact Schema Parity:** Every column name and type in `docs/data_contract.md` Section 2 MUST match `spark/config.py:STATUS_SCHEMA` verbatim.

---

### Task 1: Update `docs/data_contract.md` (`Seam 2` 11-Column Schema & Sign-Off)

**Files:**
- Modify: `docs/data_contract.md:1-38`
- Reference: `spark/config.py:57-71`
- Reference: `sql/exception_report.sql:1-85`

**Interfaces:**
**Produces:** Aligned cross-team contract in `docs/data_contract.md` with explicit `silver/shipment_status` 11-column specification and `lct_live` view columns, ready for formal Role 1–5 sign-off.

- [x] **Step 1: Align contract status in `docs/data_contract.md`**
  Set status to `Aligned Baseline — Pending Formal Role 1–5 Sign-Off` until Roles 1–5 confirm sign-off.
- [x] **Step 2: Add `2.1 silver/shipment_status` (11 columns) and `2.2` `lct_live` view columns**
  Document all 11 columns from `spark/config.py:STATUS_SCHEMA` (`shipment_id`, `status`, `event_time`, `location`, `last_event_id`, `ingest_time`, `promised_date`, `avg_speed_kmh`, `ETA`, `at_risk`, `delay_risk_score`) plus `vw_last_ping_live` and `vw_shipment_events_live`.
- [x] **Step 3: Align `Silent GPS` rule with `sql/exception_report.sql`**
  Document the `latest_ping` aggregate (`MAX(CAST(ping_time AS DATETIME2)) AS last_ping_time` from `vw_last_ping_live`) and `LEFT JOIN` missing-ping branch (`last_ping_time IS NULL AND event_time < DATEADD(HOUR, -6, <ref_utc>)`).
- [x] **Step 4: Cross-check all 11 column names against `spark/config.py`**
  Confirm all 11 fields appear in `docs/data_contract.md`.
- [ ] **Step 5: Complete Roles 1–5 review & lock `Signed-Off` status**
  Once Roles 1, 2, 3, 4, and 5 confirm review on PR #24 / team check-in, update `docs/data_contract.md` status to `Signed-Off / Locked Baseline`.
