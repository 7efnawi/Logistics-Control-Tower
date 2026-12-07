# Role 5 — Part 4: Demo Script, Live Serverless Check & Dry-Run Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prepare the final Demo Script (`docs/demo_script.md`) with exact SQL queries and screenshot checklist for the 4 required proof points, plus the Days 19–20 Dry-Run and Day 21 Final Delivery runbook.

**Architecture:** `docs/demo_script.md` sequences the live walkthrough across Synapse Built-in Serverless SQL (`lct_live`), Dedicated SQL Pool (`lct_dw`, resumed only for the demo window), Airflow UI, and `docs/architecture.md`.

**Tech Stack:** Azure Synapse Studio (`lct_live` & `lct_dw`), T-SQL (`sql/exception_report.sql`), Apache Airflow UI, Markdown.

**Spec:** [role5_sql_qa_docs_tasks.md](../role5_sql_qa_docs_tasks.md) & [2026-12-07-role5-qa-docs-master-plan.md](./2026-12-07-role5-qa-docs-master-plan.md)

## Global Constraints

- **Cost Rule:** Keep `lct_dw` **Paused** before and immediately after the Dry-run (Days 19–20) and Day 21 Demo. `lct_live` (Serverless SQL) has `$0` idle cost.
- **View-Only Seam:** All live exception queries run against `lct_live.dbo.vw_shipment_status_live` and `dbo.vw_last_ping_live`.

---

### Task 1: Write Demo Script & Dry-Run Runbook (`docs/demo_script.md`)

**Files:**
- Create: `docs/demo_script.md`, `docs/screenshots/README.md`
- Reference: `docs/role5_sql_qa_docs_tasks.md`
- Reference: `sql/exception_report.sql`
- Reference: `sql/synapse/03_validate_marts.sql`

- [x] **Step 1: Write `docs/demo_script.md` & `docs/screenshots/README.md`**
  Include:
  1. Dry-Run (Days 19–20) pre-flight checklist.
  2. Exact SQL queries and expected visual proof for all 4 demo points:
     - Proof 1: `vw_shipment_status_live` joined with `vw_shipment_events_live` + late-event immunity (`delivered` never regresses).
     - Proof 2: Early `at_risk` flagging (`ETA > promised_date` before `promised_date`).
     - Proof 3: `mart_carrier_scorecards` (`avg_transit_hours`, ≥ 3 months, `FastLine` vs. `SlowWave`).
     - Proof 4: `sql/exception_report.sql` (`At risk`, `Stuck > 48h`, `Silent > 6h`) + Airflow DAGs + Architecture Diagram.
  3. Separate `dry_run/` & `final/` screenshot instructions and post-demo `lct_dw` **Pause** verification step.
- [x] **Step 2: Verify all relative links in `docs/demo_script.md` and `docs/screenshots/README.md`**
  Confirm every referenced file exists in the repository.

---

### Task 2: Live Azure Execution & Screenshot Capture (Days 19–21)

**Files:**
- External: Synapse Studio (`synapse-logistics-depi19`), Airflow UI

- [ ] **Step 1: Validate `sql/exception_report.sql` on `lct_live` (`Built-in` Serverless SQL)**
  Confirm non-zero or expected counts match live `silver/` data.
- [ ] **Step 2: Capture the 4 Proof Screenshots during Days 19–20 Dry-Run**
  Verify all 4 proofs are ready before Day 21 presentation, and **Pause `lct_dw`** immediately afterward.
