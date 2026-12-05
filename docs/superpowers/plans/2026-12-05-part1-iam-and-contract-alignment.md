# Part 1: Azure IAM, Team Alignment & Data Contract Lock Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Lock all cross-team data contracts (paths, schemas, formats, KPI definitions) in versioned documentation and prepare the Azure IAM & PR #2 alignment checklist so Roles 1, 2, 3, and 5 can integrate without schema or permission mismatches.

**Architecture:** Formalize the seam contracts between Simulator (Role 1), Spark Streaming (Role 2), Spark Batch & ETA (Role 3), Synapse + dbt (Role 4), and SQL QA (Role 5) in `docs/data_contract.md`, and extend `docs/synapse_setup_checklist.md` with the exact per-role Azure RBAC/Synapse access matrix.

**Tech Stack:** Markdown documentation, ADLS Gen2 (`adlslogisticsdepi19`), Azure Synapse (`synapse-logistics-depi19`), dbt Core (`dbt/models/staging/stg_daily_shipment_facts.sql`), T-SQL (`sql/synapse/`).

**Spec:** [2026-12-05-role4-master-plan.md](file:///d:/depi%20project/Logistics-Control-Tower/docs/superpowers/plans/2026-12-05-role4-master-plan.md) & [Role4_Status_Report.pdf](file:///d:/depi%20project/Logistics-Control-Tower/docs/Role4_Status_Report.pdf)

## Global Constraints

- **Cost & Pool Rule:** `lct_dw` remains **Paused** during Part 1 ($0 compute burn).
- **Parquet Requirement:** `gold/daily_shipment_facts` MUST be exported as **Parquet** (`COPY INTO` does not read JSON).
- **No Unverified Claims:** All schema columns in `docs/data_contract.md` must match `sql/synapse/02_dedicated_pool_load.sql`, `sql/synapse/01_serverless_views.sql`, and `dbt/models/staging/stg_daily_shipment_facts.sql` verbatim.

---

### Task 1: Create Canonical Cross-Team Data Contract (`docs/data_contract.md`)

**Files:**
- Create: `docs/data_contract.md`
- Reference: `simulator/generate.py:10-83`
- Reference: `sql/synapse/01_serverless_views.sql:17-42`
- Reference: `sql/synapse/02_dedicated_pool_load.sql:26-82`
- Reference: `dbt/models/staging/stg_daily_shipment_facts.sql:9-26`

**Interfaces:**
- Produces: Canonical contract for `stream/events/`, `stream/gps/`, `silver/shipment_status/`, `silver/last_ping/`, `silver/shipment_events/`, and `gold/daily_shipment_facts/*.parquet`.

- [ ] **Step 1: Verify exact column names in `sql/synapse/02_dedicated_pool_load.sql` and `dbt/models/staging/stg_daily_shipment_facts.sql`**
  Confirm the 16 columns of `raw.daily_shipment_facts` (`shipment_id`, `fact_date`, `carrier_id`, `origin_port_id`, `origin`, `destination`, `lane`, `pickup_time`, `promised_date`, `picked_up_at`, `at_port_at`, `customs_at`, `out_for_delivery_at`, `delivered_at`, `current_status`, `is_delivered`), plus `raw.carriers` (`carrier_id`, `name`) and `raw.ports` (`port_id`, `name`, `country`, `lat`, `lon`).
- [ ] **Step 2: Write `docs/data_contract.md`**
  Document all 4 team seams, exact ADLS Gen2 paths, file formats (Delta vs Parquet vs JSONL), deduplication keys (`event_id` / `shipment_id`), late-event rules (`s.event_time > t.event_time`, `s.ping_time > t.ping_time`), and KPI/exception definitions (`On-Time %`, `Port Dwell`, `Customs Time`, `Carrier Scorecards`, `Stuck > 48h`, `Silent > 6h`).
- [ ] **Step 3: Cross-check `docs/data_contract.md` against source files**
  Verify every path and column name matches `01_serverless_views.sql`, `02_dedicated_pool_load.sql`, and `stg_daily_shipment_facts.sql`.

---

### Task 2: Update Azure IAM & PR #2 Alignment Matrix (`docs/synapse_setup_checklist.md`)

**Files:**
- Modify: `docs/synapse_setup_checklist.md:38-48`

**Interfaces:**
- Produces: Actionable per-role IAM & Synapse Studio role assignment checklist for Roles 1–5 + PR #2 merge gate checklist.

- [ ] **Step 1: Read lines 38–48 of `docs/synapse_setup_checklist.md`**
  Confirm current wording of Section 2 (`Synapse Workspace & Team Permissions`).
- [ ] **Step 2: Edit `docs/synapse_setup_checklist.md` to add the 5-member IAM tracking table & PR #2 gate**
  Include Role 1 (Nourhan), Role 2 (Abdelrahman), Role 3, Role 4 (7efnawi - Done), Role 5, with columns for `ADLS Gen2 IAM (Storage Blob Data Contributor)` and `Synapse Studio Access Control (Synapse Administrator / SQL / Spark)`.
- [ ] **Step 3: Verify file formatting**
  Read back the edited section to ensure clean markdown rendering.

---

### Task 3: External Execution Handoff (Azure Portal IAM & GitHub PR #2)

**Files:**
- External: Azure Portal (`adlslogisticsdepi19` IAM + `synapse-logistics-depi19` Synapse Studio)
- External: GitHub PR #2 (`feature/spark-streaming`)

- [ ] **Step 1: Check if `az` CLI or `gh` CLI is available locally**
  Run `Get-Command az, gh -ErrorAction SilentlyContinue` (already checked: neither is installed in this environment).
- [ ] **Step 2: Report exact manual steps required from user/team**
  List the remaining Azure Portal IAM grants (requiring teammate emails) and PR #2 / Role 3 / Role 5 sign-offs as blocked on external input/portal access.
