# Part 2: Synapse Serverless SQL Views Deployment & Validation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ensure Synapse Built-in Serverless SQL live views (`dbo.vw_shipment_status_live`, `dbo.vw_last_ping_live`, `dbo.vw_shipment_events_live`) are idempotently deployable and have an automated validation script ready to verify `silver/` Delta tables and unblock Role 5's `sql/exception_report.sql`.

**Architecture:** `sql/synapse/01_serverless_views.sql` defines 3 `OPENROWSET(..., FORMAT = 'DELTA')` views inside database `lct_live` on Synapse Built-in Serverless SQL (`$0` idle cost). `sql/synapse/01b_validate_serverless_views.sql` validates view existence, row counts, and Role 5's required exception columns (`status`, `event_time`, `ping_time`).

**Tech Stack:** Azure Synapse Built-in Serverless SQL (T-SQL), ADLS Gen2 (`adlslogisticsdepi19`), Delta Lake.

**Spec:** [2026-12-05-role4-master-plan.md](file:///d:/depi%20project/Logistics-Control-Tower/docs/superpowers/plans/2026-12-05-role4-master-plan.md) & [data_contract.md](file:///d:/depi%20project/Logistics-Control-Tower/docs/data_contract.md)

## Global Constraints

- **Cost Rule:** Built-in Serverless SQL has **$0 idle cost** (~$5/TB scanned, 10 MB min). Do NOT resume `lct_dw` for Part 2.
- **Path Consistency:** All `OPENROWSET` paths MUST match `docs/data_contract.md` (`silver/shipment_status/`, `silver/last_ping/`, `silver/shipment_events/`).

---

### Task 1: Create Serverless Views Validation Script (`sql/synapse/01b_validate_serverless_views.sql`)

**Files:**
- Create: `sql/synapse/01b_validate_serverless_views.sql`
- Reference: `sql/synapse/01_serverless_views.sql:14-42`
- Reference: `docs/data_contract.md:20-31`

**Interfaces:**
- Consumes: `lct_live.dbo.vw_shipment_status_live`, `lct_live.dbo.vw_last_ping_live`, `lct_live.dbo.vw_shipment_events_live`.
- Produces: Verification query results (view presence, row counts, sample rows, Role 5 exception seam dry-run).

- [ ] **Step 1: Write `sql/synapse/01b_validate_serverless_views.sql`**
  Include:
  1. Metadata check on `sys.views` for all 3 views.
  2. Row count & `TOP 5` check for each view.
  3. Role 5 seam dry-run checks:
     - Active shipments stuck > 48h (`status <> 'delivered'` and `DATEDIFF(HOUR, event_time, SYSUTCDATETIME()) > 48`)
     - Silent GPS > 6h (`DATEDIFF(HOUR, ping_time, SYSUTCDATETIME()) > 6`)
- [ ] **Step 2: Verify `01b_validate_serverless_views.sql` matches `01_serverless_views.sql` and `docs/data_contract.md`**
  Confirm database name (`lct_live`), view names (`dbo.vw_shipment_status_live`, `dbo.vw_last_ping_live`, `dbo.vw_shipment_events_live`), and column names (`shipment_id`, `status`, `event_time`, `ping_time`).

---

### Task 2: Local Consistency Check for Serverless SQL Scripts

**Files:**
- Check: `sql/synapse/01_serverless_views.sql`
- Check: `sql/synapse/01b_validate_serverless_views.sql`

- [ ] **Step 1: Verify ADLS URLs & view names across both SQL files**
  Run a quick PowerShell/ripgrep check confirming all 3 `silver/` paths in `01_serverless_views.sql` match `docs/data_contract.md`, and all 3 view names in `01b_validate_serverless_views.sql` match `01_serverless_views.sql`.

---

### Task 3: Live Execution on Azure Synapse Built-in Serverless SQL (External / Blocker-Gated)

**Files:**
- External: Synapse Studio (`synapse-logistics-depi19`) → `Built-in` Serverless SQL Pool

**Trigger / Blocker:** Role 2 must first populate Delta tables at:
- `https://adlslogisticsdepi19.dfs.core.windows.net/silver/shipment_status/`
- `https://adlslogisticsdepi19.dfs.core.windows.net/silver/last_ping/`
- `https://adlslogisticsdepi19.dfs.core.windows.net/silver/shipment_events/`

- [ ] **Step 1: Create `lct_live` database (first time only, in `master`)**
  Run `IF DB_ID('lct_live') IS NULL CREATE DATABASE lct_live;` on `Built-in` Serverless SQL.
- [ ] **Step 2: Deploy views**
  Execute `sql/synapse/01_serverless_views.sql` in Synapse Studio on `Built-in`.
- [ ] **Step 3: Run validation**
  Execute `sql/synapse/01b_validate_serverless_views.sql` and confirm all 3 views return rows without errors, then notify Role 5 to run `sql/exception_report.sql`.
