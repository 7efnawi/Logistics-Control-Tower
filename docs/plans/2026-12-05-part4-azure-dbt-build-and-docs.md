# Part 4: Azure `dbt` Production Build & Documentation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prepare and execute the `dbt` production build (`--target synapse --exclude-resource-type unit_test`) on `lct_dw`, validate the 4 KPI Marts in `marts.*`, generate official `dbt docs`, and ensure `lct_dw` is paused immediately afterward.

**Architecture:** `scripts/run_synapse_dbt.ps1` orchestrates `dbt debug`, `dbt build --target synapse --exclude-resource-type unit_test`, and `dbt docs generate` using environment variables from `dbt/profiles.yml.example`, while `sql/synapse/03_validate_marts.sql` verifies the 4 resulting Mart tables on `lct_dw` before pausing the pool.

**Tech Stack:** dbt Core (`dbt-synapse`), Azure Synapse Dedicated SQL Pool (`lct_dw`, DW100c, T-SQL), PowerShell.

**Spec:** [2026-12-05-role4-master-plan.md](./2026-12-05-role4-master-plan.md) & [data_contract.md](../data_contract.md)

## Global Constraints

- **Dedicated Pool Pause Rule:** `lct_dw` MUST remain **Paused** until final Azure execution, and MUST be **Paused immediately** after `dbt build` and `03_validate_marts.sql` complete.
- **Unit Test Exclusion on Synapse:** Run `dbt build --target synapse --exclude-resource-type unit_test` (dbt unit tests run locally on DuckDB; Synapse runs schema/singular data tests).
- **No Committed Credentials:** `dbt/profiles.yml` and `SYNAPSE_*` environment variables are NEVER committed.

---

### Task 1: Create Synapse Marts Validation Script (`sql/synapse/03_validate_marts.sql`)

**Files:**
- Create: `sql/synapse/03_validate_marts.sql`
- Reference: `dbt/models/marts/_marts__models.yml:3-84`

**Interfaces:**
- Consumes: `marts.mart_on_time_delivery`, `marts.mart_port_dwell_time`, `marts.mart_customs_time`, `marts.mart_carrier_scorecards`.
- Produces: Row count, KPI bounds, and >= 3-month scorecard history verification in `lct_dw`.

- [ ] **Step 1: Write `sql/synapse/03_validate_marts.sql`**
  Verify all 4 Mart tables exist in `marts` schema, are non-empty, `on_time_delivery_pct` is in `[0, 100]`, and `mart_carrier_scorecards` covers `>= 3` distinct months.

---

### Task 2: Create Safe Synapse dbt Runner (`scripts/run_synapse_dbt.ps1`)

**Files:**
- Create: `scripts/run_synapse_dbt.ps1`
- Reference: `dbt/profiles.yml.example:1-24`
- Reference: `docs/synapse_setup_checklist.md:59-72`

**Interfaces:**
- Consumes: Environment variables `SYNAPSE_SERVER`, `SYNAPSE_DB`, `SYNAPSE_USER`, `SYNAPSE_PASSWORD`.
- Produces: `dbt` Synapse build & `dbt docs` artifacts (`dbt/target/manifest.json`, `catalog.json`, `index.html`).

- [ ] **Step 1: Write `scripts/run_synapse_dbt.ps1`**
  Validate env vars, ensure `dbt/profiles.yml` exists (copy from `profiles.yml.example` if missing), run `dbt debug`, `dbt build --target synapse --exclude-resource-type unit_test`, `dbt docs generate --target synapse`, and print a `try / finally` reminder to **Pause `lct_dw`**.

---

### Task 3: Live Execution on Azure `lct_dw` (Final Cloud Phase)

**Files:**
- External: Synapse Studio (`synapse-logistics-depi19`) → Dedicated SQL Pool `lct_dw`

**Trigger / Blocker:** Part 3 completed (`raw.daily_shipment_facts` populated in `lct_dw`).

- [ ] **Step 1: Resume `lct_dw` (`DW100c`)**
  Wait until `lct_dw` status is `Online`.
- [ ] **Step 2: Run `scripts/run_synapse_dbt.ps1`**
  Confirm `dbt build --target synapse --exclude-resource-type unit_test` passes with 0 errors and `dbt docs generate` completes.
- [ ] **Step 3: Validate Marts & Pause `lct_dw` immediately**
  Run `sql/synapse/03_validate_marts.sql` in Synapse Studio, then click **Pause** on `lct_dw`.
