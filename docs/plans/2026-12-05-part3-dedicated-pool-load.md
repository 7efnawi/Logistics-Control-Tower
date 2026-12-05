# Part 3: Staging Schema Sync & Dedicated SQL Pool Load (`lct_dw`) Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ensure `dbt` staging and `lct_dw` Dedicated SQL Pool (`raw` schema) stay aligned with Role 3's `gold/daily_shipment_facts` Parquet schema, and provide an idempotent post-load validation script (`02b_validate_dedicated_pool_load.sql`) so `lct_dw` can be resumed, loaded, verified, and paused immediately.

**Architecture:** `sql/synapse/02_dedicated_pool_load.sql` loads `gold/daily_shipment_facts/*.parquet` via `COPY INTO` into `raw.daily_shipment_facts_stg`, then swaps into `raw.daily_shipment_facts` (`HASH(shipment_id)`, `CLUSTERED COLUMNSTORE INDEX`) inside an explicit transaction. `sql/synapse/02b_validate_dedicated_pool_load.sql` verifies table presence, staging cleanup, row counts, `shipment_id` uniqueness, key NULLs, and dimension referential integrity.

**Tech Stack:** Azure Synapse Dedicated SQL Pool (`lct_dw`, DW100c, T-SQL), ADLS Gen2 (`adlslogisticsdepi19`), Parquet, dbt Core.

**Spec:** [2026-12-05-role4-master-plan.md](./2026-12-05-role4-master-plan.md) & [data_contract.md](../data_contract.md)

## Global Constraints

- **Dedicated Pool Pause Rule:** `lct_dw` MUST remain **Paused** at all times except during the active load + validation window, then **Paused immediately** afterward.
- **Parquet Requirement:** `gold/daily_shipment_facts` (and `gold/dim_carriers`, `gold/dim_ports`) MUST be exported as **Parquet** (`COPY INTO` does not read JSON).
- **Local Verification ($0):** Any schema mapping update in `stg_daily_shipment_facts.sql` MUST be verified locally with `dbt build --target local` (64/64 passing) before resuming `lct_dw`.

---

### Task 1: Create Dedicated Pool Post-Load Validation Script (`sql/synapse/02b_validate_dedicated_pool_load.sql`)

**Files:**
- Create: `sql/synapse/02b_validate_dedicated_pool_load.sql`
- Reference: `sql/synapse/02_dedicated_pool_load.sql:17-149`
- Reference: `dbt/models/staging/_sources.yml:10-47`

**Interfaces:**
- Consumes: `raw.carriers`, `raw.ports`, `raw.daily_shipment_facts` in `lct_dw`.
- Produces: Verification result sets (table presence, row counts, uniqueness, NULL checks, referential integrity, date coverage).

- [ ] **Step 1: Write `sql/synapse/02b_validate_dedicated_pool_load.sql`**
  Verify:
  1. `raw` schema and `raw.carriers`, `raw.ports`, `raw.daily_shipment_facts` exist, and `raw.daily_shipment_facts_stg` does NOT exist.
  2. Row counts for all 3 `raw.*` tables.
  3. `shipment_id` uniqueness (`total_rows = distinct_shipments`), NULLs on required keys (`shipment_id`, `fact_date`, `carrier_id`, `origin_port_id`, `is_delivered`), and `is_delivered IN (0, 1)`.
  4. Referential integrity: orphan `carrier_id` or `origin_port_id` counts = `0` (when `raw.carriers` / `raw.ports` are populated).
  5. Date coverage (`MIN(fact_date)`, `MAX(fact_date)`).
- [ ] **Step 2: Verify column & table names against `02_dedicated_pool_load.sql` and `_sources.yml`**
  Confirm every column name matches `02_dedicated_pool_load.sql` verbatim.

---

### Task 2: Local Schema Alignment Check (`02_dedicated_pool_load.sql` ↔ `stg_daily_shipment_facts.sql`)

**Files:**
- Check: `sql/synapse/02_dedicated_pool_load.sql:58-77`
- Check: `dbt/models/staging/stg_daily_shipment_facts.sql:9-26`

- [ ] **Step 1: Confirm 1:1 column parity across DDL and dbt staging**
  Run a quick check verifying all 16 columns in `raw.daily_shipment_facts` appear in `stg_daily_shipment_facts.sql`.

---

### Task 3: Live Execution on `lct_dw` (External / Blocker-Gated on Role 3 Gold Parquet)

**Files:**
- External: Synapse Studio (`synapse-logistics-depi19`) → Dedicated SQL Pool `lct_dw`

**Trigger / Blocker:** Role 3 confirms final `gold/daily_shipment_facts` schema and exports Parquet files to:
- `https://adlslogisticsdepi19.dfs.core.windows.net/gold/daily_shipment_facts/*.parquet`

- [ ] **Step 1: Sync schema if Role 3 renamed any column**
  If Role 3 changed any column name, update `dbt/models/staging/stg_daily_shipment_facts.sql` and `sql/synapse/02_dedicated_pool_load.sql`, then run `dbt build --target local` (must pass 64/64).
- [ ] **Step 2: Resume `lct_dw` (`DW100c`)**
  In Synapse Studio (`Manage -> SQL pools`), click **Resume** on `lct_dw` and wait until `Online`.
- [ ] **Step 3: Load Parquet & Validate**
  Execute `sql/synapse/02_dedicated_pool_load.sql`, then `sql/synapse/02b_validate_dedicated_pool_load.sql`. Confirm `0` orphan/NULL/duplicate errors.
- [ ] **Step 4: Pause `lct_dw` immediately (unless proceeding directly to Part 4)**
  In Synapse Studio (`Manage -> SQL pools`), click **Pause** on `lct_dw` to stop compute billing.
