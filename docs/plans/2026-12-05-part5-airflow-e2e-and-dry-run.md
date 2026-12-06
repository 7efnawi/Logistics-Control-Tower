# Part 5: Airflow Integration, Cost Audit & End-to-End Dry-Run Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Wire Role 4's warehouse load and `dbt` execution into `airflow/dags/daily_dag.py` with a safe `dbt_target` switch (`local` default for `$0` dev/dry-run; `synapse` for final cloud run), and establish the Cost Audit + Days 19–21 End-to-End Dry-Run & Demo checklist.

**Architecture:** `airflow/dags/daily_dag.py` uses the Airflow Variable `dbt_target` (default `local`) to route `load_facts_to_dedicated_pool`, `dbt_run`, and `dbt_test` to either the local DuckDB warehouse (`scripts/load_local_sample.py` + `dbt --target local`) or Azure Synapse (`02_dedicated_pool_load.sql` + `dbt --target synapse --exclude-resource-type unit_test`).

**Tech Stack:** Apache Airflow, dbt Core (`dbt-duckdb` / `dbt-synapse`), Azure Synapse Analytics (`lct_dw`, `spark01`, `Built-in`), Python 3.11.9.

**Spec:** [2026-12-05-role4-master-plan.md](./2026-12-05-role4-master-plan.md) & [Role4_Status_Report.pdf](../Role4_Status_Report.pdf)

## Global Constraints

- **Default `$0` Target:** Airflow Variable `dbt_target` MUST default to `local` so scheduled or accidental local DAG runs never incur Azure compute cost.
- **Dedicated Pool Pause Rule:** `lct_dw` MUST remain **Paused** except during the final Azure Dry-run (Days 19–20) and Demo (Day 21), and **Paused immediately** after each run.
- **Role Ownership:** Do not overwrite Role 1 (`refresh_master_data`) or Role 3 (`build_daily_facts`) task placeholders in `daily_dag.py`.

---

### Task 1: Wire Role 4 Tasks in `airflow/dags/daily_dag.py`

**Files:**
- Modify: `airflow/dags/daily_dag.py:28-47`

**Interfaces:**
- Consumes: Airflow Variable `dbt_target` (`local` | `synapse`), `/opt/airflow/dbt`, `/opt/airflow/scripts/load_local_sample.py`.
- Produces: Executable `load_facts_to_dedicated_pool`, `dbt_run`, and `dbt_test` tasks inside `daily_batch` DAG.

- [ ] **Step 1: Update `airflow/docker-compose.yaml` and `airflow/dags/daily_dag.py`**
  - Mount `../scripts:/opt/airflow/scripts` in `airflow/docker-compose.yaml`.
  - Pin `DUCKDB_PATH=/opt/airflow/data/local_warehouse.duckdb` on all 3 Role 4 tasks so `load_local_sample.py` and `dbt` share the same DuckDB file.
  - Strictly validate `dbt_target` (`local` or `synapse`) and require `synapse_load_confirmed=true` before `dbt_run` proceeds on `synapse`.
  - Note: Airflow worker containers require `dbt-duckdb` (or `dbt-synapse`) installed (e.g., via `_PIP_ADDITIONAL_REQUIREMENTS` or custom image) to execute `dbt_run` / `dbt_test`.
- [ ] **Step 2: Verify Python syntax**
  Run `python -m py_compile airflow/dags/daily_dag.py` and confirm exit code `0`.

---

### Task 2: Final Cloud Dry-Run (Days 19–20) & Demo (Day 21) Runbook (External / Final Phase)

**Files:**
- External: Azure Portal (`rg-logistics-control-tower`), Synapse Studio (`synapse-logistics-depi19`), Airflow UI (`daily_batch` DAG)

**Trigger / Blocker:** Parts 1–4 verified and Role 1/2/3/5 pipelines integrated.

- [ ] **Step 1: Pre-Dry-Run Cost Audit**
  Confirm `lct_dw` is `Paused`, `spark01` has `auto-pause` enabled, and Azure for Students credit balance is sufficient for Dry-run + Demo.
- [ ] **Step 2: End-to-End Dry-Run (Days 19–20)**
  1. Verify Role 1 Simulator + Role 2 Spark Streaming → `silver/` Delta → Role 4 Serverless Views (`01_serverless_views.sql` + `01b_validate_serverless_views.sql`) → Role 5 `sql/exception_report.sql`.
  2. Resume `lct_dw`, run Role 3 Gold Parquet export + `02_dedicated_pool_load.sql` + `02b_validate_dedicated_pool_load.sql`, run `scripts/run_synapse_dbt.ps1` + `03_validate_marts.sql`.
  3. **Pause `lct_dw` immediately** after Dry-run verification.
- [ ] **Step 3: Final Delivery & Live Demo (Day 21)**
  Resume `lct_dw` only for the live demo window, showcase Serverless live views + Dedicated Pool Marts + `dbt docs`, then **Pause `lct_dw`** at the end of the demo.
