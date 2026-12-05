# Logistics Control Tower — Role 4 (Synapse + dbt) Master Plan

> **For agentic workers:** This is the **master roadmap** breaking down the remaining Role 4 (Synapse + dbt) & Team Lead work into independent, testable sub-projects. Do **not** execute tasks directly from this file; when starting any part below, first write its dedicated bite-sized implementation plan in `docs/superpowers/plans/YYYY-MM-DD-<part-name>.md` using the `writing-plans` skill, then execute it task-by-task.

**Goal:** Take the Logistics Control Tower Role 4 analytics layer from locally verified (`DuckDB`, $0, 63/63 tests passing) to full end-to-end production on Azure Synapse Analytics (`Serverless SQL` + `lct_dw` Dedicated SQL Pool) orchestrated by Airflow, ready for Dry-run (Days 19–20) and Final Delivery (Day 21).

**Architecture:** Real-time events land in ADLS Gen2 (`adlslogisticsdepi19`) `bronze/` and `silver/` (Delta), exposed live via Synapse Built-in Serverless SQL views (`01_serverless_views.sql`). Daily batch facts land in `gold/daily_shipment_facts` (Parquet), are loaded into `lct_dw` (`raw` schema) via `COPY INTO` (`02_dedicated_pool_load.sql`), and transformed by `dbt` into 4 KPI marts (`mart_on_time_delivery`, `mart_port_dwell_time`, `mart_customs_time`, `mart_carrier_scorecards`).

**Tech Stack:** Azure Synapse Analytics (Serverless SQL + Dedicated SQL Pool `lct_dw` DW100c), ADLS Gen2 (`adlslogisticsdepi19`), dbt Core (`dbt-duckdb` local / `dbt-synapse` Azure), Apache Airflow, Python 3.11.9.

**Source Spec:** [Role4_Status_Report.pdf](file:///d:/depi%20project/Logistics-Control-Tower/docs/Role4_Status_Report.pdf) & [architecture.md](file:///d:/depi%20project/Logistics-Control-Tower/docs/architecture.md)

## Global Constraints

- **Cost & Pool Rule ($0 Local Dev):** All local development and testing MUST use `dbt --target local` (DuckDB, $0 cost).
- **Dedicated Pool Pause Rule:** `lct_dw` (DW100c) MUST remain **Paused** at all times, resumed only for final load/integration testing or live demo, and **Paused immediately** afterward.
- **Parquet Requirement:** `gold/daily_shipment_facts` MUST be exported in **Parquet** format (`COPY INTO` in Dedicated SQL Pool does not read JSON).
- **Python Runtime:** Team-wide Python version is `3.11.9` (`.python-version`, `scripts/check_env.py`).
- **Branch Protection:** `main` is protected by GitHub Ruleset (`id: 28378185`); only admin merges via PRs with `.github/CODEOWNERS`.

---

## Current Baseline (Already Completed on `main`)

- [x] Azure Lakehouse & Synapse provisioned (`rg-logistics-control-tower`, `adlslogisticsdepi19`, `synapse-logistics-depi19`, `spark01`, `lct_dw` paused).
- [x] Repo & environment standardized (`Python 3.11.9`, `requirements.txt`, `scripts/check_env.py`, `ENVIRONMENT.md`, `docs/architecture.md`, `CODEOWNERS`).
- [x] Full `dbt` layer (`staging`, `intermediate`, 4 KPI `marts`, `time_metrics` macros) passing 63/63 local tests on `DuckDB`.
- [x] Synapse SQL scripts created (`sql/synapse/01_serverless_views.sql`, `sql/synapse/02_dedicated_pool_load.sql`).
- [x] PR #3 (`feat/role4-dbt-marts-and-synapse-sql`) merged into `main` (`1a94c55`).

---

## Work Breakdown (Sub-Projects / Phases)

### Part 1: Azure IAM, Team Alignment & Data Contract Lock (Week 2 — Pre-integration)
- **Objective:** Unblock all teammates on Azure permissions and lock schemas/paths before cloud execution.
- **Dependencies:**
  - Role 1 (Nourhan) & Role 2 (Abdelrahman): unify stream path (`stream` vs `stream/events`, `bronze/status_events`) + adopt `event_id` & `location`.
  - Role 2: resolve PR #2 (`feature/spark-streaming`) review notes (`dropDuplicates(["event_id"])`, `PYSPARK_PYTHON`) and merge to `main`.
  - Role 3: confirm final `gold/daily_shipment_facts` columns and Parquet output format.
  - Role 5: finalize Data Contract & KPI definitions.
- **Role 4 Deliverables:**
  - Verify/add missing team emails on Azure IAM (`Storage Blob Data Contributor` + Synapse Workspace permissions).
  - Lock final column contract in `dbt/models/staging/_sources.yml` and `docs/architecture.md`.
- **Dedicated Plan (when starting Part 1):** `docs/superpowers/plans/YYYY-MM-DD-part1-iam-and-contract-alignment.md`

### Part 2: Synapse Serverless SQL Views Deployment & Live Validation (Week 2 — Silver Ready)
- **Objective:** Deploy and validate live operational views on Synapse Built-in Serverless SQL once Role 2 writes real Delta tables.
- **Trigger / Blocker:** Role 2 populates `adlslogisticsdepi19/silver/shipment_status` and `silver/last_ping` (Delta).
- **Role 4 Deliverables:**
  - Execute and verify `sql/synapse/01_serverless_views.sql` (`vw_shipment_events_live`, `vw_shipment_status_live`, `vw_last_ping_live`).
  - Verify queryability for Role 5's `sql/exception_report.sql`.
- **Dedicated Plan (when starting Part 2):** `docs/superpowers/plans/YYYY-MM-DD-part2-serverless-views-validation.md`

### Part 3: Staging Schema Sync & Dedicated SQL Pool Load (`lct_dw`) (Week 2 — Gold Ready)
- **Objective:** Align dbt staging with Role 3's final Parquet schema and load real Gold Parquet into `lct_dw`.
- **Trigger / Blocker:** Role 3 exports real `gold/daily_shipment_facts` as **Parquet**.
- **Role 4 Deliverables:**
  - Update column mappings in `dbt/models/staging/stg_daily_shipment_facts.sql` (and `sql/synapse/02_dedicated_pool_load.sql` if needed).
  - Re-verify locally with `dbt build --target local`.
  - Temporarily **Resume** `lct_dw`, run `sql/synapse/02_dedicated_pool_load.sql` (`COPY INTO` + transactional swap into `raw.daily_shipment_facts`), verify row counts/distributions, then **Pause** `lct_dw`.
- **Dedicated Plan (when starting Part 3):** `docs/superpowers/plans/YYYY-MM-DD-part3-dedicated-pool-load.md`

### Part 4: Azure `dbt` Production Build & Documentation (Week 2–3)
- **Objective:** Run `dbt` marts against `lct_dw` on Azure and generate official project documentation.
- **Trigger / Blocker:** Part 3 completed (`raw.daily_shipment_facts` populated in `lct_dw`).
- **Role 4 Deliverables:**
  - Temporarily **Resume** `lct_dw`.
  - Run `dbt build --target synapse --exclude-resource-type unit_test`.
  - Validate the 4 Mart tables (`mart_on_time_delivery`, `mart_port_dwell_time`, `mart_customs_time`, `mart_carrier_scorecards`) on Azure, then **Pause `lct_dw` immediately**.
  - Generate and verify `dbt docs generate`.
- **Dedicated Plan (when starting Part 4):** `docs/superpowers/plans/YYYY-MM-DD-part4-azure-dbt-build-and-docs.md`

### Part 5: Airflow Integration, Cost Audit & End-to-End Dry-Run (Week 3 — Days 19–21)
- **Objective:** Wire the Synapse load + dbt build into Airflow (`airflow/dags/daily_dag.py`) with Role 1, audit Azure costs, and pass Dry-run (Days 19–20) and Final Delivery (Day 21).
- **Trigger / Blocker:** Part 4 passing on Azure + Role 1 ready for DAG wiring.
- **Role 4 Deliverables:**
  - Wire/verify `load_facts_to_dedicated_pool` + `dbt` task in `airflow/dags/daily_dag.py` (including safe resume/pause or cost-controlled window).
  - Audit Azure Synapse & ADLS Gen2 credit consumption.
  - Execute full End-to-End Dry-run (Days 19–20) and verify `lct_dw` is **Paused** after each run and ready for Day 21 Demo.
- **Dedicated Plan (when starting Part 5):** `docs/superpowers/plans/YYYY-MM-DD-part5-airflow-e2e-and-dry-run.md`

---

## Execution Order & Dependency Flow

```text
[Part 1: IAM & Contract Lock]
        ├──► (Role 2 writes silver/ Delta) ──► [Part 2: Serverless Views Validation] ──► (Unblocks Role 5 exception_report.sql)
        └──► (Role 3 writes gold/ Parquet) ──► [Part 3: Staging Sync & lct_dw Load]
                                                        │
                                                        ▼
                                               [Part 4: Azure dbt Build & Docs]
                                                        │
                                                        ▼
                                               [Part 5: Airflow E2E & Dry-Run (Days 19-21)]
```
