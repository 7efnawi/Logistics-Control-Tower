# Logistics Control Tower — Role 3 (Spark Batch & ETA) Master Plan

> **For agentic workers:** This is the **master roadmap** breaking down **Role 3 (Spark Batch & ETA)** into independent, testable sub-projects. Do **not** execute tasks directly from this file; when starting any part below, first write its dedicated bite-sized implementation plan in `docs/plans/YYYY-MM-DD-role3-partN-<name>.md` using the `writing-plans` skill, then execute it task-by-task.

**Goal:** Build the PySpark Batch & ETA pipeline (`spark/daily_facts.py` and supporting modules) that enriches active shipments with `ETA` and `at_risk`, and materializes `gold/daily_shipment_facts/*.parquet` (plus dimension Parquet files) locally ($0) first and on Azure Synapse Spark Pool (`spark01`) at the end.

**Architecture:** Read master data (`bronze/batch/{carriers,ports,shipments}.json`) and Silver Delta tables (`silver/{shipment_status,last_ping,shipment_events}`), compute lane-level carrier speeds & Haversine remaining distance to produce `ETA` / `at_risk`, and pivot milestones into a 16-column `gold/daily_shipment_facts` **Parquet** table consumed by Role 4 (`lct_dw` + `dbt`).

**Tech Stack:** PySpark `3.5.1`, Delta Lake `3.2.0`, Python `3.11.9`, Java `17`, `pytest==8.3.4`, ADLS Gen2 (`adlslogisticsdepi19`), Azure Synapse Spark Pool (`spark01`, auto-pause).

**Source Spec:** [architecture.md](../architecture.md) & [data_contract.md](../data_contract.md)

## Global Constraints

- **Local-First ($0 Dev):** Build and test all 4 local parts using `data/` (JSONL + local Delta + local Parquet) with `pytest` and `dbt --target local` before touching Azure `spark01`.
- **Parquet Only for Gold:** `gold/daily_shipment_facts/*.parquet`, `gold/dim_carriers/*.parquet`, and `gold/dim_ports/*.parquet` MUST be exported as **Parquet** (`COPY INTO` in Synapse Dedicated SQL Pool does not read JSON).
- **Exact 16-Column Contract:** `gold/daily_shipment_facts` MUST match the exact 16 columns, types, and nullability defined in [data_contract.md](../data_contract.md#31-golddaily_shipment_factsparquet--rawdailY_shipment_facts-16-columns).
- **Runtime Standard:** Python `3.11.9`, `pyspark==3.5.1`, `delta-spark==3.2.0` (`requirements.txt`).
- **Late-Event Safety:** ETA enrichment updates to `silver/shipment_status` MUST NOT overwrite newer `status` or `event_time` written by Role 2's streaming job.

---

## Work Breakdown (Sub-Projects / Phases)

### Part 1: Spark Session Factory, Schemas & Local/ADLS IO (`spark/common.py`)
- **Objective:** Create a reusable Spark + Delta session builder and typed readers/writers that work identically on local `data/` and Azure `abfss://...@adlslogisticsdepi19.dfs.core.windows.net/`.
- **Deliverables:**
  - `spark/common.py`: `build_spark_session()`, explicit `StructType` schemas for `carriers`, `ports`, `shipments`, `shipment_events`, `shipment_status`, `last_ping`, and path helpers (`--env local|azure`).
  - `tests/spark/test_common.py`: `pytest` verifying session creation, Delta read/write, and schema enforcement.
- **Dedicated Plan (when starting Part 1):** `docs/plans/YYYY-MM-DD-role3-part1-spark-io-and-schemas.md`

### Part 2: ETA & `at_risk` Enrichment Engine (`spark/eta_enrichment.py`)
- **Objective:** Calculate `ETA` and `at_risk` (`ETA > promised_date`) for active shipments using historical carrier lane speeds, current GPS (`last_ping` `lat/lon`), and destination coordinates (`dest_lat/dest_lon`).
- **Deliverables:**
  - `spark/eta_enrichment.py`: Haversine remaining-distance calculation, historical carrier speed per `(carrier_id, lane)` with fallback to carrier baseline speed, `ETA` & `at_risk` computation, and safe Delta `MERGE` into `silver/shipment_status` (updating only `ETA` / `at_risk` without regressing `status` or `event_time`).
  - `tests/spark/test_eta_enrichment.py`: `pytest` covering Haversine math, speed fallback, `at_risk` boundary (`ETA > promised_date`), and delivered-shipment handling.
- **Dedicated Plan (when starting Part 2):** `docs/plans/YYYY-MM-DD-role3-part2-eta-and-at-risk.md`

### Part 3: Daily Shipment Facts & Dimension Parquet Builder (`spark/daily_facts.py`)
- **Objective:** Build the 16-column `gold/daily_shipment_facts/*.parquet` table (1 row per `shipment_id`, earliest `event_time` per milestone) plus `gold/dim_carriers/*.parquet` and `gold/dim_ports/*.parquet`.
- **Deliverables:**
  - `spark/daily_facts.py`: CLI entrypoint (`--bronze`, `--silver`, `--gold`, `--env local|azure`) producing `gold/daily_shipment_facts/*.parquet`, `gold/dim_carriers/*.parquet`, and `gold/dim_ports/*.parquet`.
  - `tests/spark/test_daily_facts.py`: `pytest` verifying 1 row per `shipment_id`, exact 16-column schema, `is_delivered` domain (`0|1`), and Parquet readability.
- **Dedicated Plan (when starting Part 3):** `docs/plans/YYYY-MM-DD-role3-part3-daily-facts-parquet.md`

### Part 4: Airflow `daily_dag.py` Wiring & Local E2E Verification ($0)
- **Objective:** Wire `build_daily_facts` in `airflow/dags/daily_dag.py` and verify the full local pipeline (`simulator/generate.py` → `spark/daily_facts.py` → `gold/*.parquet` → `dbt build --target local`).
- **Deliverables:**
  - Update `build_daily_facts` in `airflow/dags/daily_dag.py` to invoke `spark/daily_facts.py`.
  - Local E2E verification script/test confirming `gold/daily_shipment_facts` Parquet loads cleanly into `dbt` with all tests passing.
- **Dedicated Plan (when starting Part 4):** `docs/plans/YYYY-MM-DD-role3-part4-airflow-and-local-e2e.md`

### Part 5: Azure Synapse Spark Pool (`spark01`) Execution & Gold Handoff
- **Objective:** Run `spark/daily_facts.py` and ETA enrichment on `spark01` against `adlslogisticsdepi19`, verify Parquet outputs in `gold/`, and confirm `spark01` auto-pauses.
- **Trigger / Blocker:** Parts 1–4 verified locally + Role 2 `silver/` Delta tables populated on `adlslogisticsdepi19`.
- **Deliverables:**
  - Validated `gold/daily_shipment_facts/*.parquet`, `gold/dim_carriers/*.parquet`, `gold/dim_ports/*.parquet` on `adlslogisticsdepi19` ready for Role 4's `02_dedicated_pool_load.sql`.
- **Dedicated Plan (when starting Part 5):** `docs/plans/YYYY-MM-DD-role3-part5-azure-spark-run.md`

---

## Execution Order & Dependency Flow

```text
[Part 1: Spark Session & IO] ──► [Part 2: ETA & at_risk Enrichment]
                                          │
                                          ▼
                               [Part 3: Daily Facts & Dim Parquet]
                                          │
                                          ▼
                               [Part 4: Airflow & Local E2E ($0)]
                                          │
                                          ▼
                               [Part 5: Azure spark01 Execution] ──► (Unblocks Role 4 lct_dw Load)
```
