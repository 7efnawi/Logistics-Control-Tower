# Logistics Control Tower (DEPI Project 19)

Real-time & analytical **Data Lakehouse** for end-to-end shipment visibility—combining **Streaming Operations** (live shipment status, ETA risk, and hourly SLA exceptions) with **Batch Management Analytics** (historical On-Time Delivery, Port Dwell, Customs Clearance, and Carrier Scorecards).

---

## 1. Architecture Overview (Batch + Streaming)

```mermaid
flowchart LR
    SIM["Simulator<br/>simulator/generate.py"] --> BRONZE["Bronze (JSONL)<br/>batch/ · stream/events/ · stream/gps/"]
    BRONZE --> STREAM["Spark Streaming (Role 2)<br/>silver/shipment_events · shipment_status · last_ping"]
    STREAM --> ETA["Spark Batch & ETA (Role 3)<br/>ETA · at_risk · gold/daily_shipment_facts (Parquet)"]
    BRONZE --> ETA

    STREAM --> SL["Synapse Serverless SQL (Role 4)<br/>lct_live views (01_serverless_views.sql)"]
    SL --> EXC["Hourly Exception Report (Role 5)<br/>sql/exception_report.sql (At Risk · Stuck · Silent)"]

    ETA --> DW["Synapse Dedicated Pool lct_dw (Role 4)<br/>02_dedicated_pool_load.sql"]
    DW --> DBT["dbt Core (Role 4)<br/>4 KPI Marts (DuckDB local / Synapse Azure)"]

    AF["Apache Airflow<br/>airflow/dags/"] -.-> STREAM
    AF -.-> ETA
    AF -.-> DBT
    AF -.-> EXC
```

For full seam contracts and schema specifications, see [docs/architecture.md](docs/architecture.md) and [docs/data_contract.md](docs/data_contract.md).

---

## 2. Repository Structure

```text
├── airflow/          # Airflow Docker Compose & DAGs (stream_supervisor, daily_batch, hourly_exceptions)
├── dbt/              # dbt Core project (staging, intermediate, 4 KPI marts, macros, tests)
├── docs/             # Architecture, Data Contract, Synapse setup checklist, role guides & plans
├── scripts/          # Environment check (check_env.py), local DuckDB loader, Synapse dbt runner
├── simulator/        # Synthetic logistics data generator (sample, backfill, stream modes)
├── spark/            # PySpark + Delta Streaming, ETA enrichment, Gold daily facts & unit tests
└── sql/
    ├── exception_report.sql   # Hourly SLA exceptions (At risk, Stuck > 48h, Silent > 6h)
    └── synapse/               # Synapse Serverless views & Dedicated SQL Pool load/validation scripts
```

---

## 3. Quickstart — Local Mode (`$0`, No Azure Needed)

Follow [ENVIRONMENT.md](ENVIRONMENT.md) (**Python `3.11.9`** + **Java `17`** for PySpark):

```powershell
# 1. Create & activate virtual environment
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python scripts/check_env.py

# 2. Generate 100-day backfill data locally
python simulator/generate.py --mode backfill --days 100 --shipments 600 --out data --seed 42

# 3. Load local DuckDB warehouse & run dbt Marts + tests ($0)
python scripts/load_local_sample.py
dbt build --project-dir dbt --profiles-dir dbt --target local

# 4. Run Spark & QA unit tests
pytest spark/tests -v
```

---

## 4. Quickstart — Azure Synapse Mode

See [docs/synapse_setup_checklist.md](docs/synapse_setup_checklist.md) for endpoints (`synapse-logistics-depi19`, `adlslogisticsdepi19`) and IAM setup.

> [!IMPORTANT]
> **Cost Control Rule:** Keep Dedicated SQL Pool `lct_dw` (`DW100c`) **Paused** at all times. Only `Resume` it for the Gold Parquet load + `dbt --target synapse` run or live demo, then **Pause** immediately afterward. Built-in Serverless SQL (`lct_live`) has `$0` idle cost.

1. **Serverless SQL (`Built-in` / `lct_live`):**
   - Run [sql/synapse/01_serverless_views.sql](sql/synapse/01_serverless_views.sql) and validate with [sql/synapse/01b_validate_serverless_views.sql](sql/synapse/01b_validate_serverless_views.sql).
   - Run [sql/exception_report.sql](sql/exception_report.sql) for live `At risk`, `Stuck > 48h`, and `Silent > 6h` exceptions.
2. **Dedicated SQL Pool (`lct_dw`):**
   - `Resume` `lct_dw` → run [sql/synapse/02_dedicated_pool_load.sql](sql/synapse/02_dedicated_pool_load.sql) & [sql/synapse/02b_validate_dedicated_pool_load.sql](sql/synapse/02b_validate_dedicated_pool_load.sql).
   - Run [scripts/run_synapse_dbt.ps1](scripts/run_synapse_dbt.ps1) (`dbt build --target synapse --exclude-resource-type unit_test`) → verify with [sql/synapse/03_validate_marts.sql](sql/synapse/03_validate_marts.sql) → **`Pause` `lct_dw` immediately**.

---

## 5. Team Roles

| Role | Owner | Focus Area |
|---|---|---|
| **Role 1** | Nourhan | Simulator (`simulator/generate.py`) & Airflow Orchestration (`airflow/dags/`) |
| **Role 2** | Abdelrahman | Spark Structured Streaming & Delta `MERGE` (`silver/` tables) |
| **Role 3** | Youssef (`7efnawi`) | Spark Batch, `ETA` / `at_risk` enrichment & `gold/` Parquet |
| **Role 4** | Youssef (`7efnawi`) & Menna | Azure Lakehouse, Synapse SQL (`lct_live`, `lct_dw`) & `dbt` KPI Marts |
| **Role 5** | Faiza | Data Contract, `sql/exception_report.sql`, QA Verification & Documentation |
