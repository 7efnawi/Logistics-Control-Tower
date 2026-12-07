<div align="center">

# Logistics Control Tower

**DEPI Graduation Project 19 — End-to-End Lambda Data Lakehouse for Shipment Visibility, ETA Risk & SLA Governance**

[![Python 3.11.9](https://img.shields.io/badge/Python-3.11.9-3776AB?logo=python&logoColor=white)](ENVIRONMENT.md)
[![Java 17](https://img.shields.io/badge/Java-17_LTS-ED8B00?logo=openjdk&logoColor=white)](ENVIRONMENT.md)
[![PySpark 3.5.1](https://img.shields.io/badge/PySpark-3.5.1-E25A1C?logo=apachespark&logoColor=white)](spark/)
[![Delta Lake 3.2.0](https://img.shields.io/badge/Delta_Lake-3.2.0-00ADD8)](spark/)
[![dbt Core 1.12.7](https://img.shields.io/badge/dbt_Core-1.12.7-FF694B?logo=dbt&logoColor=white)](dbt/)
[![DuckDB Local $0](https://img.shields.io/badge/Local_Dev-DuckDB_%240-FFF000?logo=duckdb&logoColor=black)](scripts/load_local_sample.py)
[![Azure Synapse](https://img.shields.io/badge/Cloud-Azure_Synapse-0078D4?logo=microsoftazure&logoColor=white)](docs/synapse_setup_checklist.md)
[![Airflow](https://img.shields.io/badge/Orchestration-Apache_Airflow-017CEE?logo=apacheairflow&logoColor=white)](airflow/)

*Real-time operational tracking (`Alexandria`, `Damietta`, `Port Said` → `Cairo`, `Giza`, `Mansoura`, `Tanta`, `Asyut`) paired with batch analytical KPI marts — built local-first at `$0` and cloud-ready on Azure Synapse.*

[Architecture](#1-lambda-architecture--data-flow) · [SLA & Late-Event Guards](#2-streaming-guarantees--sla-exception-rules) · [Local Quickstart ($0)](#4-quickstart--local-mode-0-no-azure) · [Azure Synapse](#5-quickstart--azure-synapse-mode) · [Benchmarks](#6-verified-quality--risk-model-benchmarks) · [Team](#8-team-roles--documentation)

</div>

---

## Executive Summary

Logistics operations across Egyptian ports often suffer from delayed status updates, out-of-order telemetry, silent GPS trackers, and fragmented batch vs. live reporting. **Logistics Control Tower** solves this with a unified **Lambda + Medallion Lakehouse**:

| Capability | Speed Layer (Operations) | Batch Layer (Management Analytics) |
|---|---|---|
| **Ingestion** | Atomic JSONL (`bronze/stream/events/`, `bronze/stream/gps/`) | Full/incremental JSONL (`bronze/batch/`) |
| **Processing** | PySpark Structured Streaming + Delta `MERGE` (`stream_job.py`, `gps_job.py`) | PySpark Batch (`eta_job.py`, `daily_facts.py`, `risk_eval.py`) |
| **Storage** | Delta Lake (`silver/shipment_events`, `shipment_status`, `last_ping`) | Parquet (`gold/daily_shipment_facts`, `dim_carriers`, `dim_ports`) |
| **Serving** | Synapse Serverless SQL (`lct_live` views) | Synapse Dedicated Pool (`lct_dw` `DW100c`) / Local DuckDB (`$0`) |
| **Output** | Hourly SLA Exceptions (`At Risk`, `Stuck > 48h`, `Silent > 6h`) + SMTP Alerts | 4 dbt KPI Marts (`On-Time %`, `Port Dwell`, `Customs`, `Scorecards`) |

---

## Demo Video

https://github.com/user-attachments/assets/d5883680-a93b-458c-91ef-54c9073dc37a

---

## 1. Lambda Architecture & Data Flow

```mermaid
flowchart LR
    subgraph SRC["1. Source Simulator (Role 1)"]
        SIM["simulator/generate.py<br/>sample · backfill · stream"]
    end

    subgraph BRZ["2. Bronze (Raw JSONL, Atomic)"]
        BE["bronze/stream/events/"]
        BG["bronze/stream/gps/"]
        BB["bronze/batch/"]
    end

    subgraph SLV["3. Silver Delta (Roles 2 & 3)"]
        SE["silver/shipment_events<br/>deduped by event_id"]
        SS["silver/shipment_status<br/>11-col canonical state + ETA/risk"]
        LP["silver/last_ping<br/>latest GPS ping per shipment"]
    end

    subgraph GLD["4. Gold Parquet (Role 3)"]
        DF["gold/daily_shipment_facts<br/>16-col frozen facts"]
        DM["gold/dim_carriers & dim_ports"]
    end

    subgraph SRV["5. Serving, Analytics & Alerts (Roles 4 & 5)"]
        LCT_LIVE["Synapse Serverless lct_live<br/>01_serverless_views.sql"]
        EXC["Hourly Exception Report<br/>sql/exception_report.sql"]
        LCT_DW["Synapse Dedicated lct_dw / DuckDB<br/>02_dedicated_pool_load.sql"]
        DBT["dbt Core (4 KPI Marts)<br/>On-Time · Dwell · Customs · Scorecards"]
    end

    AF["Apache Airflow (Role 1)<br/>stream_supervisor · daily_batch · hourly_exceptions + SMTP"]

    SIM --> BE & BG & BB
    BE --> SE & SS
    BG --> LP
    SS & LP & BB -->|"eta_job.py"| SS
    SE & BB -->|"daily_facts.py"| DF & DM

    SS & LP & SE --> LCT_LIVE --> EXC
    DF & DM --> LCT_DW --> DBT

    AF -.->|"10m heartbeat"| SS
    AF -.->|"02:00 UTC"| DF
    AF -.->|"hourly SLA"| EXC
```

---

## 2. Streaming Guarantees & SLA Exception Rules

Out-of-order events and silent GPS trackers are handled deterministically across the Silver and Serverless SQL layers:

```mermaid
flowchart TD
    IN["Incoming Bronze Event / Ping"] --> DEDUP["In-Batch + Cross-Batch Dedupe<br/>MERGE ON t.event_id = s.event_id"]
    DEDUP --> GUARD{"Timestamp Guard<br/>s.event_time IS NOT NULL AND<br/>(t.event_time IS NULL OR s.event_time > t.event_time)"}
    GUARD -->|"True (Newer or Repair)"| UPSERT["Update silver/shipment_status<br/>Keep latest status & location"]
    GUARD -->|"False (Late / Stale)"| SKIP["Ignore for current state<br/>Preserved in shipment_events log"]

    UPSERT --> SLA["Hourly Exception Report<br/>lct_live views (active shipments only)"]
    SLA --> R1["At Risk: at_risk = 1 OR ETA > promised_date"]
    SLA --> R2["Stuck: event_time < DATEADD(HOUR, -48, @ref_time)"]
    SLA --> R3["Silent GPS: last_ping_time < -6h OR (NULL ping & event_time < -6h)"]
```

### Canonical Data Contracts & KPI Marts

| Mart / View | Seam | Grain | Core Logic |
|---|---|---|---|
| `dbo.vw_shipment_status_live` | `lct_live` | 1 row / `shipment_id` | 11-column canonical state (`shipment_id`..`ingest_time` by Role 2; `promised_date`..`delay_risk_score` by Role 3) |
| `dbo.vw_last_ping_live` | `lct_live` | 1 row / `shipment_id` | Latest GPS `lat`, `lon`, `speed_kmh`, `ping_time`, `ingest_time` |
| `mart_on_time_delivery` | `lct_dw` / DuckDB | `delivery_month` | `on_time_shipments` (`delivered_at <= promised_at`) / `delivered_shipments` × 100 + avg delay hours |
| `mart_port_dwell_time` | `lct_dw` / DuckDB | `port_month`, `origin_port_id` | Avg / min / max hours from `at_port_at` → `customs_at` |
| `mart_customs_time` | `lct_dw` / DuckDB | `customs_month`, `origin_port_id` | Avg / min / max hours from `customs_at` → `out_for_delivery_at` |
| `mart_carrier_scorecards` | `lct_dw` / DuckDB | `scorecard_month`, `carrier_id`, `lane` | Carrier performance by lane (≥ 3 months history): On-Time %, Dwell, Customs, Total Transit |

Full schemas, nullability, and sign-off status live in [docs/data_contract.md](docs/data_contract.md) and [docs/architecture.md](docs/architecture.md).

---

## 3. Repository Structure

```text
Logistics-Control-Tower/
├── airflow/                  # Role 1 — Docker Compose, custom Dockerfile & 3 orchestration DAGs
├── dbt/                      # Role 4 — staging, intermediate, 4 KPI marts, macros & schema/unit tests
├── docs/                     # Architecture, Data Contract, Synapse checklist, QA report & plans
├── scripts/                  # check_env.py, load_local_sample.py, run_synapse_dbt.ps1
├── simulator/                # Role 1 — synthetic data generator (sample, backfill, stream modes)
├── spark/                    # Roles 2 & 3 — streaming (stream_job, gps_job), batch (eta_job, daily_facts, risk_eval)
├── sql/
│   ├── exception_report.sql  # Role 5 — Hourly SLA exception report (At risk, Stuck > 48h, Silent > 6h)
│   └── synapse/              # Role 4 — Serverless views (01*) & Dedicated SQL Pool scripts (02*, 03*)
├── tests/
│   └── qa/                   # Role 5 — Local SQL contract & simulator QA suite (test_exception_report.py)
├── .github/workflows/ci.yml  # Automated CI: Spark tests + simulator + DuckDB loader + dbt build
├── ENVIRONMENT.md            # Pinned Python 3.11.9 + Java 17 + Windows Hadoop/ODBC setup
└── requirements.txt          # Pinned Python dependencies
```

---

## 4. Quickstart — Local Mode (`$0`, No Azure)

Follow [ENVIRONMENT.md](ENVIRONMENT.md) (**Python `3.11.9`** + **Java `17`** required; PySpark 3.5 does not support Java 21+). Use the `.venv` executables directly to avoid PowerShell `ExecutionPolicy` blocks or global Python mismatches.

### 4.1 Environment Setup & Verification
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts/check_env.py   # must print SUCCESS
```

### 4.2 Generate Bronze Data & Run Local dbt Marts (`$0`)
> [!TIP]
> Omit `--out` so `simulator/generate.py` and `scripts/load_local_sample.py` share `TOWER_DATA_DIR` (default: `data/`). If `TOWER_DATA_DIR` is set to a custom directory, also set `$env:DUCKDB_PATH = "$env:TOWER_DATA_DIR\local_warehouse.duckdb"` before running `dbt`.

```powershell
# 1. Generate 90-day backfill (3000 shipments for scorecards & risk_eval) or quick sample (--mode sample)
.\.venv\Scripts\python.exe simulator/generate.py --mode backfill --shipments 3000 --days 90 --seed 42

# 2. Load Gold Parquet into local DuckDB warehouse
.\.venv\Scripts\python.exe scripts/load_local_sample.py

# 3. Create local dbt profile if missing, then build & test all models + unit tests
if (-not (Test-Path dbt\profiles.yml)) { Copy-Item dbt\profiles.yml.example dbt\profiles.yml }
.\.venv\Scripts\dbt.exe debug --project-dir dbt --profiles-dir dbt --target local
.\.venv\Scripts\dbt.exe build --project-dir dbt --profiles-dir dbt --target local
```

### 4.3 Run Spark Streaming, Batch ETA & Gold Facts
```powershell
# Terminal 1 & 2 — Start live status & GPS streams (Role 2)
.\.venv\Scripts\python.exe -m spark.stream_job
.\.venv\Scripts\python.exe -m spark.gps_job

# Terminal 3 — Enrich ETA / at_risk / delay_risk_score & build Gold Parquet (Role 3)
.\.venv\Scripts\python.exe -m spark.eta_job --status-mode batch
.\.venv\Scripts\python.exe -m spark.daily_facts --allow-missing-events
```

### 4.4 Run Full Automated Test Suites
```powershell
# Spark Streaming, Batch, ETA Math & Risk Evaluation tests + Role 5 SQL QA suite
.\.venv\Scripts\pytest.exe spark/tests tests/qa -v
```

### 4.5 Run Airflow Locally (Docker Compose)
```powershell
cd airflow
docker compose up   # builds airflow/Dockerfile (OpenJDK 17 + ODBC Driver 18 + sqlcmd)
```
Open `http://localhost:8080` and unpause the DAGs (`stream_supervisor`, `daily_batch`, `hourly_exceptions` — paused on creation by default).

---

## 5. Quickstart — Azure Synapse Mode

Full workspace endpoints (`synapse-logistics-depi19`, `adlslogisticsdepi19`) and RBAC steps are in [docs/synapse_setup_checklist.md](docs/synapse_setup_checklist.md).

> [!IMPORTANT]
> **Cost Control Rule:** Keep Dedicated SQL Pool `lct_dw` (`DW100c`) **Paused** at all times. Only `Resume` it for the Gold Parquet load + `dbt --target synapse` run or live demo, then **`Pause` immediately afterward**. Built-in Serverless SQL (`lct_live`) has `$0` idle cost.

### Prerequisites
- **ODBC Driver 18 for SQL Server** installed on the client machine (required by `dbt/profiles.yml.example`; see [dbt/README.md](dbt/README.md)).
- Dedicated SQL Pool (`dbt` / `lct_dw`) env vars: `SYNAPSE_SERVER`, `SYNAPSE_DB`, `SYNAPSE_USER`, `SYNAPSE_PASSWORD`.
- Serverless SQL (`Airflow hourly_exceptions` / `lct_live`) env vars: `SYNAPSE_SERVERLESS_SERVER`, `SYNAPSE_SERVERLESS_DB`, `SYNAPSE_SERVERLESS_USER`, `SYNAPSE_SERVERLESS_PASSWORD` (see [airflow/.env.example](airflow/.env.example)).

### Execution Steps
1. **Serverless SQL (`Built-in` / `lct_live` — `$0` idle):**
   - Run [sql/synapse/01_serverless_views.sql](sql/synapse/01_serverless_views.sql) and validate with [sql/synapse/01b_validate_serverless_views.sql](sql/synapse/01b_validate_serverless_views.sql).
   - Run [sql/exception_report.sql](sql/exception_report.sql) for live `At Risk`, `Stuck > 48h`, and `Silent > 6h` operational exceptions.
2. **Dedicated SQL Pool (`lct_dw` — `DW100c`):**
   - `Resume` `lct_dw` → run [sql/synapse/02_dedicated_pool_load.sql](sql/synapse/02_dedicated_pool_load.sql) & [sql/synapse/02b_validate_dedicated_pool_load.sql](sql/synapse/02b_validate_dedicated_pool_load.sql).
   - Run [scripts/run_synapse_dbt.ps1](scripts/run_synapse_dbt.ps1) (`dbt build --target synapse --exclude-resource-type unit_test`) → validate with [sql/synapse/03_validate_marts.sql](sql/synapse/03_validate_marts.sql) → **`Pause` `lct_dw` immediately**.

---

## 6. Verified Quality & Risk Model Benchmarks

### 6.1 Test Suites Summary
- **`dbt build --target local`:** `PASS=64 WARN=0 ERROR=0 SKIP=0 TOTAL=64` (4 table marts, 4 views, 51 schema/data tests, 5 unit tests on 100-day × 600-shipment backfill).
- **`tests/qa/test_exception_report.py`:** `6/6 passed` executing `sql/exception_report.sql` detail & summary queries against boundary fixtures and 100-shipment simulator backfill (see [docs/qa_report.md](docs/qa_report.md)).
- **`spark/tests/`:** Full PySpark + Delta test suite covering late-event immunity, GPS MERGE, ETA math, 16-column Gold facts, and risk evaluation.

### 6.2 `spark/risk_eval.py` — Delay Risk Score Benchmark

Evaluated on local 90-day backfill (`3,000` shipments, `15,000` events, `110,922` pings):

```powershell
.\.venv\Scripts\python.exe -m spark.risk_eval --data-dir data --threshold 40
```

```text
Delay Risk Score Evaluation (threshold=40): {'threshold': 40, 'total': 2894, 'actual_late_count': 163, 'predicted_high_risk_count': 136, 'tp': 136, 'fp': 0, 'tn': 2731, 'fn': 27, 'accuracy': 0.9907, 'precision': 1.0, 'recall': 0.8344, 'f1': 0.9097}
```

```mermaid
xychart-beta
    title "Delay Risk Score Evaluation (Threshold = 40, n = 2,894)"
    x-axis ["Accuracy", "Precision", "Recall", "F1 Score"]
    y-axis "Score (%)" 0 --> 100
    bar [99.07, 100.0, 83.44, 90.97]
```

| Metric | Observed Value | Interpretation |
|---|---|---|
| **Threshold / Evaluated** | `40` / `2,894` shipments | Completed trips scored before delivery |
| **Confusion Matrix** | `TP=136`, `FP=0`, `TN=2,731`, `FN=27` | `163` actually late; `136` flagged high-risk |
| **Accuracy / Precision** | **`99.07%`** / **`100.0%`** | Zero false alarms on historical backfill |
| **Recall / F1 Score** | **`83.44%`** / **`90.97%`** | Strong early-warning detection before `promised_date` |

---

## 7. CI Pipeline

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs automatically on every `push` to `main` and every `pull_request` targeting `main`:

```mermaid
flowchart LR
    A["Python 3.11 + Compose Check + Java 17"] --> B["pip install & check_env.py"]
    B --> C["simulator backfill (300 x 90d)"]
    C --> D["scripts/load_local_sample.py"]
    D --> E["pytest spark/tests/"]
    E --> F["dbt build --target local"]
```

---

## 8. Team Roles & Documentation

| Role | Owner | Focus Area | Key Paths |
|---|---|---|---|
| **Role 1** | **Nourhan** | Simulator & Airflow Orchestration | `simulator/`, `airflow/dags/` |
| **Role 2** | **Abdelrahman** | Spark Structured Streaming & Delta `MERGE` | `spark/stream_job.py`, `spark/gps_job.py` |
| **Role 3** | **Youssef (`7efnawi`)** | Spark Batch, `ETA` / `at_risk` & Gold Parquet | `spark/eta_job.py`, `spark/daily_facts.py`, `spark/risk_eval.py` |
| **Role 4** | **Youssef (`7efnawi`) & Menna** | Azure Synapse SQL (`lct_live`, `lct_dw`) & `dbt` Marts (Lead) | `sql/synapse/`, `dbt/` |
| **Role 5** | **Faiza** | Data Contract, SLA Exception Report, QA & Docs | `sql/exception_report.sql`, `tests/qa/`, `docs/` |

### Key Documentation
- [docs/architecture.md](docs/architecture.md) — Detailed system architecture & seam map
- [docs/data_contract.md](docs/data_contract.md) — Canonical schemas (`11-col` Silver, `16-col` Gold) & KPI definitions
- [docs/synapse_setup_checklist.md](docs/synapse_setup_checklist.md) — Azure Synapse workspace, ADLS & RBAC setup
- [docs/qa_report.md](docs/qa_report.md) — Local QA verification report & Role 2/3/4 suite cross-reference
- [docs/demo_script.md](docs/demo_script.md) — Days 19–21 Dry-Run & Final Demo runbook + 4 SQL proofs
- [docs/demo/logistics_control_tower_demo.mp4](docs/demo/logistics_control_tower_demo.mp4) — Project walkthrough & live demo video recording
- [docs/screenshots/README.md](docs/screenshots/README.md) — Dry-Run & Final Demo screenshot index (`docs/screenshots/dry_run/` populated)
- [ENVIRONMENT.md](ENVIRONMENT.md) — Team Python 3.11.9, Java 17 & Windows setup standard
- [dbt/README.md](dbt/README.md) — dbt project guide & ODBC Driver 18 installation notes

---

<div align="center">
<sub>Built for <b>DEPI Graduation Project 19</b> · Local-first (<code>$0</code> DuckDB) · Cloud-ready (Azure Synapse on demand)</sub>
</div>
