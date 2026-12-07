# Logistics Control Tower

**DEPI Graduation Project 19** — a logistics control tower over Egyptian ports and cities
(Alexandria, Damietta, Port Said → Cairo, Giza, Mansoura, Tanta, Asyut).

A **Lambda architecture** platform: a simulator produces raw logistics events, Spark keeps a live
Delta view of every shipment, a batch job freezes shipments into a Gold Parquet fact table,
Synapse serves live tables as SQL views and loads the frozen table into a Dedicated SQL Pool,
dbt turns that into four KPI marts, and Airflow runs everything on schedule with SMTP SLA alerts.

---

## 1. Project Overview & Problem Statement

Logistics operations across Egyptian ports lack a unified view of shipment status, ETA, and SLA
breaches. Data is siloed across a simulator (raw events), Spark (live state), Synapse (warehouse
+ views), dbt (KPIs), and Airflow (orchestration + alerts). This project builds an end-to-end
control tower that:

- **Ingests** Bronze JSON-Lines events/GPS pings atomically (simulator → Bronze).
- **Streams** live shipment status into Silver Delta (never overwrites newer state).
- **Enriches** with ETA / at_risk / delay_risk_score via carrier-lane speed estimation.
- **Freezes** daily facts into Gold Parquet (16 columns, 1 row per shipment).
- **Serves** live views on Synapse Serverless SQL (`lct_live`) and loads facts into Dedicated Pool (`lct_dw`).
- **Computes** four KPI marts with dbt (on-time %, dwell, customs, carrier scorecards).
- **Alerts** on hourly exceptions (at risk, stuck > 48h, silent > 6h) via Airflow + SMTP.

**Team of five:** Role 1 Simulator + Airflow · Role 2 Spark Streaming · Role 3 Spark Batch + ETA ·
Role 4 Synapse + dbt (team lead) · Role 5 SQL Exceptions + QA + Docs.

---

## 2. Architecture & Medallion Data Flow

```
Bronze (raw JSON Lines) → Silver (Delta) → Gold (Parquet)
       │                      │                 │
 Simulator               Spark Streaming   Spark Batch
 (Role 1)                (Role 2)          (Role 3)
       │                      │                 │
       ▼                      ▼                 ▼
 Synapse Serverless      Synapse Dedicated   dbt KPI Marts
 SQL (lct_live)          SQL Pool (lct_dw)   (Role 4)
       │                      │                 │
 Exception Report        ←──────────────────→ Airflow + SMTP SLA Alerts
 (Role 5)                                    (Role 1)
```

**Layers:**

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Bronze** | JSON Lines (atomic rename) | Raw, never-cleaned source; only place recording `ingest_time` |
| **Silver** | Delta Lake | 1 row per `shipment_id`; late events never overwrite newer state |
| **Gold** | Parquet | Frozen 16-column fact table + dimension tables |
| **Serverless SQL** | Synapse Built-in | Live views over Silver Delta (`lct_live`) |
| **Dedicated Pool** | Synapse DW100c | `HASH(shipment_id)` + CCI fact, `REPLICATE` dims (`lct_dw`) |
| **dbt** | DuckDB (local) / Synapse | Staging → Intermediate → 4 KPI marts |
| **Airflow** | CeleryExecutor | Stream supervisor (10m), daily batch (02:00), hourly exceptions |

See `docs/architecture.md` for the full Mermaid diagram and seam map.

---

## 3. Tech Stack & Team Roles

| Role | Owner | Repo Location | Responsibility |
|------|-------|--------------|----------------|
| **Role 1** | Simulator + Airflow | `simulator/`, `airflow/dags/` | Data generator, DAGs (stream supervisor, daily batch, hourly exceptions), SMTP alerts |
| **Role 2** | Spark Streaming | `spark/stream_job.py`, `spark/gps_job.py` | Bronze → Silver Delta streaming (dedupe + MERGE guarded by `event_time`) |
| **Role 3** | Spark Batch + ETA | `spark/eta_job.py`, `spark/daily_facts.py`, `spark/eta_math.py` | Carrier-lane speeds, ETA / at_risk / delay_risk_score, Gold Parquet export |
| **Role 4** | Synapse + dbt (lead) | `sql/synapse/`, `dbt/` | Serverless views, Dedicated Pool load, 4 KPI marts, schema/tests |
| **Role 5** | SQL Exceptions + QA + Docs | `sql/exception_report.sql`, `docs/` | Hourly exception report, QA tests, data contract sign-off |

**Standard stack** (`ENVIRONMENT.md`, `requirements.txt`):
- Python **3.11.x** + Java **17** (PySpark 3.5 does not support Java 21+)
- `pyspark==3.5.1`, `delta-spark==3.2.0`
- `dbt-core==1.12.7`, `dbt-duckdb==1.11.1`, `dbt-synapse==1.8.5`, `dbt-fabric==1.9.10`
- `duckdb==2.0.1`, `pyodbc==5.5.0`, `pytest==8.3.4`

---

## 4. Repository Structure

```
Logistics-Control-Tower/
├── simulator/              Role 1 — data generator (sample / backfill / stream)
├── airflow/                Role 1 — DAGs + Docker Compose + Dockerfile + .env.example
├── spark/                  Roles 2 & 3 — streaming, batch, ETA, tests
├── dbt/                    Role 4 — staging, intermediate, marts, tests, macros
├── sql/                    Roles 4 & 5 — Synapse load SQL + exception report
├── scripts/                check_env.py, load_local_sample.py, run_synapse_dbt.ps1
├── docs/                   architecture, data_contract, role task guides, plans
├── .github/workflows/      CI pipeline
├── requirements.txt        pinned team dependencies
├── ENVIRONMENT.md          team environment standard
└── .gitignore              venv, data/, target/, profiles.yml, etc.
```

---

## 5. Local End-to-End Quickstart

All local development runs on **DuckDB ($0)** — Synapse Dedicated Pool stays paused unless actively loading/testing.

### 5.1 Environment
```powershell
# Python 3.11 + Java 17 required
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt
python scripts/check_env.py   # must print SUCCESS
```

### 5.2 Simulator (generate Bronze data)
```powershell
# Small sample (default 20 shipments, 5 days)
python simulator/generate.py --mode sample

# Backfill (3000 shipments, 90 days) — for carrier scorecards & risk_eval
python simulator/generate.py --mode backfill --shipments 3000 --days 90
```

### 5.3 Spark Streaming & Batch
```powershell
# Start the status stream (Role 2)
python -m spark.stream_job

# In another terminal, enrich with ETA / at_risk (Role 3)
python -m spark.eta_job --status-mode batch

# Build Gold Parquet facts (Role 3)
python -m spark.daily_facts --allow-missing-events
```

### 5.4 dbt (local, $0)
```powershell
.venv/Scripts/dbt.exe debug --project-dir dbt --profiles-dir dbt --target local
.venv/Scripts/dbt.exe build --project-dir dbt --profiles-dir dbt --target local
```

### 5.5 Load local sample into DuckDB + dbt
```powershell
python scripts/load_local_sample.py
.venv/Scripts/dbt.exe build --project-dir dbt --profiles-dir dbt --target local
```

### 5.6 Airflow (Docker Compose)
```powershell
cd airflow
docker compose up   # builds airflow/Dockerfile, mounts spark/, dbt/, sql/, simulator/, data/
```
Then open `http://localhost:8080` and unpause the DAGs (`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION` is `true` by default).
The custom image bundles **OpenJDK 17**, **MS ODBC Driver 18 + `sqlcmd`**, and the team's Python packages.

---

## 6. Azure Cloud Deployment Overview

Provisioned environment is documented in `docs/synapse_setup_checklist.md`:

- **Subscription / RG / Region:** France Central, storage `adlslogisticsdepi19` (ADLS Gen2, HNS)
- **Synapse Spark:** `spark01` Small, auto-pause
- **Synapse Dedicated Pool:** `lct_dw` **DW100c — Paused** (bills per hour while running, even idle)
- **dbt targets:** `local` (DuckDB, $0) for dev; `synapse` for the final load/build/demo

**Cost discipline** (`docs/plans/2026-12-05-role4-master-plan.md`):
- Develop and test on `--target local` (DuckDB) first.
- Resume `lct_dw` only for the Dedicated Pool load, final dbt build, and demo.
- **Always pause `lct_dw` when not actively loading/testing/demoing.**

No live Azure resources were touched during local development; no credentials are committed.

---

## 7. Verified Quality & Model Benchmarks

### 7.1 `pytest spark/tests/`
Full Spark integration suite runs locally against generated Delta/Parquet data.

### 7.2 `dbt build --target local`
```
Done. PASS=64 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=64
```
4 table models, 51 data tests, 5 unit tests, 4 view models — all passing on 100-day × 600-shipment backfill.

### 7.3 `spark/risk_eval.py` — Backfill Risk Score Metrics

Run against the local 90-day backfill (3000 shipments, 15000 events, 110922 pings):

```powershell
python -m spark.risk_eval --data-dir data --threshold 40
```

**Exact observed output:**
```
Delay Risk Score Evaluation (threshold=40): {'threshold': 40, 'total': 2894, 'actual_late_count': 163, 'predicted_high_risk_count': 136, 'tp': 136, 'fp': 0, 'tn': 2731, 'fn': 27, 'accuracy': 0.9907, 'precision': 1.0, 'recall': 0.8344, 'f1': 0.9097}
```

| Metric | Value |
|--------|-------|
| Threshold | 40 |
| Shipments evaluated | 2,894 |
| Actually late | 163 |
| Predicted high risk | 136 |
| True positives | 136 |
| False positives | 0 |
| True negatives | 2,731 |
| False negatives | 27 |
| **Accuracy** | **0.9907** |
| **Precision** | **1.0** |
| **Recall** | **0.8344** |
| **F1** | **0.9097** |

The rule-based `delay_risk_score` achieves **100% precision** (no false alarms) and **99.07% accuracy** on historical backfill data.

---

## 8. CI Pipeline

`.github/workflows/ci.yml` runs on every `push` to `main` and every `pull_request` targeting `main`:

1. Set up Python 3.11 + Java 17
2. Install `requirements.txt`
3. Run `pytest spark/tests/`
4. Generate sample data via the simulator
5. Run `scripts/load_local_sample.py` (DuckDB + Gold Parquet)
6. Run `dbt build --target local`

See `.github/workflows/ci.yml` for the full pipeline definition.

---

## 9. Data Contract

Cross-team contracts (paths, schemas, dedup keys, late-event rules, 16-column fact table, KPI definitions) live in `docs/data_contract.md`, including a **Sign-Off Matrix** for Roles 1–5.

---

*Built for DEPI Project 19. Local-first ($0 DuckDB), cloud-ready (Synapse Dedicated Pool on demand).*
