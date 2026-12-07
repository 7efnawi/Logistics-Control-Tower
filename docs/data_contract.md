# Logistics Control Tower — Cross-Team Data Contract

> **Status:** Aligned Baseline — Pending Formal Role 1–5 Sign-Off  
> **Owner:** Role 4 (Synapse + dbt) & Role 5 (Data Contract + SQL + QA)  
> **Storage Account:** `adlslogisticsdepi19` (`https://adlslogisticsdepi19.dfs.core.windows.net/`)

---

## 1. Seam 1: Simulator (Role 1) → Spark Streaming (Role 2)

| Stream | ADLS / Local Path | Format | Required Fields |
|---|---|---|---|
| **Status Events** | `bronze/stream/events/` (`events_*.json`) | JSON Lines | **Currently emitted by `simulator/generate.py`:** `shipment_id`, `status`, `event_time`, `ingest_time`<br>**Proposed Week 2 additions:** `event_id` (or deterministic hash of `shipment_id + status + event_time`), `location` |
| **GPS Pings** | `bronze/stream/gps/` (`gps_*.json`) | JSON Lines | `shipment_id`, `lat`, `lon`, `speed_kmh`, `ping_time`, `ingest_time` |

**Alignment Notes:**
- Valid `status` enum: `picked_up`, `at_port`, `customs`, `out_for_delivery`, `delivered` (at most 1 status event per transition; repeated same-status events are not emitted, so `event_time` in `silver/shipment_status` reflects entry time into the current status).
- `simulator/generate.py` currently emits `shipment_id`, `status`, `event_time`, and `ingest_time` to `bronze/stream/events/`. `event_id` and `location` are proposed Week 2 additions; until `simulator/generate.py` emits `event_id`, Spark Streaming (Role 2) should derive a deterministic `event_id` before `.dropDuplicates(["event_id"])`.
- If Role 1 & Role 2 adopt `bronze/status_events` as an ADLS landing path, keep `bronze/stream/events/` as the Simulator's local/canonical output path unless both roles update `simulator/generate.py` and the streaming consumer together.

---

## 2. Seam 2: Spark Streaming (Role 2) → Synapse Serverless Views (Role 4) → Exception Report (Role 5)

| Delta Table | ADLS Gen2 Path | Synapse Serverless View (`lct_live`) | Grain & Merge Rule |
|---|---|---|---|
| `silver/shipment_status` | `https://adlslogisticsdepi19.dfs.core.windows.net/silver/shipment_status/` | `dbo.vw_shipment_status_live` | 1 row per `shipment_id`; `MERGE` only when `s.event_time > t.event_time`; Role 3 enriches with `ETA`, `at_risk`, and `promised_date` |
| `silver/last_ping` | `https://adlslogisticsdepi19.dfs.core.windows.net/silver/last_ping/` | `dbo.vw_last_ping_live` | 1 row per `shipment_id`; `MERGE` only when `s.ping_time > t.ping_time` |
| `silver/shipment_events` | `https://adlslogisticsdepi19.dfs.core.windows.net/silver/shipment_events/` | `dbo.vw_shipment_events_live` | Append/deduped event log keyed by `event_id` |

### 2.1 `silver/shipment_status` Canonical 11-Column Schema (`spark/config.py:STATUS_SCHEMA`)

| # | Column Name | Spark Type | Owner | Notes / Default |
|---|---|---|---|---|
| 1 | `shipment_id` | `STRING` | Role 2 | Primary key (`NOT NULL`) |
| 2 | `status` | `STRING` | Role 2 | Latest shipment milestone status |
| 3 | `event_time` | `TIMESTAMP` | Role 2 | Event timestamp (UTC); `MERGE` keeps newer `s.event_time > t.event_time` |
| 4 | `location` | `STRING` | Role 2 | Current event location (nullable) |
| 5 | `last_event_id` | `STRING` | Role 2 | Deterministic / source event ID (nullable) |
| 6 | `ingest_time` | `TIMESTAMP` | Role 2 | Simulator/stream ingestion timestamp (UTC) |
| 7 | `promised_date` | `TIMESTAMP` | Role 3 | `NULL` until Role 3 (`eta_job`) enriches |
| 8 | `avg_speed_kmh` | `DOUBLE` | Role 3 | `NULL` until Role 3 enriches |
| 9 | `ETA` | `TIMESTAMP` | Role 3 | `NULL` until Role 3 enriches |
| 10 | `at_risk` | `BOOLEAN` | Role 3 | `false` until Role 3 enriches (`ETA > promised_date`) |
| 11 | `delay_risk_score` | `DOUBLE` | Role 3 | `NULL`/`0` until Role 3 enriches (`DoubleType` in `STATUS_SCHEMA`; `eta_job.py` writes `0`–`100` integer score) |

### 2.2 Other `lct_live` Serverless View Schemas (`sql/synapse/01_serverless_views.sql`)

- **`dbo.vw_last_ping_live`** (`silver/last_ping`): `shipment_id` (`STRING`), `lat` (`DOUBLE`), `lon` (`DOUBLE`), `speed_kmh` (`DOUBLE`), `ping_time` (`TIMESTAMP`), `ingest_time` (`TIMESTAMP`).
- **`dbo.vw_shipment_events_live`** (`silver/shipment_events`): `event_id` (`STRING`), `shipment_id` (`STRING`), `status` (`STRING`), `event_time` (`TIMESTAMP`), `location` (`STRING`), `ingest_time` (`TIMESTAMP`).

**Role 5 Exception Rules (consuming Role 4 Serverless Views, never raw paths):**
- **At risk:** `vw_shipment_status_live` where `status <> 'delivered'` and (`at_risk = 1` or `ETA > promised_date`).
- **Stuck Shipment:** `vw_shipment_status_live` where `status <> 'delivered'` and `CAST(event_time AS DATETIME2) < DATEADD(HOUR, -48, <ref_utc>)`.
- **Silent GPS:** `vw_shipment_status_live` `LEFT JOIN` `latest_ping` (`SELECT shipment_id, MAX(CAST(ping_time AS DATETIME2)) AS last_ping_time FROM vw_last_ping_live GROUP BY shipment_id`) where `status <> 'delivered'` and (`last_ping_time < DATEADD(HOUR, -6, <ref_utc>)` or (`last_ping_time IS NULL` and `event_time < DATEADD(HOUR, -6, <ref_utc>)`)).
- **Reference Clock (`<ref_utc>`):** Use `SYSUTCDATETIME()` for live production data; when validating against replayed/sample simulator batches, compare against the replay clock (e.g., `MAX(ingest_time)` / `MAX(event_time)`).

---

## 3. Seam 3: Spark Batch (Role 3) → Dedicated SQL Pool `lct_dw` (Role 4)

> [!IMPORTANT]
> **Parquet Only:** Azure Synapse Dedicated SQL Pool `COPY INTO` supports `PARQUET`, `CSV`, and `ORC` — **not JSON**. Role 3 MUST export `gold/daily_shipment_facts` (and `carriers`, `ports` if refreshed) as **Parquet**.

### 3.1 `gold/daily_shipment_facts/*.parquet` → `raw.daily_shipment_facts` (16 Columns)

| # | Column Name | Synapse Type (`lct_dw`) | Nullable | dbt Staging Alias (`stg_daily_shipment_facts`) |
|---|---|---|---|---|
| 1 | `shipment_id` | `NVARCHAR(64)` | NO | `shipment_id` (unique, not_null) |
| 2 | `fact_date` | `DATE` | NO | `fact_date` |
| 3 | `carrier_id` | `NVARCHAR(32)` | NO | `carrier_id` (not_null) |
| 4 | `origin_port_id` | `NVARCHAR(32)` | NO | `origin_port_id` (not_null) |
| 5 | `origin` | `NVARCHAR(128)` | YES | `origin_port_name` |
| 6 | `destination` | `NVARCHAR(128)` | YES | `destination_city` |
| 7 | `lane` | `NVARCHAR(256)` | YES | `lane` |
| 8 | `pickup_time` | `DATETIME2(6)` | YES | `scheduled_pickup_at` |
| 9 | `promised_date` | `DATETIME2(6)` | YES | `promised_at` |
| 10 | `picked_up_at` | `DATETIME2(6)` | YES | `picked_up_at` |
| 11 | `at_port_at` | `DATETIME2(6)` | YES | `at_port_at` |
| 12 | `customs_at` | `DATETIME2(6)` | YES | `customs_at` |
| 13 | `out_for_delivery_at` | `DATETIME2(6)` | YES | `out_for_delivery_at` |
| 14 | `delivered_at` | `DATETIME2(6)` | YES | `delivered_at` |
| 15 | `current_status` | `NVARCHAR(64)` | YES | `current_status` |
| 16 | `is_delivered` | `INT` | NO | `is_delivered` (`0` or `1`) |

### 3.2 Dimension Tables (`REPLICATE` in `lct_dw`)
*(Currently commented out in `sql/synapse/02_dedicated_pool_load.sql`; Role 4 will enable `COPY INTO` once Role 3 exports these Parquet directories.)*
- `gold/dim_carriers/*.parquet` → `raw.carriers`: `carrier_id` (`NVARCHAR(32)`, NOT NULL), `name` (`NVARCHAR(128)`, NOT NULL)
- `gold/dim_ports/*.parquet` → `raw.ports`: `port_id` (`NVARCHAR(32)`, NOT NULL), `name` (`NVARCHAR(128)`, NOT NULL), `country` (`NVARCHAR(16)`, NULL), `lat` (`FLOAT`, NULL), `lon` (`FLOAT`, NULL)

---

## 4. Seam 4: KPI Mart Definitions (Role 4 dbt ↔ Role 5 QA)

| Mart Model | Grain | KPI Definition |
|---|---|---|
| `mart_on_time_delivery` | `delivery_month` | `on_time_shipments` (`delivered_at <= promised_at`) / `delivered_shipments` × 100 (`on_time_delivery_pct`, 0–100) + avg delay hours |
| `mart_port_dwell_time` | `port_month`, `origin_port_id` | Avg, min, max hours between `at_port_at` → `customs_at` |
| `mart_customs_time` | `customs_month`, `origin_port_id` | Avg, min, max hours between `customs_at` → `out_for_delivery_at` |
| `mart_carrier_scorecards` | `scorecard_month`, `carrier_id`, `lane` | Monthly carrier performance by lane (≥ 3 months history): On-Time %, Port Dwell, Customs Time, Total Transit Time |

---

## 5. Sign-Off Matrix (Roles 1–5)

| Role | Owner | Artifact | Status | Reviewer | Date |
|------|-------|----------|--------|----------|------|
| **Role 1** | Simulator + Airflow | `simulator/generate.py`, `airflow/dags/*.py` | Pending | — | — |
| **Role 2** | Spark Streaming | `spark/stream_job.py`, `spark/gps_job.py` | Pending | — | — |
| **Role 3** | Spark Batch + ETA | `spark/eta_job.py`, `spark/daily_facts.py`, `spark/eta_math.py` | Pending | — | — |
| **Role 4** | Synapse + dbt (lead) | `sql/synapse/`, `dbt/`, `sql/exception_report.sql` | Pending | — | — |
| **Role 5** | SQL Exceptions + QA + Docs | `sql/exception_report.sql`, `docs/` | Pending | — | — |

> All roles are marked **Pending** pending formal review. Do not mark any role as signed off until the artifact has been reviewed and approved by the respective role owner and the team lead (Role 4).

