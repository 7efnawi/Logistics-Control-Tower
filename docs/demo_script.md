# Logistics Control Tower — Demo Script & Dry-Run Runbook (Days 19–21)

> **Owner:** Faiza (Role 5 — SQL Exception Report + QA + Docs)  
> **Goal:** Execute a smooth, verifiable Dry-Run (Days 19–20) and Final Delivery Demo (Day 21) covering all 4 required proof points while keeping Azure credit burn minimal.

---

## 1. Pre-Demo & Dry-Run Checklist (Days 19–20)

1. **Architecture & Docs Ready:**
   - Open [architecture.md](./architecture.md) (Architecture Diagram: Batch + Streaming).
   - Confirm [qa_report.md](./qa_report.md) and [data_contract.md](./data_contract.md) are merged on `main`.
2. **Serverless SQL (`lct_live` — `$0` idle cost):**
   - Confirm [01_serverless_views.sql](../sql/synapse/01_serverless_views.sql) and [01b_validate_serverless_views.sql](../sql/synapse/01b_validate_serverless_views.sql) pass against live `silver/` Delta tables.
3. **Dedicated SQL Pool (`lct_dw` — Resume only for Demo/Dry-Run):**
   - `Resume` `lct_dw` 5 minutes before the demo; confirm [03_validate_marts.sql](../sql/synapse/03_validate_marts.sql) shows all 4 Marts populated.
4. **Airflow UI:**
   - Verify all 3 DAGs (`stream_supervisor`, `daily_batch`, `hourly_exceptions`) are healthy and green.

---

## 2. Live Demo Flow & 4 Required Proof Points

### Proof 1 — Late-Event Immunity (`vw_shipment_status_live`)
Show that out-of-order late events (`at_port` arriving after `delivered`) never regress a shipment's status (`s.event_time > t.event_time` Delta `MERGE` guard):
```sql
USE lct_live;
SELECT TOP 20
    shipment_id,
    status,
    event_time,
    ingest_time,
    DATEDIFF(HOUR, CAST(event_time AS DATETIME2), CAST(ingest_time AS DATETIME2)) AS ingest_lag_hours
FROM dbo.vw_shipment_status_live
WHERE status = 'delivered'
ORDER BY ingest_lag_hours DESC;
```
- **Supporting QA Evidence:** `pytest spark/tests/test_late_events.py -v`

---

### Proof 2 — Early `at_risk` Flagging Before `promised_date`
Show active shipments flagged `at_risk = 1` (`ETA > promised_date`) **while `SYSUTCDATETIME() < promised_date`** (early warning before the SLA is actually missed):
```sql
USE lct_live;
SELECT TOP 20
    shipment_id,
    status,
    ETA,
    promised_date,
    avg_speed_kmh,
    at_risk
FROM dbo.vw_shipment_status_live
WHERE status <> 'delivered'
  AND at_risk = 1
  AND CAST(promised_date AS DATETIME2) > SYSUTCDATETIME()
ORDER BY ETA DESC;
```

---

### Proof 3 — Carrier Scorecards Over ≥ 3 Months (`lct_dw`)
Show monthly carrier performance across ≥ 3 months in `marts.mart_carrier_scorecards`, highlighting the expected separation between `FastLine` (`C1`, faster) and `SlowWave` (`C4`, slower):
```sql
SELECT
    scorecard_month,
    carrier_id,
    carrier_name,
    lane,
    total_shipments,
    on_time_delivery_pct,
    avg_total_transit_hours
FROM marts.mart_carrier_scorecards
WHERE carrier_id IN ('C1', 'C4')
ORDER BY scorecard_month DESC, carrier_id, lane;
```

---

### Proof 4 — Hourly Exception Report (`At risk` · `Stuck` · `Silent`) & Airflow
1. Run [sql/exception_report.sql](../sql/exception_report.sql) in Synapse Studio (`lct_live` Serverless SQL) and show both:
   - The **detailed table** (`is_at_risk`, `is_stuck`, `is_silent`, `hours_in_status`, `hours_since_ping`).
   - The **summary row** (`at_risk_count`, `stuck_count`, `silent_count`, `total_exceptions`).
2. Show the **Airflow UI** (`hourly_exceptions`, `daily_batch`, `stream_supervisor`) and **Architecture Diagram** in [architecture.md](./architecture.md).

---

## 3. Screenshots & Evidence Folder

Save all captured Dry-Run / Demo screenshots into [docs/screenshots/](./screenshots/README.md) using the filenames listed there (`01_late_events_vw_shipment_status.png` through `04_exception_report_and_airflow.png`).

---

## 4. Post-Demo Cost Control (Mandatory)

> [!CAUTION]
> Immediately after the Dry-Run (Days 19–20) and immediately after the Final Demo (Day 21), go to **Synapse Studio → Manage → SQL pools** and click **Pause** on `lct_dw` (`DW100c`).
