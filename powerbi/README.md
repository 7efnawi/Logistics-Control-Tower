# Logistics Control Tower — Power BI Dashboard (`PBIP`)

> **DEPI Project 19** · **Maritime Industrial Cockpit (Dark Mode)**
> Built as a version-controlled Power BI Project (`PBIP` = `TMDL` semantic model + `PBIR` report + custom theme) on top of the local `$0` Lakehouse (`3,000` shipments across DuckDB + Silver Delta).

## Pages & Visual Showcase

| Page | Purpose | Key Visuals & Signatures | Screenshot |
|---|---|---|---|
| **1. Executive Overview** | Batch SLA governance & port bottlenecks | 5 left-accent KPI cards with live DAX context lines, Monthly Volume + OTD % combo chart (`80–100%` secondary axis), Port Dwell vs. Customs grouped bar, Lifecycle Stage progression, Monthly SLA table with volume data bars & SLA tier icons | [01_executive_overview.png](../docs/screenshots/powerbi/01_executive_overview.png) |
| **2. Carrier Scorecards** | Carrier benchmarking (`C1–C4`) & corridors | Best/Lowest/Gap KPI cards, dynamic Emerald/Amber/Crimson Carrier OTD % benchmark bar, Monthly OTD % trend with dashed **`90% SLA Target`** line & shaded breach zone, Amber→Cyan Speed gradient bar, Carrier × Lane worst-first scorecard table | [02_carrier_scorecards.png](../docs/screenshots/powerbi/02_carrier_scorecards.png) |
| **3. Live SLA Monitor** | Real-time exception triage mirroring `sql/exception_report.sql` | Live Active/Exceptions/At Risk/Stuck/Silent KPIs, offline-safe Egypt GPS Telemetry scatter (`ALX`/`DAM`/`PSD` → Cairo/Asyut, color-coded by exception type), Stacked Active Exceptions by Carrier bar, Priority Active Exception Triage Queue with `0–100` risk data bars & severity icons | [03_live_sla_monitor.png](../docs/screenshots/powerbi/03_live_sla_monitor.png) |

## Repository Structure

```text
powerbi/
├── LogisticsControlTower.pbip              # Power BI Project entry point
├── LogisticsControlTower.SemanticModel/    # TMDL star schema (6 tables + Key Metrics: 34 DAX measures)
├── LogisticsControlTower.Report/           # PBIR 3-page report + Maritime Industrial Cockpit dark theme
├── data/                                   # Gitignored UTF-8 CSV exports generated locally
└── README.md
```

Helper scripts:
- [scripts/export_powerbi_data.py](../scripts/export_powerbi_data.py) — replays Silver Delta `_delta_log/*.json` `add`/`remove` actions via DuckDB (avoiding duplicate rows from unvacuumed Parquet) and exports 6 clean UTF-8 CSVs to `powerbi/data/`.
- [scripts/build_powerbi_report.py](../scripts/build_powerbi_report.py) — deterministically regenerates the PBIR pages, visuals, and custom theme JSON.
- [tests/qa/test_powerbi_export.py](../tests/qa/test_powerbi_export.py) — QA parity tests verifying exported CSVs against `dbt` marts.

## Local `$0` Refresh Workflow

Run from the repository root using the project virtual environment:

```powershell
# 1. Generate/sync local sample data (3,000 shipments)
.\.venv\Scripts\python.exe scripts/load_local_sample.py

# 2. Build & test dbt models against local DuckDB
.\.venv\Scripts\dbt.exe build --project-dir dbt --profiles-dir dbt --target local

# 3. Run Spark ETA & risk scoring (updates data/silver/shipment_status)
.\.venv\Scripts\python.exe -m spark.eta_job --status-mode batch

# 4. Export clean CSVs to powerbi/data/
.\.venv\Scripts\python.exe scripts/export_powerbi_data.py

# 5. Verify QA parity tests
.\.venv\Scripts\pytest.exe tests/qa/ -v
```

Then open **`powerbi/LogisticsControlTower.pbip`** in **Power BI Desktop**, click **`Refresh`** (if data changed), and press **`Ctrl+S`** to persist the local `.pbi/cache.abf`. You can optionally use **File → Save as → `.pbix`** when sharing a standalone snapshot.

### Changing the Data Folder Path

If you clone the repo to another directory, update the semantic model's **`DataFolderPath`** Power Query parameter in Power BI Desktop (**Transform data → Edit parameters**) or in `powerbi/LogisticsControlTower.SemanticModel/definition/expressions.tmdl`.

### Regenerating & Validating Report Visuals

```powershell
.\.venv\Scripts\python.exe scripts/build_powerbi_report.py
powerbi-report-author validate "powerbi/LogisticsControlTower.Report" --pretty
```

## Azure Synapse (`lct_dw`) Import Mode Notes

For local development and demos, this project runs at **`$0`** against `powerbi/data/` while Azure Synapse Dedicated SQL Pool `lct_dw` (`DW100c`) stays **Paused**.

To point the semantic model at Azure Synapse when needed:
1. **Resume** `lct_dw` in Azure Portal / CLI.
2. Switch the Power Query table partitions (`Shipments`, `Live Exceptions`, `Carrier`, `Port`, `Lane`) to the Synapse SQL endpoint (`Import` mode, using `mart_*` and `vw_*_live` views).
3. **Refresh** in Power BI Desktop and save (`Ctrl+S` or export `.pbix`).
4. **Pause** `lct_dw` immediately after refresh finishes to stop billing.
