# Demo & QA Screenshots (`docs/screenshots/`)

Place captured screenshots from the **Days 19–20 Dry-Run** and **Day 21 Final Demo** in separate session subfolders (`dry_run/` and `final/`) so Final Demo evidence never overwrites Dry-Run captures, matching [demo_script.md](../demo_script.md) and [qa_report.md](../qa_report.md). Keep screenshots tightly cropped/lightweight if committing to Git.

| Filename (under `dry_run/` or `final/`) | Proof Point | Where to Capture |
|---|---|---|
| `01_late_events_vw_shipment_status.png` | Proof 1: `vw_shipment_status_live` + `vw_shipment_events_live` showing `delivered` unaffected by late `at_port` event + `test_late_events.py` pass | Synapse Studio (`lct_live`) / terminal |
| `02_early_at_risk_flagging.png` | Proof 2: Active shipments flagged `at_risk = 1` (`ETA > promised_date`) before `promised_date` | Synapse Studio (`lct_live`) |
| `03_carrier_scorecards_3months.png` | Proof 3: `marts.mart_carrier_scorecards` over ≥ 3 months (`FastLine` vs. `SlowWave`) | Synapse Studio (`lct_dw`) |
| `04_exception_report_and_airflow.png` | Proof 4: `sql/exception_report.sql` (`At risk`, `Stuck`, `Silent`) + Airflow DAGs (`hourly_exceptions`, `daily_batch`, `stream_supervisor`) | Synapse Studio (`lct_live`) & Airflow UI |
| `05_local_qa_tests.png` | Optional: Local `$0` QA & `dbt build --target local` passing output | Local terminal |

## Captured Dry-Run Evidence (`dry_run/`)

| File | Coverage | Status |
|---|---|---|
| [01_simulator_backfill.png](dry_run/01_simulator_backfill.png) | Role 1: 100-day backfill (`600` shipments, `3000` events, `22043` pings) | Captured |
| [02_local_load_duckdb.png](dry_run/02_local_load_duckdb.png) | Local loader: DuckDB `raw.*` + Gold Parquet (`600` facts) | Captured |
| [03_carrier_scorecards_3months.png](dry_run/03_carrier_scorecards_3months.png) | Proof 3 (DuckDB): `mart_carrier_scorecards` over 5 months (`C1` vs `C4`) | Captured |
| [05_local_qa_tests.png](dry_run/05_local_qa_tests.png) | Proof 5: `dbt build --target local` (`PASS=64`, 51 data + 5 unit tests) | Captured |
| [airflow_daily_batch_success.png](dry_run/airflow_daily_batch_success.png) | Proof 4 (Airflow half): `daily_batch` DAG all 5 tasks green | Captured |
| [airflow_dag_run_log.png](dry_run/airflow_dag_run_log.png) | Proof 4 support: `airflow dags test daily_batch` task-by-task log | Captured |
| [airflow_dags_list.png](dry_run/airflow_dags_list.png) | Proof 4 support: all 3 DAGs (`daily_batch`, `hourly_exceptions`, `stream_supervisor`) parsed | Captured |
| [spark_daily_facts.png](dry_run/spark_daily_facts.png) | Role 3: Spark batch `daily_facts.py` (`facts=600`, `delivered=581`) | Captured |
| [pytest_74_tests.png](dry_run/pytest_74_tests.png) | QA & Spark suite: `pytest -q` (`74 passed`) | Captured |

> **Pending Azure captures (`final/`):** `01_late_events_vw_shipment_status.png`, `02_early_at_risk_flagging.png`, Azure `lct_dw` `03_carrier_scorecards_3months.png`, and Synapse `lct_live` `exception_report.sql` half of `04_exception_report_and_airflow.png`.
