# Demo & QA Screenshots (`docs/screenshots/`)

Place captured screenshots from the **Days 19–20 Dry-Run** and **Day 21 Final Demo** in separate session subfolders (`dry_run/` and `final/`) so Final Demo evidence never overwrites Dry-Run captures, matching [demo_script.md](../demo_script.md) and [qa_report.md](../qa_report.md). Keep screenshots tightly cropped/lightweight if committing to Git.

| Filename (under `dry_run/` or `final/`) | Proof Point | Where to Capture |
|---|---|---|
| `01_late_events_vw_shipment_status.png` | Proof 1: `vw_shipment_status_live` + `vw_shipment_events_live` showing `delivered` unaffected by late `at_port` event + `test_late_events.py` pass | Synapse Studio (`lct_live`) / terminal |
| `02_early_at_risk_flagging.png` | Proof 2: Active shipments flagged `at_risk = 1` (`ETA > promised_date`) before `promised_date` | Synapse Studio (`lct_live`) |
| `03_carrier_scorecards_3months.png` | Proof 3: `marts.mart_carrier_scorecards` over ≥ 3 months (`FastLine` vs. `SlowWave`) | Synapse Studio (`lct_dw`) |
| `04_exception_report_and_airflow.png` | Proof 4: `sql/exception_report.sql` (`At risk`, `Stuck`, `Silent`) + Airflow DAGs (`hourly_exceptions`, `daily_batch`, `stream_supervisor`) | Synapse Studio (`lct_live`) & Airflow UI |
| `05_local_qa_tests.png` | Optional: Local `$0` QA & `dbt build --target local` passing output | Local terminal |
