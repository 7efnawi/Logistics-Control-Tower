# Role 3 — Part 1: Spark Session Factory, Schemas & Local/ADLS IO Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `spark/common.py` with explicit PySpark schemas, local vs. Azure ADLS Gen2 path resolution, and a Delta-configured `SparkSession` factory so Role 3's ETA enrichment and Gold batch jobs share one clean IO seam.

**Architecture:** `LakehousePaths` resolves `bronze/`, `silver/`, and `gold/` paths uniformly for `--env local` (local `data/` directory) or `--env azure` (`abfss://<container>@adlslogisticsdepi19.dfs.core.windows.net/`). `build_spark_session()` configures Delta Lake `3.2.0` extensions and `PYSPARK_PYTHON` on Windows. Explicit `StructType` schemas enforce contract parity with `simulator/generate.py` and `docs/data_contract.md`.

**Tech Stack:** PySpark `3.5.1`, Delta Lake `3.2.0`, Python `3.11.9`, `pytest==8.3.4`.

**Spec:** [2026-12-06-role3-spark-batch-master-plan.md](./2026-12-06-role3-spark-batch-master-plan.md) & [data_contract.md](../data_contract.md)

## Global Constraints

- **Explicit Schemas:** Streaming and batch readers MUST use explicit `StructType` schemas (no `inferSchema=True`).
- **Local/Azure Parity:** `LakehousePaths` must isolate storage prefixes so business logic in Parts 2–3 never hardcodes `data/` or `abfss://` URLs.
- **No Unverified Claims:** Report exact verification scope (`py_compile` locally if Python 3.11 `.venv` / PySpark is not installed on the current host).

---

### Task 1: Create `spark/__init__.py` and `spark/common.py`

**Files:**
- Create: `spark/__init__.py`
- Create: `spark/common.py`
- Reference: `simulator/generate.py:32-83`
- Reference: `docs/data_contract.md:10-77`

**Interfaces:**
- Produces:
  - `LakehousePaths(env: str, base_dir: str | Path = "data", storage_account: str = "adlslogisticsdepi19")` with properties `bronze_batch`, `bronze_stream_events`, `bronze_stream_gps`, `silver_shipment_events`, `silver_shipment_status`, `silver_last_ping`, `gold_daily_shipment_facts`, `gold_dim_carriers`, `gold_dim_ports`.
  - Schemas: `CARRIERS_SCHEMA`, `PORTS_SCHEMA`, `SHIPMENTS_SCHEMA`, `STATUS_EVENTS_SCHEMA`, `GPS_PINGS_SCHEMA`.
  - `build_spark_session(app_name: str = "lct-spark-batch", master: str | None = None)`
  - `read_jsonl(spark, path: str, schema: StructType)` / `read_delta(spark, path: str)` / `write_parquet(df, path: str, mode: str = "overwrite")`

- [ ] **Step 1: Write `spark/__init__.py` and `spark/common.py`**
  Implement `LakehousePaths`, explicit `StructType` schemas matching `simulator/generate.py` and `docs/data_contract.md`, `build_spark_session()` with `delta.configure_spark_with_delta_lake`, and clean IO helpers.
- [ ] **Step 2: Verify syntax**
  Run `python -m py_compile spark/__init__.py spark/common.py`.

---

### Task 2: Create Unit Tests (`tests/spark/test_common.py`)

**Files:**
- Create: `tests/spark/__init__.py`
- Create: `tests/spark/test_common.py`

- [ ] **Step 1: Write `tests/spark/test_common.py`**
  Test `LakehousePaths` for both `local` and `azure` modes, invalid `env` error handling, and schema field names/order against `docs/data_contract.md`. Also include a Delta/Parquet integration test gated on `pyspark` availability (`pytest.importorskip("pyspark")`).
- [ ] **Step 2: Verify syntax & run tests where available**
  Run `python -m py_compile tests/spark/test_common.py` (and `pytest tests/spark/test_common.py -v` in Python 3.11 `.venv`).
