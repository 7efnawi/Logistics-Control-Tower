import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DAILY_DAG_PATH = ROOT / "airflow" / "dags" / "daily_dag.py"
SYNAPSE_LOAD_SQL_PATH = ROOT / "sql" / "synapse" / "02_dedicated_pool_load.sql"


def test_daily_dag_build_daily_facts_wired_and_valid_python():
    src = DAILY_DAG_PATH.read_text(encoding="utf-8")
    ast.parse(src, filename=str(DAILY_DAG_PATH))

    assert "TODO (person 3)" not in src
    assert "/opt/airflow/spark/daily_facts.py --allow-missing-events" in src
    assert '"PYTHONPATH": "/opt/airflow"' in src
    assert '"TOWER_DATA_DIR": "/opt/airflow/data"' not in src
    assert "TOWER_DATA_DIR:-/opt/airflow/data" in src
    assert "--skip-parquet" in src
    assert "synapse_spark_confirmed" in src
    assert "synapse_load_confirmed" in src


def test_synapse_load_sql_enables_dimension_parquet_loads_safely():
    sql = SYNAPSE_LOAD_SQL_PATH.read_text(encoding="utf-8")
    # Strip SQL block comments and line comments before checking active statements
    uncommented = re.sub(r"/\*.*?\*/", "", sql, flags=re.S)
    uncommented = re.sub(r"--.*?$", "", uncommented, flags=re.M)

    assert "gold/dim_carriers/*.parquet" in uncommented
    assert "gold/dim_ports/*.parquet" in uncommented
    assert re.search(r"(?is)COPY\s+INTO\s+raw\.carriers_stg", uncommented)
    assert re.search(r"(?is)COPY\s+INTO\s+raw\.ports_stg", uncommented)
    assert "THROW 50001" in uncommented
    assert "THROW 50002" in uncommented

    # Synapse T-SQL guardrail: never put TRUNCATE TABLE inside BEGIN TRANSACTION ... COMMIT TRANSACTION
    for block in re.findall(r"(?is)BEGIN\s+TRANSACTION;(.*?)COMMIT\s+TRANSACTION;", uncommented):
        assert "TRUNCATE" not in block.upper()
