"""
DAG 2: Daily batch
refresh master data -> load daily facts to the Dedicated pool -> dbt run -> dbt test
Each command runs its owner's component: simulator refresh, Spark daily_facts, local DuckDB /
Synapse dedicated-pool load, then dbt run + dbt test.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="daily_batch",
    start_date=datetime(2026, 11, 1),
    schedule="0 2 * * *",   # every day at 02:00
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "person1", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["batch", "daily"],
) as dag:
    refresh_master = BashOperator(
        task_id="refresh_master_data",
        # Local mode requires simulator master JSON files under <data>/bronze/batch/.
        # Synapse mode logs local files if present, or skips so ADLS/lct_dw runs proceed.
        bash_command=(
            "set -euo pipefail; "
            "TARGET='{{ var.value.get(\"dbt_target\", \"local\") }}'; "
            "BATCH_DIR=\"${TOWER_DATA_DIR:-/opt/airflow/data}/bronze/batch\"; "
            "case \"$TARGET\" in "
            "  local|synapse) ;; "
            "  *) echo \"ERROR: Invalid dbt_target '$TARGET' (expected 'local' or 'synapse').\" >&2; exit 1 ;; "
            "esac; "
            "for stem in carriers ports shipments; do "
            "  file=\"$BATCH_DIR/$stem.json\"; "
            "  if [ ! -s \"$file\" ]; then "
            "    if [ \"$TARGET\" = 'local' ]; then "
            "      echo \"ERROR: missing or empty $file (run simulator/generate.py first)\" >&2; "
            "      exit 1; "
            "    fi; "
            "    echo \"INFO: dbt_target=synapse — skipping missing local $BATCH_DIR (ADLS/lct_dw mode).\"; "
            "    exit 0; "
            "  fi; "
            "  echo \"$stem.json OK ($(wc -l < \"$file\") rows)\"; "
            "done; "
            "echo 'master data present'"
        ),
    )
    daily_facts = BashOperator(
        task_id="build_daily_facts",
        env={
            "PYTHONPATH": "/opt/airflow",
        },
        append_env=True,
        bash_command=(
            "set -euo pipefail; "
            "export TOWER_DATA_DIR=\"${TOWER_DATA_DIR:-/opt/airflow/data}\"; "
            "TARGET='{{ var.value.get(\"dbt_target\", \"local\") }}'; "
            "case \"$TARGET\" in "
            "  local) "
            "    if python -c 'import pyspark, delta' >/dev/null 2>&1 && command -v java >/dev/null 2>&1; then "
            "      python /opt/airflow/spark/daily_facts.py --allow-missing-events; "
            "    else "
            "      echo 'INFO: PySpark/Java not installed in Airflow worker; skipping Spark daily_facts (load_local_sample.py will build local DuckDB & Parquet).'; "
            "    fi ;; "
            "  synapse) "
            "    CONFIRMED='{{ var.value.get(\"synapse_spark_confirmed\", var.value.get(\"synapse_load_confirmed\", \"false\")) }}'; "
            "    if [ \"$CONFIRMED\" != \"true\" ]; then "
            "      echo 'ERROR: Synapse Spark batch not confirmed. Run spark/daily_facts.py on spark01 and set Airflow Variable synapse_spark_confirmed=true (or synapse_load_confirmed=true).' >&2; "
            "      exit 1; "
            "    fi; "
            "    echo 'Synapse Spark Gold Parquet confirmed; proceeding to load_facts_to_dedicated_pool.' ;; "
            "  *) echo \"ERROR: Invalid dbt_target '$TARGET' (expected 'local' or 'synapse').\" >&2; exit 1 ;; "
            "esac"
        ),
    )
    load_pool = BashOperator(
        task_id="load_facts_to_dedicated_pool",
        env={"DUCKDB_PATH": "/opt/airflow/data/local_warehouse.duckdb"},
        append_env=True,
        bash_command=(
            "set -euo pipefail; "
            "TARGET='{{ var.value.get(\"dbt_target\", \"local\") }}'; "
            "case \"$TARGET\" in "
            "  local) "
            "    if python -c 'import pyspark, delta' >/dev/null 2>&1 && command -v java >/dev/null 2>&1; then "
            "      python /opt/airflow/scripts/load_local_sample.py --skip-parquet; "
            "    else "
            "      python /opt/airflow/scripts/load_local_sample.py; "
            "    fi ;; "
            "  synapse) "
            "    CONFIRMED='{{ var.value.get(\"synapse_load_confirmed\", \"false\") }}'; "
            "    if [ \"$CONFIRMED\" != \"true\" ]; then "
            "      echo 'ERROR: Synapse load not confirmed. Run sql/synapse/02_dedicated_pool_load.sql on lct_dw and set Airflow Variable synapse_load_confirmed=true.'; "
            "      exit 1; "
            "    fi; "
            "    echo 'Synapse Gold load confirmed; proceeding to dbt_run.' ;; "
            "  *) echo \"ERROR: Invalid dbt_target '$TARGET' (expected 'local' or 'synapse').\"; exit 1 ;; "
            "esac"
        ),
    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        env={"DUCKDB_PATH": "/opt/airflow/data/local_warehouse.duckdb"},
        append_env=True,
        bash_command=(
            "set -euo pipefail; "
            "TARGET='{{ var.value.get(\"dbt_target\", \"local\") }}'; "
            "case \"$TARGET\" in "
            "  local|synapse) dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target \"$TARGET\" ;; "
            "  *) echo \"ERROR: Invalid dbt_target '$TARGET' (expected 'local' or 'synapse').\"; exit 1 ;; "
            "esac"
        ),
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        env={"DUCKDB_PATH": "/opt/airflow/data/local_warehouse.duckdb"},
        append_env=True,
        bash_command=(
            "set -euo pipefail; "
            "TARGET='{{ var.value.get(\"dbt_target\", \"local\") }}'; "
            "case \"$TARGET\" in "
            "  local) dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target local ;; "
            "  synapse) dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target synapse --exclude-resource-type unit_test ;; "
            "  *) echo \"ERROR: Invalid dbt_target '$TARGET' (expected 'local' or 'synapse').\"; exit 1 ;; "
            "esac"
        ),
    )

    refresh_master >> daily_facts >> load_pool >> dbt_run >> dbt_test
