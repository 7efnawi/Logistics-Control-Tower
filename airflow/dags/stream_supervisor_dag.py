"""
DAG 1: Stream supervisor
The Spark stream runs 24/7, so Airflow does NOT run it per batch.
Every 10 minutes this DAG checks that the stream is alive (its heartbeat file is fresh).
If not: restart the job and send an alert.

Why the heartbeat and not the Silver tables: a healthy stream with no new events does not
touch silver/, so a freshness check on the tables would restart a healthy job. spark/stream_job.py
refreshes data/_heartbeat/stream_job.txt every 30 seconds while its query is active.
"""
import html
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils import timezone

try:
    from alert_utils import send_alert_email
except ImportError:
    from airflow.dags.alert_utils import send_alert_email

# Default fallback values (resolved at task runtime, never at DAG parse time)
# Heartbeat file written by spark/stream_job.py (see spark/config.py HEARTBEAT).
# The Variable is still called `stream_output_path`; a directory also works (newest file inside is used).
DEFAULT_STREAM_OUTPUT_PATH = "/opt/airflow/data/_heartbeat/stream_job.txt"

# The real start command is:
#   cd /opt/airflow && nohup python -m spark.stream_job > /opt/airflow/logs/stream_job.log 2>&1 < /dev/null &
# but the official Airflow image has no Java/PySpark, so it cannot run here yet. Until the team
# builds a custom image (or starts the job elsewhere), the default only logs a clear message.
# Set the Airflow Variable `stream_restart_cmd` to the real command once it can run.
# In Azure, use an async Synapse/Livy trigger instead.
DEFAULT_STREAM_RESTART_CMD = (
    "echo 'WARNING: no restart command configured. spark.stream_job needs Java 17 + PySpark, "
    "which the Airflow image does not have. Set the Variable stream_restart_cmd.'"
)
# The job refreshes the heartbeat every 30s, so 5 minutes of silence means it is down.
DEFAULT_MAX_AGE_MINUTES = "5"


def _newest_mtime(p: Path) -> float:
    """mtime of a file, or of the newest file inside a directory (0 if none)."""
    if p.is_file():
        return p.stat().st_mtime
    return max((f.stat().st_mtime for f in p.rglob("*") if f.is_file()), default=0)


def check_stream_health():
    """Return the next task id: healthy -> 'stream_ok', otherwise -> 'restart_stream'."""
    output_path = Variable.get("stream_output_path", default_var=DEFAULT_STREAM_OUTPUT_PATH)
    max_age_minutes = int(Variable.get("stream_max_age_minutes", default_var=DEFAULT_MAX_AGE_MINUTES))

    p = Path(output_path)
    if not p.exists():
        print(f"{output_path} does not exist: stream considered down")
        return "restart_stream"
    newest = _newest_mtime(p)
    if newest == 0:
        print(f"no files found under {output_path}: stream considered down")
        return "restart_stream"
    age_min = (time.time() - newest) / 60
    print(f"newest heartbeat/output is {age_min:.1f} minutes old (max allowed: {max_age_minutes}m)")
    return "stream_ok" if age_min <= max_age_minutes else "restart_stream"


def send_alert(**context):
    now = timezone.utcnow().isoformat()
    run_id = html.escape(str(context.get("run_id", "n/a")))
    print("ALERT: stream was down and has been restarted at", now)
    send_alert_email(
        subject="[Logistics Control Tower] Stream was down and has been restarted",
        html_content=(
            "<p>The stream supervisor found no fresh output and ran the restart command.</p>"
            f"<p>Time (UTC): {html.escape(now)}</p>"
            f"<p>DAG run: {run_id}</p>"
        ),
    )


with DAG(
    dag_id="stream_supervisor",
    start_date=datetime(2026, 11, 1),
    schedule=timedelta(minutes=10),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "person1", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["stream", "supervisor"],
) as dag:
    check = BranchPythonOperator(task_id="check_stream_health", python_callable=check_stream_health)
    ok = EmptyOperator(task_id="stream_ok")
    restart = BashOperator(
        task_id="restart_stream",
        bash_command="{{ var.value.get('stream_restart_cmd', params.default_cmd) }}",
        params={"default_cmd": DEFAULT_STREAM_RESTART_CMD},
        execution_timeout=timedelta(minutes=2),
    )
    alert = PythonOperator(task_id="send_alert", python_callable=send_alert)

    check >> [ok, restart]
    restart >> alert
