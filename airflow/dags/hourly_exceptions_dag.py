"""
DAG 3: Hourly exceptions
Run the exception report (at risk / stuck / silent) and send SLA alerts.
"""
import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils import timezone

from alert_utils import send_alert_email

DEFAULT_SLA_MIN_COUNT = "1"


def _parse_report_counts(raw):
    """Parse the report's last output line if it is a JSON object like
    {"at_risk": 3, "stuck": 1, "silent": 0}. Return {} if it is anything else."""
    try:
        data = json.loads(raw) if isinstance(raw, str) else {}
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def send_sla_alerts(**context):
    now = timezone.utcnow().isoformat()
    print("SLA check done at", now)

    raw = context["ti"].xcom_pull(task_ids="run_exception_report")
    counts = _parse_report_counts(raw)
    if not counts:
        # The report task is still a placeholder (Person 5), so there is nothing to alert on yet.
        print("No exception counts from run_exception_report yet; no SLA alert sent.")
        return

    keys = ("at_risk", "stuck", "silent")
    total = sum(int(counts.get(k, 0) or 0) for k in keys)
    min_count = int(Variable.get("sla_alert_min_count", default_var=DEFAULT_SLA_MIN_COUNT))
    if total < min_count:
        print(f"Exceptions total {total} < threshold {min_count}; no SLA alert.")
        return

    rows = "".join(f"<li>{k}: {int(counts.get(k, 0) or 0)}</li>" for k in keys)
    send_alert_email(
        subject=f"[Logistics Control Tower] SLA alert: {total} shipment exceptions",
        html_content=f"<p>Hourly exception report ({now} UTC):</p><ul>{rows}</ul>",
    )


with DAG(
    dag_id="hourly_exceptions",
    start_date=datetime(2026, 11, 1),
    schedule="0 * * * *",   # every hour
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "person1", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["exceptions", "hourly"],
) as dag:
    report = BashOperator(
        task_id="run_exception_report",
        bash_command="echo 'TODO (person 5): run sql/exception_report.sql'",
    )
    alerts = PythonOperator(task_id="send_sla_alerts", python_callable=send_sla_alerts)

    report >> alerts
