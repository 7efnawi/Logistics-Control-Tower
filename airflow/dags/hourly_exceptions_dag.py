"""
DAG 3: Hourly exceptions
Run the exception report (at risk / stuck / silent) and send SLA alerts.
"""
import html
import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils import timezone

try:
    from alert_utils import send_alert_email
except ImportError:
    from airflow.dags.alert_utils import send_alert_email

DEFAULT_SLA_MIN_COUNT = 1
COUNT_KEY_ALIASES = (
    ("at_risk", ("at_risk", "at_risk_count")),
    ("stuck", ("stuck", "stuck_count")),
    ("silent", ("silent", "silent_count")),
)


def _coerce_non_neg_int(value, default: int = 0) -> int:
    """Safely parse a non-negative integer count without accepting booleans."""
    if value is None or isinstance(value, bool):
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(0, parsed)


def _parse_report_counts(raw):
    """Parse the report's last output line if it is a JSON object containing exception counts.

    Supports both short keys (`at_risk`, `stuck`, `silent`) and Role 5 summary keys
    (`at_risk_count`, `stuck_count`, `silent_count`). Return {} if invalid or unmatched.
    """
    try:
        data = json.loads(raw) if isinstance(raw, str) else {}
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}

    normalized = {}
    for canonical_key, aliases in COUNT_KEY_ALIASES:
        for alias in aliases:
            if alias in data:
                normalized[canonical_key] = _coerce_non_neg_int(data.get(alias))
                break
    return normalized


def send_sla_alerts(**context):
    now = timezone.utcnow().isoformat()
    print("SLA check done at", now)

    raw = context["ti"].xcom_pull(task_ids="run_exception_report")
    counts = _parse_report_counts(raw)
    if not counts:
        # The report task is still a placeholder (Person 5), so there is nothing to alert on yet.
        print("No exception counts from run_exception_report yet; no SLA alert sent.")
        return

    normalized_counts = [(k, _coerce_non_neg_int(counts.get(k))) for k, _ in COUNT_KEY_ALIASES]
    total = sum(count for _, count in normalized_counts)
    raw_min = Variable.get("sla_alert_min_count", default_var=str(DEFAULT_SLA_MIN_COUNT))
    min_count = _coerce_non_neg_int(raw_min, default=DEFAULT_SLA_MIN_COUNT)
    if total < min_count:
        print(f"Exceptions total {total} < threshold {min_count}; no SLA alert.")
        return

    rows = "".join(f"<li>{html.escape(k)}: {count}</li>" for k, count in normalized_counts)
    send_alert_email(
        subject=f"[Logistics Control Tower] SLA alert: {total} shipment exceptions",
        html_content=f"<p>Hourly exception report ({html.escape(now)} UTC):</p><ul>{rows}</ul>",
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
