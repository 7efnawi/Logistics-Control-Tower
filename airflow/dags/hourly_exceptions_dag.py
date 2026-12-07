"""
DAG 3: Hourly exceptions
Run the exception report (at risk / stuck / silent) and send SLA alerts.
"""
import html
import json
import os
import shutil
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import Variable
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


def _execute_exception_report() -> dict[str, int] | None:
    """Execute Role 5's `sql/exception_report.sql` via sqlcmd and return the summary counts.

    Connects to Synapse **Serverless SQL** (`lct_live` on `*-ondemand.sql.azuresynapse.net`),
    NOT the Dedicated Pool (`lct_dw` used by dbt). Reads the connection from the
    `SYNAPSE_SERVERLESS_*` environment variables (documented in `airflow/.env.example`).
    Returns None when the warehouse or the `sqlcmd` client is unavailable, so the caller
    can degrade gracefully instead of failing the DAG.
    """
    server = os.environ.get("SYNAPSE_SERVERLESS_SERVER")
    user = os.environ.get("SYNAPSE_SERVERLESS_USER")
    password = os.environ.get("SYNAPSE_SERVERLESS_PASSWORD")
    database = os.environ.get("SYNAPSE_SERVERLESS_DB", "lct_live")
    if not (server and user and password) or not shutil.which("sqlcmd"):
        return None
    sql_file = Path(__file__).resolve().parents[1] / "sql" / "exception_report.sql"
    if not sql_file.exists():
        return None

    # -h -1 = no headers, -s , = comma separator, -W = trim trailing spaces.
    # The summary row is the last line: at_risk_count,stuck_count,silent_count,total_exceptions
    cmd = [
        "sqlcmd",
        "-S", server,
        "-d", database,
        "-U", user,
        "-P", password,
        "-h", "-1",
        "-s", ",",
        "-W",
        "-i", str(sql_file),
    ]
    completed = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        return None
    lines = [ln.strip() for ln in completed.stdout.splitlines() if ln.strip()]
    if not lines:
        return None
    parts = lines[-1].split(",")
    if len(parts) != 4:
        return None
    return {
        "at_risk_count": _coerce_non_neg_int(parts[0]),
        "stuck_count": _coerce_non_neg_int(parts[1]),
        "silent_count": _coerce_non_neg_int(parts[2]),
        "total_exceptions": _coerce_non_neg_int(parts[3]),
    }


def run_exception_report(**context):
    """Run the hourly exception report and push summary counts as JSON to XCom.

    Executes `sql/exception_report.sql` (Role 5) against the configured Synapse
    **Serverless SQL** warehouse (`lct_live`) and returns the summary counts
    (`at_risk_count`, `stuck_count`, `silent_count`, `total_exceptions`) as a
    JSON string, which is the exact structure `send_sla_alerts` parses from XCom.

    When the warehouse is unavailable (local dev with `lct_dw` paused, or the
    Synapse connection env vars / `sqlcmd` client are missing), returns zero
    counts and logs the degradation. `send_sla_alerts` treats zero/missing
    counts as "no alert", so the DAG never fails because of a missing warehouse.
    No credentials are embedded here; all connection details come from the
    environment.
    """
    counts = {"at_risk_count": 0, "stuck_count": 0, "silent_count": 0, "total_exceptions": 0}
    try:
        parsed = _execute_exception_report()
        if parsed:
            counts = parsed
    except Exception as exc:  # noqa: BLE001 - degrade gracefully, never fail the DAG
        print(f"run_exception_report: warehouse unavailable ({exc!r}); sending zero counts")
    return json.dumps(counts)


with DAG(
    dag_id="hourly_exceptions",
    start_date=datetime(2026, 11, 1),
    schedule="0 * * * *",   # every hour
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "person1", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["exceptions", "hourly"],
) as dag:
    report = PythonOperator(
        task_id="run_exception_report",
        python_callable=run_exception_report,
    )
    alerts = PythonOperator(task_id="send_sla_alerts", python_callable=send_sla_alerts)

    report >> alerts
