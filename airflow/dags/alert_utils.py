"""
Shared e-mail alert helper for the Airflow DAGs (Role 1).

- Recipients come from the Airflow Variable `alert_email_to` (comma-separated).
- SMTP settings come from the environment (AIRFLOW__SMTP__SMTP_*), set in airflow/.env
  and passed through docker-compose.yaml. No credentials live in the code.
- If the recipient or the SMTP host is missing (typical for local runs), the alert is
  skipped with a log line and the task continues without failing.
"""
import os

from airflow.models import Variable
from airflow.utils.email import send_email

SKIP_MESSAGE = "[ALERT EMAIL SKIPPED - NO SMTP CONFIG]"


def send_alert_email(subject: str, html_content: str) -> bool:
    """Send an alert e-mail. Return True if sent, False if skipped."""
    recipients = (Variable.get("alert_email_to", default_var="") or "").strip()
    smtp_host = (os.environ.get("AIRFLOW__SMTP__SMTP_HOST") or "").strip()

    if not recipients or not smtp_host:
        print(
            f"{SKIP_MESSAGE} recipient_set={bool(recipients)} smtp_host_set={bool(smtp_host)} "
            f"subject={subject!r}"
        )
        return False

    send_email(to=recipients, subject=subject, html_content=html_content)
    print(f"Alert e-mail sent to {recipients}: {subject!r}")
    return True
