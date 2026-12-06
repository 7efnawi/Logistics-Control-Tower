"""
Shared e-mail alert helper for the Airflow DAGs (Role 1).

- Recipients come from the Airflow Variable `alert_email_to` (comma-separated).
- SMTP settings come from the environment (AIRFLOW__SMTP__SMTP_*), set in airflow/.env
  and passed through docker-compose.yaml. No credentials live in the code.
- If the recipient or the SMTP host is missing (typical for local runs), the alert is
  skipped with a log line and the task continues without failing.
- Always enforces TLS certificate and hostname verification via ssl.create_default_context()
  for both STARTTLS (port 587) and implicit TLS (port 465).
"""
from email.message import EmailMessage
import os
import smtplib
import ssl

from airflow.models import Variable

SKIP_MESSAGE = "[ALERT EMAIL SKIPPED - NO SMTP CONFIG]"
DEFAULT_SMTP_PORT = 587
DEFAULT_SMTP_TIMEOUT_SECONDS = 30


def _env_flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def send_alert_email(subject: str, html_content: str) -> bool:
    """Send an alert e-mail with verified TLS. Return True if sent, False if skipped."""
    recipients_raw = (Variable.get("alert_email_to", default_var="") or "").strip()
    recipient_list = [addr.strip() for addr in recipients_raw.split(",") if addr.strip()]
    smtp_host = (os.environ.get("AIRFLOW__SMTP__SMTP_HOST") or "").strip()

    if not recipient_list or not smtp_host:
        print(
            f"{SKIP_MESSAGE} recipient_set={bool(recipient_list)} smtp_host_set={bool(smtp_host)} "
            f"subject={subject!r}"
        )
        return False

    smtp_port = int((os.environ.get("AIRFLOW__SMTP__SMTP_PORT") or str(DEFAULT_SMTP_PORT)).strip())
    smtp_user = (os.environ.get("AIRFLOW__SMTP__SMTP_USER") or "").strip()
    smtp_password = os.environ.get("AIRFLOW__SMTP__SMTP_PASSWORD") or ""
    mail_from = (os.environ.get("AIRFLOW__SMTP__SMTP_MAIL_FROM") or "airflow@example.com").strip()
    use_ssl = _env_flag("AIRFLOW__SMTP__SMTP_SSL", smtp_port == 465)
    use_starttls = _env_flag("AIRFLOW__SMTP__SMTP_STARTTLS", not use_ssl)

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = mail_from
    msg["To"] = ", ".join(recipient_list)
    msg.set_content(html_content, subtype="html")

    tls_context = ssl.create_default_context()
    if use_ssl:
        with smtplib.SMTP_SSL(
            smtp_host, smtp_port, timeout=DEFAULT_SMTP_TIMEOUT_SECONDS, context=tls_context
        ) as server:
            if smtp_user and smtp_password:
                server.login(smtp_user, smtp_password)
            server.send_message(msg)
    else:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=DEFAULT_SMTP_TIMEOUT_SECONDS) as server:
            server.ehlo()
            if use_starttls:
                server.starttls(context=tls_context)
                server.ehlo()
            if smtp_user and smtp_password:
                server.login(smtp_user, smtp_password)
            server.send_message(msg)

    print(f"Alert e-mail sent to {', '.join(recipient_list)}: {subject!r}")
    return True
