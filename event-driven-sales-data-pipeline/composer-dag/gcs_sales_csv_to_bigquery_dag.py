"""
Event-based pipeline (Dataproc Serverless version): GCS CSV -> per-file BigQuery tables -> consolidated table -> GCS archive.

Flow:
    start_pipeline
      -> wait_for_all_files_to_arrive  (one DAG run per upload burst; waits until uploads go quiet, then closes the burst)
      -> send_start_email        (files arrived / new / modified)
      -> trigger_dataproc_serverless_job       (submits the PySpark job to Dataproc Serverless: load,
                                  de-duplicate, merge, archive, audit, metadata)
      -> send_completion_email   (duplicates, BigQuery tables, full picture)
      -> end_pipeline

Triggered by the Cloud Run function (main.py) through the Airflow REST API on every
OBJECT_FINALIZE event, and also by the daily schedule as a safety net.

Place config.yaml beside this DAG in the Composer dags/ folder.
Emails are sent directly over SMTP (Gmail), so no Composer email backend is needed.
"""

import base64
import hashlib
import html
import json
import logging
import os
import re
import smtplib
import ssl
import time
from datetime import datetime, timedelta, timezone
from email.header import Header
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import formataddr
from pathlib import Path
from zoneinfo import ZoneInfo

import pendulum
import yaml
from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from google.cloud import bigquery, storage


DAG_DIR = Path(__file__).resolve().parent
CONFIG_PATH = DAG_DIR / "config.yaml"

with CONFIG_PATH.open("r", encoding="utf-8") as config_file:
    CONFIG = yaml.safe_load(config_file)

DAG_ID = "gcs_sales_csv_to_bigquery_dataproc_sravani"
START_EMAIL_TASK_ID = "send_start_email"
WAIT_TASK_ID = "wait_for_all_files_to_arrive"
PROCESS_TASK_ID = "trigger_dataproc_serverless_job"
COMPLETION_EMAIL_TASK_ID = "send_completion_email"

PROJECT_ID = CONFIG["gcp"]["project_id"]
DATASET_ID = CONFIG["gcp"]["dataset_id"]
BQ_LOCATION = CONFIG["gcp"].get("location", "US")
BUCKET_NAME = CONFIG["gcs"]["bucket"]
SOURCE_PREFIX = CONFIG["gcs"]["source_prefix"].strip("/") + "/"
ARCHIVE_PREFIX = CONFIG["gcs"]["archive_prefix"].strip("/") + "/"
TIMEZONE = CONFIG["schedule"].get("timezone", "Asia/Kolkata")
TARGET_TABLE = CONFIG["bigquery"]["target_table"]
SOURCE_TABLE_PREFIX = CONFIG["bigquery"].get("source_table_prefix", "")
AUDIT_TABLE = CONFIG["bigquery"].get("audit_table", "audit_table")
METADATA_TABLE = CONFIG["bigquery"].get("metadata_table", "metadata_table")
SOURCE_SCHEMA = CONFIG["source_schema"]

# ---- Dataproc Serverless settings (config.yaml -> dataproc:)
DP = CONFIG.get("dataproc", {}) or {}
DATAPROC_REGION = DP.get("region", "us-east4")
DATAPROC_RUNTIME = str(DP.get("runtime_version", "1.2"))
DATAPROC_SERVICE_ACCOUNT = DP.get("service_account")
DATAPROC_SUBNET = DP.get("subnetwork_uri")
DATAPROC_SCRIPT_URI = DP.get("script_uri", f"gs://{CONFIG['gcs']['bucket']}/dataproc/scripts/sales_csv_batch_job.py")
DATAPROC_TEMP_BUCKET = DP.get("temp_bucket", CONFIG["gcs"]["bucket"])
DATAPROC_SUMMARY_PREFIX = DP.get("summary_prefix", "dataproc/summaries/").strip("/") + "/"
# Upload-burst batching (config.yaml -> batching:)
BATCHING = CONFIG.get("batching", {}) or {}
BATCH_QUIET_SECONDS = int(BATCHING.get("quiet_seconds", 30))        # no new upload for this long = burst is over
BATCH_MAX_WAIT_SECONDS = int(BATCHING.get("max_wait_seconds", 300))  # never wait longer than this
# Lock object the Cloud Run function keeps while a burst is open (must match LOCK_OBJECT in main.py).
LOCK_OBJECT = BATCHING.get("lock_object", "dataproc/locks/open_burst.json")
DATAPROC_TIMEOUT_MINUTES = int(DP.get("timeout_minutes", 120))
DATAPROC_PROPERTIES = DP.get("properties", {}) or {}
JOB_LOCAL_PATH = DAG_DIR / DP.get("local_script", "sales_csv_batch_job.py")

# ---- notification settings (config.yaml-> notification:)
NOTIFY = CONFIG.get("notification", {}) or {}
NOTIFY_ENABLED = NOTIFY.get("enabled", True)
EMAIL_TO = NOTIFY.get("email_to", []) or []
if isinstance(EMAIL_TO, str):
    EMAIL_TO = [EMAIL_TO]
# Event-based runs can fire after another run already processed the files.
# When True, runs that find no files do not send emails (avoids noise).
SKIP_EMAIL_WHEN_NO_FILES = NOTIFY.get("skip_when_no_files", True)
SMTP_CFG = NOTIFY.get("smtp", {}) or {}

EXPECTED_COLUMNS = [field["name"] for field in SOURCE_SCHEMA]
BQ_SCHEMA = [
    bigquery.SchemaField(field["name"], field["type"], mode=field.get("mode", "NULLABLE"))
    for field in SOURCE_SCHEMA
]

DATASET_FQN = f"{PROJECT_ID}.{DATASET_ID}"
TARGET_FQN = f"{DATASET_FQN}.{TARGET_TABLE}"
AUDIT_FQN = f"{DATASET_FQN}.{AUDIT_TABLE}"
METADATA_FQN = f"{DATASET_FQN}.{METADATA_TABLE}"

# Columns added to the audit table for the duplicate / change analysis.
AUDIT_EXTRA_COLUMNS = {
    "change_type": "STRING",
    "rows_inserted": "INT64",
    "rows_updated": "INT64",
    "duplicate_rows": "INT64",
    "blank_id_rows": "INT64",
    "cross_file_duplicate_ids": "INT64",
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


# =========================================================================== #
# Generic helpers
# =========================================================================== #
def list_source_blobs(storage_client) -> list:
    blobs = storage_client.list_blobs(BUCKET_NAME, prefix=SOURCE_PREFIX)
    csv_blobs = [
        blob for blob in blobs
        if not blob.name.endswith("/") and blob.name.lower().endswith(".csv")
    ]
    csv_blobs.sort(key=lambda blob: blob.name)  # stable ordering makes runs easier to audit
    return csv_blobs


def to_float(value):
    return float(value) if value is not None else None


# =========================================================================== #
# Table setup
# =========================================================================== #
def resolve_dataset_location(bq_client) -> None:
    """
    Use the real location of an existing dataset instead of the configured one, so a wrong
    gcp.location in the config cannot cause "Dataset ... was not found in location ...".
    """
    global BQ_LOCATION
    try:
        actual = bq_client.get_dataset(DATASET_FQN).location
        if actual and actual != BQ_LOCATION:
            logging.warning("Dataset %s is in %s, not %s; using %s", DATASET_FQN, actual, BQ_LOCATION, actual)
            BQ_LOCATION = actual
    except Exception:  # noqa: BLE001 - dataset does not exist yet: it is created below
        pass


def ensure_target_table(bq_client) -> None:
    """Create the dataset (if needed) and consolidated table."""
    resolve_dataset_location(bq_client)
    dataset = bigquery.Dataset(DATASET_FQN)
    dataset.location = BQ_LOCATION
    bq_client.create_dataset(dataset, exists_ok=True)

    ddl = f"""
    CREATE TABLE IF NOT EXISTS `{TARGET_FQN}` (
      `Transaction_ID` STRING,
      `Date` DATE,
      `Time` TIME,
      `Store_ID` STRING,
      `Store_Location` STRING,
      `Product_ID` STRING,
      `Product_Name` STRING,
      `Category` STRING,
      `Quantity` INT64,
      `Unit_Price` NUMERIC,
      `Discount_Percent` NUMERIC,
      `Total_Amount` NUMERIC,
      `Payment_Method` STRING,
      `Customer_Type` STRING,
      `Cashier_ID` STRING,
      transaction_datetime DATETIME,
      gross_amount NUMERIC,
      discount_amount NUMERIC,
      net_amount NUMERIC,
      source_file STRING,
      processed_at TIMESTAMP
    )
    """
    bq_client.query(ddl, location=BQ_LOCATION).result()


def ensure_audit_and_metadata_tables(bq_client) -> None:
    """Create the audit and metadata tables if they do not exist (and add new audit columns)."""
    audit_ddl = f"""
    CREATE TABLE IF NOT EXISTS `{AUDIT_FQN}` (
      audit_id STRING,
      run_id STRING,
      dag_id STRING,
      task_id STRING,
      logical_date TIMESTAMP,
      try_number INT64,
      source_file STRING,
      change_type STRING,
      status STRING,
      rows_loaded INT64,
      rows_inserted INT64,
      rows_updated INT64,
      rows_merged INT64,
      duplicate_rows INT64,
      blank_id_rows INT64,
      cross_file_duplicate_ids INT64,
      error_message STRING,
      started_at TIMESTAMP,
      ended_at TIMESTAMP,
      duration_seconds FLOAT64
    )
    PARTITION BY DATE(started_at)
    """
    metadata_ddl = f"""
    CREATE TABLE IF NOT EXISTS `{METADATA_FQN}` (
      run_id STRING,
      source_file STRING,
      file_name STRING,
      bucket STRING,
      size_bytes INT64,
      md5_hash STRING,
      gcs_generation STRING,
      content_type STRING,
      gcs_created_at TIMESTAMP,
      gcs_updated_at TIMESTAMP,
      bq_source_table STRING,
      target_table STRING,
      rows_loaded INT64,
      rows_merged INT64,
      load_status STRING,
      archive_path STRING,
      processed_at TIMESTAMP
    )
    PARTITION BY DATE(processed_at)
    """
    bq_client.query(audit_ddl, location=BQ_LOCATION).result()
    bq_client.query(metadata_ddl, location=BQ_LOCATION).result()

    # If the audit table was created by an earlier version, add the new columns.
    existing = {field.name for field in bq_client.get_table(AUDIT_FQN).schema}
    for column, column_type in AUDIT_EXTRA_COLUMNS.items():
        if column not in existing:
            bq_client.query(
                f"ALTER TABLE `{AUDIT_FQN}` ADD COLUMN IF NOT EXISTS {column} {column_type}",
                location=BQ_LOCATION,
            ).result()


# =========================================================================== #
# Arrival analysis: NEW vs MODIFIED vs UNCHANGED
# =========================================================================== #
def classify_arrivals(bq_client, csv_blobs: list) -> list:
    """
    NEW       - this object name was never processed successfully before
    MODIFIED  - processed before under the same name, but the content (MD5) changed
    UNCHANGED - processed before and re-uploaded with identical content
    """
    names = [blob.name for blob in csv_blobs]
    previous = {}
    if names:
        sql = f"""
        SELECT source_file,
               ARRAY_AGG(md5_hash ORDER BY processed_at DESC LIMIT 1)[OFFSET(0)] AS last_md5
        FROM `{METADATA_FQN}`
        WHERE load_status = 'SUCCESS' AND source_file IN UNNEST(@names)
        GROUP BY source_file
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ArrayQueryParameter("names", "STRING", names)]
        )
        for row in bq_client.query(sql, job_config=job_config, location=BQ_LOCATION).result():
            previous[row["source_file"]] = row["last_md5"]

    arrivals = []
    for blob in csv_blobs:
        if blob.name not in previous:
            change_type = "NEW"
        elif previous[blob.name] != blob.md5_hash:
            change_type = "MODIFIED"
        else:
            change_type = "UNCHANGED"
        arrivals.append({
            "source_file": blob.name,
            "size_bytes": blob.size,
            "md5_hash": blob.md5_hash,
            "generation": str(blob.generation) if blob.generation else None,
            "created_at": blob.time_created.isoformat() if blob.time_created else None,
            "updated_at": blob.updated.isoformat() if blob.updated else None,
            "change_type": change_type,
        })
    return arrivals


# =========================================================================== #
# Email: SMTP sender + HTML building blocks
# =========================================================================== #
class Html(str):
    """Marks a string as trusted HTML so the table helpers do not escape it."""


def esc(value) -> str:
    return html.escape("" if value is None else str(value))


def fmt_int(value) -> str:
    return "-" if value is None else f"{int(value):,}"


def fmt_money(value) -> str:
    return "-" if value is None else f"{float(value):,.2f}"


def fmt_bytes(value) -> str:
    if value is None:
        return "-"
    size = float(value)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:,.0f} {unit}" if unit == "B" else f"{size:,.2f} {unit}"
        size /= 1024
    return "-"


def fmt_duration(seconds) -> str:
    if seconds is None:
        return "-"
    seconds = int(seconds)
    minutes, secs = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h {minutes}m {secs}s"
    if minutes:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def fmt_dt(value) -> str:
    """Render a datetime / ISO string in the pipeline timezone."""
    if not value:
        return "-"
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(ZoneInfo(TIMEZONE)).strftime("%d %b %Y, %I:%M:%S %p %Z")


BADGES = {
    "SUCCESS": ("#16a34a", "✅"),
    "FAILED": ("#dc2626", "❌"),
    "PARTIAL": ("#d97706", "⚠️"),
    "NEW": ("#2563eb", "🆕"),
    "MODIFIED": ("#d97706", "✏️"),
    "UNCHANGED": ("#64748b", "♻️"),
}


def badge(label: str) -> Html:
    color, icon = BADGES.get(label, ("#64748b", "•"))
    return Html(
        f'<span style="background:{color};color:#ffffff;padding:3px 10px;border-radius:12px;'
        f'font-size:11px;font-weight:bold;white-space:nowrap;">{icon} {esc(label)}</span>'
    )


def kpi_cards(cards: list) -> str:
    """cards: list of (icon, label, value, color); rendered 3 per row."""
    rows_html = ""
    for start in range(0, len(cards), 3):
        cells = ""
        for icon, label, value, color in cards[start:start + 3]:
            cells += (
                '<td width="33%" align="center" style="padding:5px;">'
                '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
                'style="background:#f8fafc;border:1px solid #e2e8f0;'
                f'border-top:4px solid {color};border-radius:8px;">'
                '<tr><td align="center" style="padding:14px 6px;">'
                f'<div style="font-size:24px;line-height:28px;">{icon}</div>'
                f'<div style="font-size:24px;font-weight:bold;color:{color};'
                f'line-height:32px;">{esc(value)}</div>'
                '<div style="font-size:11px;color:#64748b;text-transform:uppercase;'
                f'letter-spacing:.6px;">{esc(label)}</div>'
                '</td></tr></table></td>'
            )
        rows_html += f"<tr>{cells}</tr>"
    return f'<table role="presentation" width="100%" cellpadding="0" cellspacing="0">{rows_html}</table>'


def section(icon: str, title: str, body: str) -> str:
    return (
        '<div style="margin-top:28px;">'
        '<div style="font-size:16px;font-weight:bold;color:#0f172a;border-bottom:2px solid #e2e8f0;'
        f'padding-bottom:8px;margin-bottom:12px;">{icon}&nbsp; {esc(title)}</div>{body}</div>'
    )


def data_table(headers: list, rows: list, right_cols=()) -> str:
    head = "".join(
        f'<th align="{"right" if i in right_cols else "left"}" style="background:#0f172a;color:#ffffff;'
        f'padding:9px 10px;font-size:12px;white-space:nowrap;">{esc(h)}</th>'
        for i, h in enumerate(headers)
    )
    body = ""
    for row_index, row in enumerate(rows):
        background = "#ffffff" if row_index % 2 == 0 else "#f8fafc"
        cells = "".join(
            f'<td align="{"right" if i in right_cols else "left"}" style="padding:8px 10px;'
            f'font-size:12px;border-bottom:1px solid #e2e8f0;background:{background};">'
            f'{cell if isinstance(cell, Html) else esc(cell)}</td>'
            for i, cell in enumerate(row)
        )
        body += f"<tr>{cells}</tr>"
    return (
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
        'style="border:1px solid #e2e8f0;border-collapse:collapse;border-radius:6px;">'
        f"<tr>{head}</tr>{body}</table>"
    )


def kv_table(pairs: list) -> str:
    rows = ""
    for index, (label, value) in enumerate(pairs):
        background = "#ffffff" if index % 2 == 0 else "#f8fafc"
        rendered = value if isinstance(value, Html) else esc(value)
        rows += (
            f'<tr><td style="padding:8px 12px;font-size:12px;color:#64748b;width:34%;'
            f'background:{background};border-bottom:1px solid #e2e8f0;">{esc(label)}</td>'
            f'<td style="padding:8px 12px;font-size:13px;color:#0f172a;font-weight:600;'
            f'background:{background};border-bottom:1px solid #e2e8f0;word-break:break-all;">'
            f'{rendered}</td></tr>'
        )
    return (
        '<table role="presentation" width="100%" cellpadding="0" cellspacing="0" '
        f'style="border:1px solid #e2e8f0;border-collapse:collapse;">{rows}</table>'
    )


def callout(icon: str, text: str, color: str = "#2563eb", background: str = "#eff6ff") -> str:
    return (
        f'<div style="margin-top:14px;padding:12px 14px;background:{background};'
        f'border-left:4px solid {color};border-radius:6px;font-size:12px;color:#1e293b;">'
        f'{icon}&nbsp; {text}</div>'
    )


def email_layout(icon: str, title: str, subtitle: str, color: str, body: str) -> str:
    generated = fmt_dt(utc_now())
    return f"""<!DOCTYPE html>
<html>
<body style="margin:0;padding:0;background:#eef2f7;font-family:'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1e293b;">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#eef2f7;">
<tr><td align="center" style="padding:24px 10px;">
<table role="presentation" width="720" cellpadding="0" cellspacing="0" style="max-width:720px;width:100%;background:#ffffff;border-radius:12px;overflow:hidden;border:1px solid #dbe3ee;">
<tr><td style="background:{color};padding:30px 32px;color:#ffffff;">
<div style="font-size:38px;line-height:44px;">{icon}</div>
<div style="font-size:26px;font-weight:bold;margin-top:6px;">{esc(title)}</div>
<div style="font-size:13px;margin-top:6px;opacity:.92;">{subtitle}</div>
</td></tr>
<tr><td style="padding:10px 28px 28px 28px;">{body}</td></tr>
<tr><td style="background:#f1f5f9;padding:18px 28px;font-size:11px;color:#64748b;text-align:center;line-height:18px;">
🛰️ Sent automatically by Airflow (Cloud Composer) &middot; DAG <b>{esc(DAG_ID)}</b><br>
🕒 Generated {esc(generated)} &middot; Project {esc(PROJECT_ID)}
</td></tr>
</table>
</td></tr></table>
</body></html>"""


def get_smtp_settings() -> dict:
    """Password precedence: env SMTP_APP_PASSWORD > Airflow Variable smtp_app_password > config."""
    password, source = os.environ.get("SMTP_APP_PASSWORD"), "env SMTP_APP_PASSWORD"
    if not password:
        try:
            password, source = Variable.get("smtp_app_password", default_var=None), "Airflow Variable smtp_app_password"
        except Exception:  # noqa: BLE001
            password = None
    if not password:
        password, source = SMTP_CFG.get("app_password", ""), "config notification.smtp.app_password"
    return {
        "host": SMTP_CFG.get("host", "smtp.gmail.com"),
        "port": int(SMTP_CFG.get("port", 587)),
        "user": str(SMTP_CFG.get("user", "")).strip(),
        # Gmail shows app passwords in 4 groups with spaces; remove every kind of whitespace.
        "password": "".join(str(password).split()),
        "password_source": source,
        "from_name": SMTP_CFG.get("from_name", "Sales Data Pipeline"),
        "debug": bool(SMTP_CFG.get("debug", False)),
    }


def _smtp_send_once(settings: dict, use_ssl: bool, message_string: str) -> None:
    """One delivery attempt using either SSL (465) or STARTTLS (587)."""
    context = ssl.create_default_context()
    if use_ssl:
        server = smtplib.SMTP_SSL(settings["host"], 465, timeout=60, context=context)
    else:
        server = smtplib.SMTP(settings["host"], settings["port"] if settings["port"] != 465 else 587, timeout=60)
    with server:
        if settings["debug"]:
            server.set_debuglevel(1)  # prints the SMTP conversation (never the password in clear text)
        server.ehlo()
        if not use_ssl:
            server.starttls(context=context)
            server.ehlo()
        server.login(settings["user"], settings["password"])
        server.sendmail(settings["user"], EMAIL_TO, message_string)


def send_html_email(subject: str, html_body: str, text_body: str) -> bool:
    """
    Send a multipart (plain + HTML) email. Never raises: notifications must not fail the data pipeline.
    Tries the configured transport first, then the other Gmail transport (587 STARTTLS <-> 465 SSL).
    """
    if not NOTIFY_ENABLED:
        logging.info("Notifications disabled in config; skipping '%s'", subject)
        return False
    if not EMAIL_TO:
        logging.warning("notification.email_to is empty; skipping '%s'", subject)
        return False

    settings = get_smtp_settings()
    if not settings["user"] or not settings["password"]:
        logging.error("SMTP user/password not configured; cannot send '%s'", subject)
        return False

    message = MIMEMultipart("alternative")
    message["Subject"] = Header(subject, "utf-8")
    message["From"] = formataddr((settings["from_name"], settings["user"]))
    message["To"] = ", ".join(EMAIL_TO)
    message.attach(MIMEText(text_body, "plain", "utf-8"))
    message.attach(MIMEText(html_body, "html", "utf-8"))
    message_string = message.as_string()

    logging.info(
        "SMTP: host=%s user=%s password_source=%s password_length=%d",
        settings["host"], settings["user"], settings["password_source"], len(settings["password"]),
    )

    first_ssl = settings["port"] == 465
    for use_ssl in (first_ssl, not first_ssl):
        label = "SSL:465" if use_ssl else "STARTTLS:587"
        try:
            _smtp_send_once(settings, use_ssl, message_string)
            logging.info("Email sent via %s to %s: %s", label, EMAIL_TO, subject)
            return True
        except smtplib.SMTPAuthenticationError as exc:
            # Wrong or revoked credentials: the other transport will not help.
            logging.error(
                "SMTP authentication rejected via %s (%s). Create a new Google app password "
                "and check the account's security alerts.", label, exc,
            )
            return False
        except Exception:  # noqa: BLE001
            logging.exception("SMTP attempt via %s failed for '%s'", label, subject)

    logging.error("All SMTP attempts failed for '%s'", subject)
    return False


def trigger_pairs(context) -> list:
    """Describe what triggered this DAG run (event-based vs scheduled/manual)."""
    conf = context["dag_run"].conf or {}
    if conf.get("event_type"):
        pairs = [
            ("Trigger", "GCS event → Pub/Sub → Cloud Run function → Composer"),
            ("Event type", conf.get("event_type")),
            ("First file of this burst",
             f"gs://{conf.get('bucket')}/{conf.get('object')}"),
            ("Object generation", conf.get("generation")),
        ]
        if conf.get("size") is not None:
            pairs.append(("Object size", fmt_bytes(conf.get("size"))))
        if conf.get("time_created"):
            pairs.append(("Object created", fmt_dt(conf.get("time_created"))))
        pairs.append(("Pub/Sub message ID", conf.get("pubsub_message_id")))
        return pairs
    return [("Trigger", "Scheduled / manual run")]


def console_link(table_fqn: str) -> Html:
    project, dataset, table = table_fqn.split(".")
    url = (
        "https://console.cloud.google.com/bigquery"
        f"?project={project}&ws=!1m5!1m4!4m3!1s{project}!2s{dataset}!3s{table}"
    )
    return Html(
        f'<a href="{esc(url)}" style="color:#2563eb;text-decoration:none;font-weight:600;">'
        f'{esc(table)}</a>'
    )


# =========================================================================== #
# Email 1: after start_pipeline  (files arrived / new / modified)
# =========================================================================== #
def build_start_email(context, arrivals: list, error: str = None) -> tuple:
    total = len(arrivals)
    counts = {key: sum(1 for a in arrivals if a["change_type"] == key)
              for key in ("NEW", "MODIFIED", "UNCHANGED")}
    total_size = sum(a["size_bytes"] or 0 for a in arrivals)

    cards = [
        ("📥", "Files arrived", fmt_int(total), "#2563eb"),
        ("🆕", "New files", fmt_int(counts["NEW"]), "#16a34a"),
        ("✏️", "Modified files", fmt_int(counts["MODIFIED"]), "#d97706"),
        ("♻️", "Unchanged re-uploads", fmt_int(counts["UNCHANGED"]), "#64748b"),
        ("📦", "Total size", fmt_bytes(total_size), "#7c3aed"),
        ("🪣", "Source folder", f"{SOURCE_PREFIX}", "#0891b2"),
    ]
    body = kpi_cards(cards)

    if error:
        body += callout("⚠️", f"Could not fully analyse arrivals: {esc(error)}", "#dc2626", "#fef2f2")

    if arrivals:
        rows = [
            [index, a["source_file"], fmt_bytes(a["size_bytes"]), fmt_dt(a["created_at"]),
             badge(a["change_type"])]
            for index, a in enumerate(arrivals, start=1)
        ]
        body += section("📄", "Files waiting to be processed",
                        data_table(["#", "File", "Size", "Uploaded", "Change"], rows, right_cols=(2,)))
        body += callout(
            "💡",
            "<b>NEW</b> = never processed before &nbsp;|&nbsp; "
            "<b>MODIFIED</b> = same file name processed earlier but the content changed "
            "(existing rows will be updated in place) &nbsp;|&nbsp; "
            "<b>UNCHANGED</b> = identical file re-uploaded.",
        )

    body += section("🛰️", "Trigger details", kv_table(trigger_pairs(context) + [
        ("DAG run ID", context["run_id"]),
        ("Pipeline started", fmt_dt(context["dag_run"].start_date or utc_now())),
        ("Source location", f"gs://{BUCKET_NAME}/{SOURCE_PREFIX}"),
        ("Target table", TARGET_FQN),
    ]))

    subtitle = f"{esc(DAG_ID)} &middot; processing is starting now"
    html_body = email_layout("🚀", "Pipeline Started", subtitle, "#2563eb", body)

    text_body = (
        f"Pipeline started: {DAG_ID}\n"
        f"Run ID: {context['run_id']}\n"
        f"Files arrived: {total} (new {counts['NEW']}, modified {counts['MODIFIED']}, "
        f"unchanged re-uploads {counts['UNCHANGED']})\n"
        + "".join(f"  - {a['source_file']} [{a['change_type']}]\n" for a in arrivals)
    )
    subject = (f"🚀 Pipeline started – {total} file(s) arrived "
               f"({counts['NEW']} new, {counts['MODIFIED']} modified)")
    return subject, html_body, text_body


def send_start_email(**context) -> None:
    """Runs right after start_pipeline. Never fails the pipeline."""
    ti = context["ti"]
    arrivals, error = [], None
    try:
        storage_client = storage.Client(project=PROJECT_ID)
        bq_client = bigquery.Client(project=PROJECT_ID)
        ensure_target_table(bq_client)
        ensure_audit_and_metadata_tables(bq_client)
        arrivals = classify_arrivals(bq_client, list_source_blobs(storage_client))
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"[:500]
        logging.exception("Could not analyse arrived files")

    counts = {key: sum(1 for a in arrivals if a["change_type"] == key)
              for key in ("NEW", "MODIFIED", "UNCHANGED")}
    ti.xcom_push(key="arrival_summary", value={
        "files_arrived": len(arrivals),
        "new": counts["NEW"],
        "modified": counts["MODIFIED"],
        "unchanged": counts["UNCHANGED"],
    })

    if not arrivals and not error and SKIP_EMAIL_WHEN_NO_FILES:
        logging.info("No files in gs://%s/%s; start email skipped.", BUCKET_NAME, SOURCE_PREFIX)
        return

    subject, html_body, text_body = build_start_email(context, arrivals, error)
    send_html_email(subject, html_body, text_body)


# =========================================================================== #
# Wait for the upload burst to finish (one DAG run -> one batch -> all files)
# =========================================================================== #
def close_open_burst(storage_client, run_id: str) -> None:
    """
    Delete the burst lock (only if this run owns it). From now on a newly uploaded file starts a
    NEW run instead of joining this one, so no file can fall between two runs.
    """
    try:
        blob = storage_client.bucket(BUCKET_NAME).get_blob(LOCK_OBJECT)
        if blob is None:
            return
        if json.loads(blob.download_as_text()).get("run_id") == run_id:
            blob.delete(if_generation_match=blob.generation)
            logging.info("Upload burst closed (lock %s deleted).", LOCK_OBJECT)
        else:
            logging.info("Burst lock belongs to another run; leaving it.")
    except Exception:  # noqa: BLE001
        logging.exception("Could not close the upload burst lock")


def wait_for_all_files_to_arrive(**context) -> None:
    """
    The Cloud Run function creates ONE DAG run per upload burst and keeps a lock object while the
    burst is open, so every file uploaded in the meantime joins this run instead of starting
    another. Wait until nothing has been uploaded for BATCH_QUIET_SECONDS (bounded by
    BATCH_MAX_WAIT_SECONDS), then close the burst. The listing done by the Dataproc task afterwards
    therefore sees the whole burst. Best effort: never fails the run.
    """
    conf = context["dag_run"].conf or {}
    if not conf.get("event_type"):
        logging.info("Not an event-triggered run (scheduled/manual); not waiting.")
        return

    storage_client = storage.Client(project=PROJECT_ID)
    try:
        deadline = time.monotonic() + BATCH_MAX_WAIT_SECONDS
        while True:
            blobs = list_source_blobs(storage_client)
            stamps = [b.updated or b.time_created for b in blobs if (b.updated or b.time_created)]
            if not stamps:
                logging.info("No files waiting (an earlier run already processed them).")
                break
            quiet_for = (utc_now() - max(stamps)).total_seconds()
            if quiet_for >= BATCH_QUIET_SECONDS:
                logging.info("%d file(s) waiting; no upload for %.0fs, so the burst is complete.",
                             len(blobs), quiet_for)
                break
            if time.monotonic() >= deadline:
                logging.warning("Waited the maximum %ss; continuing with %d file(s).",
                                BATCH_MAX_WAIT_SECONDS, len(blobs))
                break
            time.sleep(max(1.0, min(BATCH_QUIET_SECONDS - quiet_for, 10.0)))
    except Exception:  # noqa: BLE001
        logging.exception("Waiting for uploads failed; continuing anyway")
    finally:
        close_open_burst(storage_client, context["run_id"])


# =========================================================================== #
# Main task: run the pipeline as a Dataproc Serverless (Spark) batch
# =========================================================================== #
def new_run_summary(run_id: str) -> dict:
    return {
        "run_id": run_id, "status": "SUCCESS", "started_at": utc_now().isoformat(),
        "ended_at": None, "files_found": 0, "files_succeeded": 0, "files_failed": 0,
        "rows_loaded": 0, "rows_inserted": 0, "rows_updated": 0, "rows_merged": 0,
        "duplicate_rows": 0, "blank_id_rows": 0, "cross_file_duplicate_ids": 0,
        "net_amount": 0.0, "files": [], "fatal_error": None,
    }


def upload_job_script(storage_client) -> None:
    """Copy sales_csv_batch_job.py from the dags/ folder to GCS so the batch always runs the deployed version."""
    if not JOB_LOCAL_PATH.exists():
        logging.warning("%s not found beside the DAG; using the script already at %s",
                        JOB_LOCAL_PATH, DATAPROC_SCRIPT_URI)
        return
    bucket_name, object_name = DATAPROC_SCRIPT_URI[len("gs://"):].split("/", 1)
    storage_client.bucket(bucket_name).blob(object_name).upload_from_filename(str(JOB_LOCAL_PATH))
    logging.info("Uploaded %s to %s", JOB_LOCAL_PATH, DATAPROC_SCRIPT_URI)


def read_job_summary(storage_client, summary_uri: str):
    bucket_name, object_name = summary_uri[len("gs://"):].split("/", 1)
    blob = storage_client.bucket(bucket_name).blob(object_name)
    if not blob.exists():
        return None
    return json.loads(blob.download_as_text())


def run_dataproc_batch(**context) -> None:
    """
    Submit the PySpark job to Dataproc Serverless, wait for it, then publish the job's
    run summary to XCom (same structure the completion email already uses).
    """
    from google.api_core import exceptions as gexc
    from google.cloud import dataproc_v1

    ti = context["ti"]
    run_id = context["run_id"]
    try_number = ti.try_number
    logical_date = context.get("logical_date")

    storage_client = storage.Client(project=PROJECT_ID)
    bq_client = bigquery.Client(project=PROJECT_ID)

    ensure_target_table(bq_client)
    ensure_audit_and_metadata_tables(bq_client)

    csv_blobs = list_source_blobs(storage_client)
    if not csv_blobs:
        logging.info("No CSV files under gs://%s/%s; no Dataproc batch needed.", BUCKET_NAME, SOURCE_PREFIX)
        summary = new_run_summary(run_id)
        summary["ended_at"] = utc_now().isoformat()
        ti.xcom_push(key="run_summary", value=summary)
        return

    try:
        change_types = {a["source_file"]: a["change_type"] for a in classify_arrivals(bq_client, csv_blobs)}
    except Exception:  # noqa: BLE001
        logging.exception("Could not classify arrivals; continuing")
        change_types = {}

    run_hash = hashlib.sha1(run_id.encode("utf-8")).hexdigest()[:16]
    batch_id = f"sales-csv-{run_hash}-t{try_number}"          # unique per run and per retry
    summary_name = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{run_hash}_t{try_number}")
    summary_uri = f"gs://{BUCKET_NAME}/{DATAPROC_SUMMARY_PREFIX}{summary_name}.json"

    job_config = {
        "project_id": PROJECT_ID, "dataset_id": DATASET_ID, "location": BQ_LOCATION,
        "bucket": BUCKET_NAME, "source_prefix": SOURCE_PREFIX, "archive_prefix": ARCHIVE_PREFIX,
        "timezone": TIMEZONE, "target_table": TARGET_TABLE, "audit_table": AUDIT_TABLE,
        "metadata_table": METADATA_TABLE, "source_table_prefix": SOURCE_TABLE_PREFIX,
        "source_schema": SOURCE_SCHEMA, "temp_bucket": DATAPROC_TEMP_BUCKET,
        "summary_prefix": DATAPROC_SUMMARY_PREFIX,
        "change_types": change_types, "run_id": run_id, "pipeline_name": DAG_ID,
        "task_id": PROCESS_TASK_ID, "try_number": try_number, "summary_uri": summary_uri,
        "logical_date": logical_date.isoformat() if logical_date else None,
    }
    # base64 keeps the JSON safe from shell/Jinja quoting problems
    encoded_config = base64.b64encode(json.dumps(job_config).encode("utf-8")).decode("ascii")

    upload_job_script(storage_client)
    logging.info("Batch arguments: --config-b64 <%d chars>; main file %s",
                 len(encoded_config), DATAPROC_SCRIPT_URI)

    execution_config = dataproc_v1.ExecutionConfig()
    if DATAPROC_SERVICE_ACCOUNT:
        execution_config.service_account = DATAPROC_SERVICE_ACCOUNT
    if DATAPROC_SUBNET:
        execution_config.subnetwork_uri = DATAPROC_SUBNET

    batch = dataproc_v1.Batch(
        pyspark_batch=dataproc_v1.PySparkBatch(
            main_python_file_uri=DATAPROC_SCRIPT_URI,
            args=["--config-b64", encoded_config],
        ),
        runtime_config=dataproc_v1.RuntimeConfig(
            version=DATAPROC_RUNTIME,
            properties={str(k): str(v) for k, v in DATAPROC_PROPERTIES.items()},
        ),
        environment_config=dataproc_v1.EnvironmentConfig(execution_config=execution_config),
        labels={"pipeline": "sales-csv", "composer-run": run_hash},
    )

    client = dataproc_v1.BatchControllerClient(
        client_options={"api_endpoint": f"{DATAPROC_REGION}-dataproc.googleapis.com:443"}
    )
    parent = f"projects/{PROJECT_ID}/locations/{DATAPROC_REGION}"
    batch_name = f"{parent}/batches/{batch_id}"
    console_url = (f"https://console.cloud.google.com/dataproc/batches/{DATAPROC_REGION}/"
                   f"{batch_id}/summary?project={PROJECT_ID}")

    try:
        client.create_batch(request=dataproc_v1.CreateBatchRequest(
            parent=parent, batch=batch, batch_id=batch_id))
        logging.info("Submitted Dataproc Serverless batch %s (runtime %s). Console: %s",
                     batch_id, DATAPROC_RUNTIME, console_url)
    except gexc.AlreadyExists:
        logging.info("Batch %s already exists (task restarted); waiting for it.", batch_id)

    state_enum = dataproc_v1.Batch.State
    terminal = {state_enum.SUCCEEDED, state_enum.FAILED, state_enum.CANCELLED}
    deadline = time.monotonic() + DATAPROC_TIMEOUT_MINUTES * 60
    last_state = None
    while True:
        current = client.get_batch(name=batch_name)
        if current.state != last_state:
            logging.info("Batch %s state: %s", batch_id, current.state.name)
            last_state = current.state
        if current.state in terminal:
            break
        if time.monotonic() > deadline:
            try:
                from google.longrunning import operations_pb2
                client.cancel_operation(operations_pb2.CancelOperationRequest(name=current.operation))
            except Exception:  # noqa: BLE001
                logging.exception("Could not cancel batch %s", batch_id)
            raise TimeoutError(
                f"Dataproc batch {batch_id} did not finish within {DATAPROC_TIMEOUT_MINUTES} minutes")
        time.sleep(20)

    batch_ok = current.state == state_enum.SUCCEEDED
    summary = None
    try:
        summary = read_job_summary(storage_client, summary_uri)
    except Exception:  # noqa: BLE001
        logging.exception("Could not read the job summary %s", summary_uri)
    if summary is None:
        summary = new_run_summary(run_id)
        summary["status"] = "FAILED"
        summary["fatal_error"] = (
            f"Dataproc batch {batch_id} ended in state {current.state.name} without a run summary. "
            f"{(current.state_message or '')[:500]}")
    elif not batch_ok and not summary.get("fatal_error") and not summary.get("files_failed"):
        summary["status"] = "FAILED"
        summary["fatal_error"] = f"Dataproc batch ended in state {current.state.name}. " \
                                 f"{(current.state_message or '')[:500]}"

    summary["dataproc"] = {
        "batch_id": batch_id, "state": current.state.name, "region": DATAPROC_REGION,
        "runtime_version": DATAPROC_RUNTIME, "console_url": console_url,
    }
    ti.xcom_push(key="run_summary", value=summary)

    # Raise after publishing the summary so Airflow retries (a new batch only picks up files
    # still in the source folder) and the DAG run ends FAILED.
    if not batch_ok or summary.get("files_failed") or summary.get("fatal_error"):
        raise RuntimeError(
            f"Dataproc batch {batch_id} finished {current.state.name}; "
            f"{summary.get('files_failed', 0)} file(s) failed. See the audit table and the batch logs: {console_url}")


# =========================================================================== #
# Email 2: on completion (duplicates, BigQuery tables, full picture)
# =========================================================================== #
def describe_table(bq_client, table_fqn: str, role: str) -> dict:
    try:
        table = bq_client.get_table(table_fqn)
        return {
            "table": table_fqn,
            "role": role,
            "rows": table.num_rows,
            "bytes": table.num_bytes,
            "modified": table.modified,
            "location": table.location,
        }
    except Exception as exc:  # noqa: BLE001
        return {"table": table_fqn, "role": role, "error": f"{type(exc).__name__}"}


def collect_table_info(bq_client, summary: dict) -> tuple:
    tables = []
    for file_result in summary.get("files", []):
        if file_result.get("source_table"):
            tables.append(describe_table(bq_client, file_result["source_table"], "🗂️ Staging (per file)"))
    tables.append(describe_table(bq_client, TARGET_FQN, "🎯 Consolidated target"))
    tables.append(describe_table(bq_client, AUDIT_FQN, "🧾 Audit"))
    tables.append(describe_table(bq_client, METADATA_FQN, "📚 File metadata"))

    overview = {}
    try:
        sql = f"""
        SELECT COUNT(*) AS total_rows,
               COUNT(DISTINCT source_file) AS files_loaded,
               COUNT(DISTINCT Store_ID) AS stores,
               MIN(`Date`) AS min_date,
               MAX(`Date`) AS max_date,
               SUM(net_amount) AS net_amount,
               SUM(discount_amount) AS discount_amount
        FROM `{TARGET_FQN}`
        """
        row = list(bq_client.query(sql, location=BQ_LOCATION).result())[0]
        overview = {
            "total_rows": int(row["total_rows"]),
            "files_loaded": int(row["files_loaded"]),
            "stores": int(row["stores"] or 0),
            "min_date": str(row["min_date"]) if row["min_date"] else None,
            "max_date": str(row["max_date"]) if row["max_date"] else None,
            "net_amount": to_float(row["net_amount"]),
            "discount_amount": to_float(row["discount_amount"]),
        }
    except Exception:  # noqa: BLE001
        logging.exception("Could not compute target overview")
    return tables, overview


def determine_status(summary: dict, process_state) -> str:
    failed = summary.get("files_failed", 0)
    succeeded = summary.get("files_succeeded", 0)
    if summary.get("fatal_error") or (str(process_state) == "failed" and not summary.get("files")):
        return "FAILED"
    if failed and succeeded:
        return "PARTIAL"
    if failed:
        return "FAILED"
    return "SUCCESS"


def build_completion_email(context, summary, arrival, tables, overview, status) -> tuple:
    started = context["dag_run"].start_date or summary.get("started_at")
    ended = utc_now()
    started_dt = started if isinstance(started, datetime) else (
        datetime.fromisoformat(started) if started else None)
    duration = max(0.0, (ended - started_dt).total_seconds()) if started_dt else None

    files = summary.get("files", [])
    palette = {"SUCCESS": ("#16a34a", "🎉", "Pipeline Completed Successfully"),
               "PARTIAL": ("#d97706", "⚠️", "Pipeline Completed with Failures"),
               "FAILED": ("#dc2626", "🚨", "Pipeline Failed")}
    color, icon, title = palette[status]

    # ---- KPI cards
    duplicates = summary.get("duplicate_rows", 0)
    cards = [
        ("📂", "Files processed",
         f"{summary.get('files_succeeded', 0)} / {summary.get('files_found', 0)}", "#2563eb"),
        ("📊", "Rows loaded", fmt_int(summary.get("rows_loaded", 0)), "#0891b2"),
        ("➕", "Rows inserted", fmt_int(summary.get("rows_inserted", 0)), "#16a34a"),
        ("🔄", "Rows updated", fmt_int(summary.get("rows_updated", 0)), "#d97706"),
        ("👯", "Duplicate rows", fmt_int(duplicates), "#dc2626" if duplicates else "#16a34a"),
        ("⏱️", "Duration", fmt_duration(duration), "#7c3aed"),
    ]
    if summary.get("files_failed"):
        cards.append(("❌", "Failed files", fmt_int(summary["files_failed"]), "#dc2626"))
    body = kpi_cards(cards)

    if summary.get("fatal_error"):
        body += callout("🚨", f"<b>Pipeline error:</b> {esc(summary['fatal_error'][:600])}",
                        "#dc2626", "#fef2f2")

    # ---- run overview
    pairs = trigger_pairs(context) + [
        ("DAG run ID", context["run_id"]),
        ("Pipeline started", fmt_dt(started_dt)),
        ("Pipeline completed", fmt_dt(ended)),
        ("Total duration", fmt_duration(duration)),
    ]
    dataproc_info = summary.get("dataproc")
    if dataproc_info:
        pairs.append(("Execution engine", Html(
            f"⚡ Dataproc Serverless &middot; runtime {esc(dataproc_info.get('runtime_version'))} &middot; "
            f"{esc(dataproc_info.get('state'))} &middot; "
            f'<a href="{esc(dataproc_info.get("console_url"))}" style="color:#2563eb;text-decoration:none;">'
            f"{esc(dataproc_info.get('batch_id'))}</a>")))
    if arrival:
        pairs.append(("Files arrived", Html(
            f"{esc(arrival.get('files_arrived', 0))} &nbsp;(🆕 {esc(arrival.get('new', 0))} new &middot; "
            f"✏️ {esc(arrival.get('modified', 0))} modified &middot; "
            f"♻️ {esc(arrival.get('unchanged', 0))} unchanged)")))
    body += section("🧭", "Run overview", kv_table(pairs))

    # ---- file results
    if files:
        rows = [[
            index, f["source_file"], badge(f["change_type"]), badge(f["status"]),
            fmt_int(f["rows_loaded"]), fmt_int(f["rows_inserted"]), fmt_int(f["rows_updated"]),
            fmt_duration(f["duration_seconds"]),
        ] for index, f in enumerate(files, start=1)]
        body += section("📄", "File processing results", data_table(
            ["#", "File", "Change", "Status", "Loaded", "Inserted", "Updated", "Time"],
            rows, right_cols=(4, 5, 6, 7)))

        # ---- duplicates
        dup_rows = []
        for f in files:
            loaded = f["rows_loaded"] or 0
            pct = f"{(f['duplicate_rows'] or 0) * 100.0 / loaded:.2f}%" if loaded and f["duplicate_rows"] is not None else "-"
            dup_rows.append([
                f["source_file"], fmt_int(f["rows_loaded"]), fmt_int(f["distinct_ids"]),
                fmt_int(f["duplicate_rows"]), pct, fmt_int(f["blank_id_rows"]),
                fmt_int(f["cross_file_duplicate_ids"]),
            ])
        dup_body = data_table(
            ["File", "Rows in file", "Unique IDs", "Duplicate rows", "Dup %", "Blank IDs", "IDs in other files"],
            dup_rows, right_cols=(1, 2, 3, 4, 5, 6))
        dup_body += callout(
            "👯",
            f"<b>{fmt_int(duplicates)}</b> duplicate row(s) found in total. A duplicate is a repeated "
            "<code>Transaction_ID</code> inside the same file; only one row per ID (latest date/time) is "
            "kept in the target. Rows with a blank ID are dropped. <b>IDs in other files</b> counts "
            "Transaction_IDs that already exist in the target from a different file.",
            "#d97706", "#fffbeb")
        body += section("🔍", "Duplicate analysis", dup_body)

        # ---- business snapshot
        biz_rows = [[
            f["source_file"], f"{f['min_date'] or '-'} → {f['max_date'] or '-'}", fmt_int(f["stores"]),
            fmt_money(f["gross_amount"]), fmt_money(f["discount_amount"]), fmt_money(f["net_amount"]),
        ] for f in files if f["status"] == "SUCCESS"]
        if biz_rows:
            biz_rows.append([Html("<b>Total (this run)</b>"), "", "", "", "",
                             Html(f"<b>{fmt_money(summary.get('net_amount'))}</b>")])
            body += section("💰", "Sales snapshot (this run)", data_table(
                ["File", "Sales dates", "Stores", "Gross", "Discount", "Net"],
                biz_rows, right_cols=(2, 3, 4, 5)))

    # ---- BigQuery tables
    table_rows = []
    for t in tables:
        if t.get("error"):
            table_rows.append([console_link(t["table"]), t["role"], "unavailable", "-", "-", "-"])
        else:
            table_rows.append([console_link(t["table"]), t["role"], fmt_int(t["rows"]),
                               fmt_bytes(t["bytes"]), fmt_dt(t["modified"]), t["location"]])
    bq_body = data_table(["Table", "Role", "Rows", "Size", "Last modified", "Region"],
                         table_rows, right_cols=(2, 3))
    bq_body += callout("🗄️", f"Dataset: <b>{esc(DATASET_FQN)}</b>", "#2563eb", "#eff6ff")
    body += section("🗃️", "BigQuery tables", bq_body)

    if overview:
        body += section("📈", "Consolidated table – overall picture", kv_table([
            ("Total rows", fmt_int(overview["total_rows"])),
            ("Files loaded to date", fmt_int(overview["files_loaded"])),
            ("Stores", fmt_int(overview["stores"])),
            ("Sales date range", f"{overview['min_date'] or '-'} → {overview['max_date'] or '-'}"),
            ("Total net sales", fmt_money(overview["net_amount"])),
            ("Total discounts given", fmt_money(overview["discount_amount"])),
        ]))

    # ---- archive + errors
    archived = [f for f in files if f.get("archive_path")]
    if archived:
        body += section("🗄️", "Archived files", data_table(
            ["Source file", "Archived to"],
            [[f["source_file"], f["archive_path"]] for f in archived]))

    failed_files = [f for f in files if f["status"] == "FAILED"]
    if failed_files:
        err_rows = [[f["source_file"], (f["error"] or "")[:400]] for f in failed_files]
        body += section("🚨", "Errors", data_table(["File", "Error"], err_rows))
        body += callout("🔁", "Failed files stay in the source folder, so Airflow retries pick them up again.",
                        "#dc2626", "#fef2f2")

    body += section("🧾", "Audit trail", callout(
        "📌",
        f"Every attempt is logged in <b>{esc(AUDIT_FQN)}</b> and file details in "
        f"<b>{esc(METADATA_FQN)}</b>.", "#7c3aed", "#f5f3ff"))

    subtitle = f"{esc(DAG_ID)} &middot; {esc(status)}"
    html_body = email_layout(icon, title, subtitle, color, body)

    text_body = (
        f"{title}: {DAG_ID}\nRun ID: {context['run_id']}\nStatus: {status}\n"
        f"Files processed: {summary.get('files_succeeded', 0)}/{summary.get('files_found', 0)}\n"
        f"Rows loaded: {summary.get('rows_loaded', 0)} (inserted {summary.get('rows_inserted', 0)}, "
        f"updated {summary.get('rows_updated', 0)})\n"
        f"Duplicate rows: {duplicates}\nDuration: {fmt_duration(duration)}\n"
        + "".join(f"  - {f['source_file']}: {f['status']}\n" for f in files)
    )
    subject = (f"{icon} [{status}] Sales pipeline – {summary.get('files_succeeded', 0)}/"
               f"{summary.get('files_found', 0)} file(s), {summary.get('rows_loaded', 0):,} rows, "
               f"{duplicates:,} duplicate(s)")
    return subject, html_body, text_body


def send_completion_email(**context) -> None:
    """
    Runs after trigger_dataproc_serverless_job finishes (trigger_rule=ALL_DONE), whether it
    succeeded or failed. Never fails the pipeline.
    """
    ti = context["ti"]
    dag_run = context["dag_run"]
    summary = ti.xcom_pull(task_ids=PROCESS_TASK_ID, key="run_summary") or {}
    arrival = ti.xcom_pull(task_ids=START_EMAIL_TASK_ID, key="arrival_summary") or {}

    process_ti = dag_run.get_task_instance(PROCESS_TASK_ID)
    process_state = process_ti.state if process_ti else None
    status = determine_status(summary, process_state)

    if (status == "SUCCESS" and not summary.get("files_found") and SKIP_EMAIL_WHEN_NO_FILES):
        logging.info("Run found no files; completion email skipped.")
        return

    try:
        bq_client = bigquery.Client(project=PROJECT_ID)
        resolve_dataset_location(bq_client)
        tables, overview = collect_table_info(bq_client, summary)
        subject, html_body, text_body = build_completion_email(
            context, summary, arrival, tables, overview, status)
    except Exception:  # noqa: BLE001
        logging.exception("Could not build the completion email")
        return

    send_html_email(subject, html_body, text_body)


# =========================================================================== #
# DAG
# =========================================================================== #
local_tz = pendulum.timezone(TIMEZONE)

with DAG(
    dag_id=DAG_ID,
    description="Run the sales CSV pipeline as a Dataproc Serverless (PySpark) batch, then notify",
    schedule=DP.get("schedule_cron"),   # None = event/manual only (avoids racing the Python DAG)
    start_date=pendulum.datetime(2026, 11, 17, tz=local_tz),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=5),
    },
    tags=["gcs", "bigquery", "sales", "event-based-trigger", "dataproc"],
) as dag:

    start_pipeline = EmptyOperator(task_id="start_pipeline")

    # Holds the run until the upload burst has finished, so ONE Dataproc batch gets ALL the files.
    wait_for_all_files = PythonOperator(
        task_id=WAIT_TASK_ID,
        python_callable=wait_for_all_files_to_arrive,
        retries=0,
        execution_timeout=timedelta(seconds=BATCH_MAX_WAIT_SECONDS + 120),
    )

    # Email #1: files arrived / new / modified
    start_email = PythonOperator(
        task_id=START_EMAIL_TASK_ID,
        python_callable=send_start_email,
        retries=0,
    )

    trigger_dataproc_job = PythonOperator(
        task_id=PROCESS_TASK_ID,
        python_callable=run_dataproc_batch,
    )

    # Email #2: runs whether trigger_dataproc_serverless_job succeeded or failed (after its retries).
    completion_email = PythonOperator(
        task_id=COMPLETION_EMAIL_TASK_ID,
        python_callable=send_completion_email,
        trigger_rule=TriggerRule.ALL_DONE,
        retries=0,
    )

    # Default ALL_SUCCESS on purpose: end_pipeline also depends on trigger_dataproc_serverless_job,
    # so a processing failure marks the DAG run as FAILED even though the email task succeeds.
    end_pipeline = EmptyOperator(task_id="end_pipeline")

    start_pipeline >> wait_for_all_files >> start_email >> trigger_dataproc_job >> completion_email >> end_pipeline
    trigger_dataproc_job >> end_pipeline