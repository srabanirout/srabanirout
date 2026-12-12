import base64
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from urllib.parse import quote

import functions_framework
import google.auth
from google.api_core.exceptions import PreconditionFailed
from google.auth.transport.requests import AuthorizedSession
from google.cloud import storage

# -------------------------------------------------------------------
# Project configuration - intentionally hardcoded as requested.
# -------------------------------------------------------------------
PROJECT_ID = "helpful-cosine-398010"

EXPECTED_BUCKET = "event-based-trigger-sravani"
EXPECTED_PREFIX = "source-files/"
# Override with the DAG_ID environment variable on the function to trigger a different DAG.
DAG_ID = "gcs_sales_csv_to_bigquery_dataproc_sravani"

# Composer Airflow web-server base URL (NOT the /home UI path), e.g.
#   https://<hash>-dot-us-east4.composer.googleusercontent.com
# Get it with:
#   gcloud composer environments describe <ENV_NAME> --location us-east4 \
#       --format="value(config.airflowUri)"
# Prefer setting the AIRFLOW_WEBSERVER_URL environment variable on the function.
AIRFLOW_WEBSERVER_URL = (
     "https://f4094dff0b554b5694f76f5b30b7d590-dot-us-east4."
    "composer.googleusercontent.com"
).rstrip("/")


# ONE DAG run per upload burst (single-flight):
#   * The first file of a burst creates a small "lock" object in GCS and triggers the DAG run.
#   * Files that arrive while that run is still open simply join it (no new run).
#   * The DAG waits until uploads go quiet, then deletes the lock (closing the burst) BEFORE it
#     lists the files, so a file is always covered by either the current run or a new one.
# The lock object must match batching.lock_object in config_sravani.yaml.
LOCK_OBJECT = os.environ.get("LOCK_OBJECT", "dataproc/locks/open_burst.json")
LOCK_GRACE_SECONDS = 90        # a run that is not visible in Airflow yet is still being created
LOCK_MAX_AGE_SECONDS = 1800    # safety net: an older lock is treated as abandoned
ACTIVE_STATES = ("queued", "running")

# Try Airflow 3 REST API first, then Airflow 2 if the endpoint is not found.
AIRFLOW_API_VERSIONS = ("2", "1")

AUTH_SCOPE = "https://www.googleapis.com/auth/cloud-platform"

# Reuse credentials/clients across warm invocations.
CREDENTIALS, _ = google.auth.default(
    scopes=[AUTH_SCOPE],
    quota_project_id=PROJECT_ID,
)
AUTHORIZED_SESSION = AuthorizedSession(CREDENTIALS)
STORAGE_CLIENT = storage.Client(project=PROJECT_ID)


def decode_gcs_notification(cloud_event):
    """
    Decode the GCS Pub/Sub notification delivered as a Pub/Sub CloudEvent.
    GCS notification attributes contain eventType, bucketId, objectId and
    objectGeneration. message.data contains Base64-encoded object metadata.
    """
    event_data = cloud_event.data or {}
    message = event_data.get("message", {})
    attributes = message.get("attributes", {}) or {}

    encoded_data = message.get("data")
    if not encoded_data:
        raise ValueError("Pub/Sub message does not contain message.data")

    decoded = base64.b64decode(encoded_data).decode("utf-8")
    object_metadata = json.loads(decoded)

    event_type = attributes.get("eventType")
    bucket = attributes.get("bucketId") or object_metadata.get("bucket")
    object_name = attributes.get("objectId") or object_metadata.get("name")
    generation = attributes.get("objectGeneration") or object_metadata.get("generation")
    message_id = message.get("messageId") or cloud_event["id"]

    return {
        "size": object_metadata.get("size"),
        "content_type": object_metadata.get("contentType"),
        "time_created": object_metadata.get("timeCreated"),
        "updated": object_metadata.get("updated"),
        "md5_hash": object_metadata.get("md5Hash"),
        "event_type": event_type,
        "bucket": bucket,
        "object": object_name,
        "generation": str(generation) if generation is not None else None,
        "message_id": str(message_id),
    }


def _runs_url(api_version: str) -> str:
    return f"{AIRFLOW_WEBSERVER_URL}/api/v{api_version}/dags/{quote(DAG_ID, safe='')}/dagRuns"


def _post_run(api_version: str, run_id: str, conf: dict):
    payload = {"dag_run_id": run_id, "conf": conf}
    if api_version == "2":
        payload["logical_date"] = datetime.now(timezone.utc).isoformat()
    return AUTHORIZED_SESSION.post(_runs_url(api_version), json=payload, timeout=60)


def current_run_state(run_id: str):
    """queued / running / success / failed, or None when the run is not found (or unreadable)."""
    for api_version in AIRFLOW_API_VERSIONS:
        try:
            response = AUTHORIZED_SESSION.get(
                f"{_runs_url(api_version)}/{quote(run_id, safe='')}", timeout=60)
            if response.status_code == 200:
                return response.json().get("state")
        except Exception:  # noqa: BLE001
            logging.exception("Could not read the state of DAG run %s (API v%s)", run_id, api_version)
    return None


# --------------------------------------------------------------------------- #
# Burst lock
# --------------------------------------------------------------------------- #
def _lock_blob():
    return STORAGE_CLIENT.bucket(EXPECTED_BUCKET).blob(LOCK_OBJECT)


def claim_or_join_burst(now: datetime):
    """
    Returns (run_id, is_new). is_new=True means this invocation owns the burst and must trigger
    the DAG run; False means an open run already exists and this file simply joins it.
    The lock is created atomically (GCS if_generation_match), so concurrent events cannot both win.
    """
    new_run_id = f"gcs_burst_{now:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"
    payload = json.dumps({"run_id": new_run_id, "created_at": now.isoformat()})

    for _ in range(4):
        try:
            _lock_blob().upload_from_string(
                payload, content_type="application/json", if_generation_match=0)
            return new_run_id, True
        except PreconditionFailed:
            pass  # a lock already exists

        existing = STORAGE_CLIENT.bucket(EXPECTED_BUCKET).get_blob(LOCK_OBJECT)
        if existing is None:
            continue  # it was released in the meantime: try to claim again

        try:
            data = json.loads(existing.download_as_text())
            run_id = data["run_id"]
            created = datetime.fromisoformat(data["created_at"])
        except Exception:  # noqa: BLE001 - unreadable lock: treat as abandoned
            run_id, created = None, datetime.fromtimestamp(0, tz=timezone.utc)

        age = (now - created).total_seconds()
        state = current_run_state(run_id) if run_id else None
        still_open = state in ACTIVE_STATES or (state is None and age < LOCK_GRACE_SECONDS)
        if run_id and age < LOCK_MAX_AGE_SECONDS and still_open:
            return run_id, False

        logging.info("Lock for run %s is stale (state=%s, age=%.0fs); taking over", run_id, state, age)
        try:
            existing.upload_from_string(
                payload, content_type="application/json", if_generation_match=existing.generation)
            return new_run_id, True
        except PreconditionFailed:
            continue  # somebody else changed it first: re-evaluate

    raise RuntimeError("Could not claim or join an upload burst; the event will be retried")


def release_lock(run_id: str) -> None:
    """Best effort: free the lock if this run still owns it (used when triggering failed)."""
    try:
        blob = STORAGE_CLIENT.bucket(EXPECTED_BUCKET).get_blob(LOCK_OBJECT)
        if blob is not None and json.loads(blob.download_as_text()).get("run_id") == run_id:
            blob.delete(if_generation_match=blob.generation)
    except Exception:  # noqa: BLE001
        logging.exception("Could not release the burst lock for %s", run_id)


# --------------------------------------------------------------------------- #
# Trigger
# --------------------------------------------------------------------------- #
def trigger_composer_dag(conf: dict, dag_run_id: str) -> None:
    """Trigger Composer using the authenticated Airflow REST API."""
    if "REPLACE_WITH" in AIRFLOW_WEBSERVER_URL:
        raise ValueError(
            "Set the AIRFLOW_WEBSERVER_URL environment variable (or edit main.py) to the "
            "Airflow URL of your Composer environment in us-east4."
        )
    last_response = None

    for api_version in AIRFLOW_API_VERSIONS:
        response = _post_run(api_version, dag_run_id, conf)
        last_response = response

        if response.status_code == 409:  # same run ID already exists (retry): nothing more to do
            logging.info("DAG run %s already exists.", dag_run_id)
            return

        # Airflow 2/3 endpoint mismatch: try the other supported API version.
        if response.status_code in (404, 405):
            logging.info("Airflow API v%s endpoint unavailable (HTTP %s); trying next version",
                         api_version, response.status_code)
            continue

        if response.status_code not in (200, 201):
            logging.error("Airflow API request failed. api_version=%s status=%s body=%s",
                          api_version, response.status_code, response.text[:3000])
            response.raise_for_status()

        logging.info("Triggered Composer DAG. dag_id=%s dag_run_id=%s api_version=%s response=%s",
                     DAG_ID, dag_run_id, api_version, response.text[:1000])
        return

    if last_response is not None:
        logging.error("Neither Airflow API v2 nor v1 worked. Last status=%s body=%s",
                      last_response.status_code, last_response.text[:3000])
        last_response.raise_for_status()

    raise RuntimeError("Unable to call the Composer Airflow REST API")


@functions_framework.cloud_event
def gcs_file_to_composer(cloud_event):
    """
    Cloud Functions (2nd gen) Pub/Sub trigger.
    Triggered by GCS object notifications published to event-based-trigger-sravani.
    """
    event = decode_gcs_notification(cloud_event)

    event_type = event["event_type"]
    bucket = event["bucket"]
    object_name = event["object"]
    generation = event["generation"]

    logging.info(
        "Received GCS event: event_type=%s bucket=%s object=%s generation=%s message_id=%s",
        event_type, bucket, object_name, generation, event["message_id"],
    )

    if event_type != "OBJECT_FINALIZE":
        logging.info("Ignoring event type: %s", event_type)
        return

    if bucket != EXPECTED_BUCKET:
        logging.info("Ignoring unexpected bucket: %s", bucket)
        return

    if not object_name or not object_name.startswith(EXPECTED_PREFIX):
        logging.info("Ignoring object outside source prefix: %s", object_name)
        return

    if not object_name.lower().endswith(".csv"):
        logging.info("Ignoring non-CSV object: %s", object_name)
        return

    if not generation:
        raise ValueError("GCS notification is missing objectGeneration/generation")

    run_id, is_new = claim_or_join_burst(datetime.now(timezone.utc))
    if not is_new:
        logging.info("%s joins the open upload burst (DAG run %s); no new run.", object_name, run_id)
        return

    dag_conf = {
        "bucket": bucket,
        "object": object_name,            # the first file of the burst that created this run
        "generation": generation,
        "event_type": event_type,
        "pubsub_message_id": event["message_id"],
        # Extra object details shown in the pipeline emails.
        "size": event["size"],
        "content_type": event["content_type"],
        "time_created": event["time_created"],
        "updated": event["updated"],
        "md5_hash": event["md5_hash"],
    }

    # Raise API/network failures so Cloud Functions retry can redeliver the event.
    try:
        trigger_composer_dag(dag_conf, run_id)
    except Exception:
        release_lock(run_id)  # otherwise later files would join a run that never started
        raise