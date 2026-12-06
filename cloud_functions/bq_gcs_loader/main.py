"""
bq-gcs-loader: Cloud Run function (gen2) that loads a finished export into
BigQuery when its manifest appears on GCS (decision log [2.5], step 2.5b).

    GCS object finalized (Eventarc, trigger identity glamira-trigger)
      -> on_object_finalized (runtime identity glamira-loader)
      -> gcp_data_collection.bq_load.handle_manifest_event

Only export/<run_id>/_manifests/<source>.json starts a load; data parts and
any other object are ignored, because the export writes a source's manifest
last, when the source is complete. The checks and the load job are the same
as in scripts/12_load_to_bigquery.py (manifest, object size and CRC32C,
declared schema, max_bad_records=0, row counts). The function never creates
a dataset.

Retries are off ([2.5] Q4): the handler logs every outcome and returns
normally; a failed load is rerun by hand with the script.

This file is deployed together with gcp_data_collection/bq_load.py,
gcp_data_collection/export_layout.py and schemas/bigquery/*.json, copied
into a temporary directory by cloud_functions/deploy_loader.sh.

Settings (environment variables set at deploy time):
    PROJECT_ID, RAW_BUCKET, BQ_LOCATION, RAW_DATASET, SANDBOX_DATASET, EXPORT_PREFIX
"""

import json
import logging
import os
import sys
from pathlib import Path

import functions_framework

from gcp_data_collection.bq_load import LoadError, handle_manifest_event

BASE_DIR = Path(__file__).resolve().parent
SCHEMA_DIR = BASE_DIR / "schemas" / "bigquery"

PROJECT_ID = os.environ.get("PROJECT_ID", "")
RAW_BUCKET = os.environ.get("RAW_BUCKET", "")
BQ_LOCATION = os.environ.get("BQ_LOCATION", "europe-west1")
RAW_DATASET = os.environ.get("RAW_DATASET", "glamira_raw")
SANDBOX_DATASET = os.environ.get("SANDBOX_DATASET", "glamira_sandbox")
EXPORT_PREFIX = os.environ.get("EXPORT_PREFIX", "export")

logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(levelname)s %(name)s: %(message)s")

_clients = {}


def log(severity: str, message: str, **fields) -> None:
    """One structured log entry: Cloud Run turns a JSON line on stdout into jsonPayload."""
    print(json.dumps({"severity": severity, "message": message, "component": "bq-gcs-loader", **fields},
                     default=str), flush=True)


def clients():
    """BigQuery client and bucket, created once per instance."""
    if not _clients:
        from google.cloud import bigquery, storage

        _clients["bq"] = bigquery.Client(project=PROJECT_ID, location=BQ_LOCATION)
        _clients["bucket"] = storage.Client(project=PROJECT_ID).bucket(RAW_BUCKET)
    return _clients["bq"], _clients["bucket"]


@functions_framework.cloud_event
def on_object_finalized(event) -> None:
    data = event.data or {}
    object_name = data.get("name", "")
    event_bucket = data.get("bucket", "")
    try:
        event_id = event["id"]
    except Exception:
        event_id = None
    base = {"event_id": event_id, "bucket": event_bucket, "object": object_name, "generation": data.get("generation")}

    if not (PROJECT_ID and RAW_BUCKET):
        log("ERROR", "PROJECT_ID / RAW_BUCKET not set; nothing done", **base)
        return
    try:
        bq, bucket = clients()
        result = handle_manifest_event(bq, bucket, event_bucket, object_name, project=PROJECT_ID,
                                       location=BQ_LOCATION, raw_dataset=RAW_DATASET,
                                       sandbox_dataset=SANDBOX_DATASET, prefix=EXPORT_PREFIX,
                                       schema_dir=SCHEMA_DIR)
    except LoadError as exc:
        log("ERROR", f"load stopped: {exc}", **base)
        return
    except Exception as exc:  # retries are off: log and return, never crash the instance
        log("ERROR", f"unexpected {type(exc).__name__}: {exc}", **base)
        return

    action = result["action"]
    load = result.pop("load", None) or {}
    if action == "ignored":
        log("DEBUG", f"ignored: {result.get('reason')}", **base)
    elif action in ("skip", "refuse"):
        log("WARNING" if action == "refuse" else "INFO", f"{action}: {result.get('table')}",
            **base, **{k: v for k, v in result.items() if k not in base})
    else:
        severity = "INFO" if load.get("status") == "ok" else "ERROR"
        fields = {k: load.get(k) for k in ("status", "table", "job_id", "manifest_rows", "output_rows",
                                           "table_rows", "table_logical_bytes", "job_duration_s",
                                           "write_disposition", "objects_not_in_manifest")}
        log(severity, f"{action}: {fields['table']} {fields['status']}", **base, run_id=result.get("run_id"),
            source=result.get("source"), table_export_run_before=result.get("table_export_run"), **fields)
