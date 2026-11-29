"""
main.py — Eventarc (GCS) -> Cloud Run Function -> BigQuery loader

What this function does (business outcome):
- When a new file is finalized in GCS bucket `raw_glamira_data`,
  Eventarc sends an HTTP POST to this service.
- This handler extracts bucket + object path from the incoming request,
  routes the file to the correct BigQuery table based on GCS prefix,
  then starts a BigQuery load job (CSV or JSONL).

Key fix vs the previous version:
- DO NOT rely on request.get_json() for GCS_NOTIFICATION mode.
- In your logs you saw: ?__GCP_CloudEventsMode=GCS_NOTIFICATION
  In this mode, the GCS payload is in the RAW request body (bytes),
  not necessarily in JSON-parsed envelope. So we parse request.data.
"""

import json
import logging
from pathlib import Path
from typing import Optional, Dict, Any, List

from flask import Request
from google.cloud import bigquery
from google.cloud import storage

BASE_DIR = Path(__file__).resolve().parent

# =============================================================================
# LOGGING SETUP
# =============================================================================
# Cloud Run automatically captures stdout/stderr into Cloud Logging.
# We use structured logs (INFO/ERROR) for operational visibility and debugging.
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# =============================================================================
# ROUTING CONFIG (GCS PREFIX -> BIGQUERY LOAD SPEC)
# =============================================================================
# This is your "data contract router".
# Each route defines:
# - which GCS object prefix should be handled
# - which BigQuery table to load into
# - which source format (csv/jsonl)
# - optional schema for nested JSONL (e.g., summary)
# - write disposition (append vs truncate)
ROUTES: List[Dict[str, Any]] = [
    {
        # Mongo summary exports: JSONL + nested schema
        "prefix": "mongo/summary/",
        "table": "glamira_raw.summary",  # dataset.table
        "source_format": "jsonl",
        "schema_file": "schemas/summary_schema.json",
        "write_disposition": "WRITE_APPEND",
    },
    {
        # Product names CSV (test files will also land under this prefix)
        "prefix": "output/product_names",
        "table": "glamira_raw.product_names",
        "source_format": "csv",
        "autodetect": True,
        "skip_leading_rows": 1,
        "write_disposition": "WRITE_TRUNCATE",
    },
    {
        # IP locations CSV
        "prefix": "output/ip_locations",
        "table": "glamira_raw.ip_locations",
        "source_format": "csv",
        "autodetect": True,
        "skip_leading_rows": 1,
        "write_disposition": "WRITE_TRUNCATE",
    },
]

# =============================================================================
# SCHEMA LOADER (FOR NESTED/REPEATED JSONL -> BIGQUERY)
# =============================================================================
# BigQuery needs an explicit schema for nested/repeated JSONL like `summary`.
# The schema file is the same structure you used in `bq load --schema=...`.
def load_schema_from_json(schema_path: Path) -> List[bigquery.SchemaField]:
    """Convert a JSON schema file into BigQuery SchemaField objects (recursive)."""
    with schema_path.open("r", encoding="utf-8") as f:
        raw_fields = json.load(f)

    def to_schema_field(fdef: Dict[str, Any]) -> bigquery.SchemaField:
        sub_defs = fdef.get("fields", [])
        sub_fields = [to_schema_field(sf) for sf in sub_defs]
        return bigquery.SchemaField(
            name=fdef["name"],
            field_type=fdef["type"],
            mode=fdef.get("mode", "NULLABLE"),
            fields=sub_fields,
        )

    return [to_schema_field(f) for f in raw_fields]


# =============================================================================
# ROUTE MATCHER (PICK LOAD SPEC FOR A GIVEN GCS OBJECT PATH)
# =============================================================================
def match_route(object_name: str) -> Optional[Dict[str, Any]]:
    """Return the first route where object_name startswith route['prefix']."""
    for route in ROUTES:
        if object_name.startswith(route["prefix"]):
            return route
    return None


# =============================================================================
# EVENT PARSER (FIX FOR GCS_NOTIFICATION MODE)
# =============================================================================
# Problem you hit:
# - Your logs show: ?__GCP_CloudEventsMode=GCS_NOTIFICATION
# - In this mode, request.get_json() may return {} / None.
# - The actual useful payload (bucket/name) is typically in request.data as JSON.
#
# This helper makes parsing robust:
# 1) Try request.get_json() (some configurations do send JSON)
# 2) Fallback to raw bytes body -> json.loads(request.data)
def parse_gcs_event_from_request(request: Request) -> Dict[str, Any]:
    """
    Parse Eventarc-triggered Cloud Storage finalize event.

    Returns a dict that should contain:
    - bucket (str)
    - name (str)  # object path in bucket
    """
    # --- Attempt 1: JSON parsing via Flask ---
    envelope = request.get_json(silent=True)
    if isinstance(envelope, dict) and envelope:
        # Common CloudEvent envelope includes a top-level "data" dict.
        data = envelope.get("data")
        if isinstance(data, dict) and data:
            return data

        # Some configurations might already provide bucket/name at top-level
        # (less common, but safe to support).
        return envelope

    # --- Attempt 2: Parse raw request body (bytes) ---
    # This is the critical path for your current setup.
    try:
        raw_text = request.get_data(as_text=True)  # decode bytes -> str
        if not raw_text:
            return {}
        data = json.loads(raw_text)
        return data if isinstance(data, dict) else {}
    except Exception as e:
        logger.error("Failed to parse raw request body as JSON: %s", e)
        return {}


# =============================================================================
# ENTRYPOINT (CLOUD RUN FUNCTION HANDLER)
# =============================================================================
def trigger_bigquery_load(request: Request):
    """
    Cloud Run Function entrypoint.

    Execution model:
    - Eventarc sends HTTP POST with a GCS notification / CloudEvent.
    - We parse bucket + object name.
    - We route and run a BigQuery load job.
    """

    # -------------------------------------------------------------------------
    # BLOCK 1: Parse event -> (bucket, object_name)
    # -------------------------------------------------------------------------
    event_data = parse_gcs_event_from_request(request)

    bucket = event_data.get("bucket")
    object_name = event_data.get("name")

    if not bucket or not object_name:
        # This is the exact failure mode you observed in logs (data == {}).
        logger.error("Missing bucket or object name in event data: %s", event_data)
        return ("Bad Request: missing bucket/name", 400)

    logger.info("Parsed GCS event: bucket=%s, name=%s", bucket, object_name)

    # -------------------------------------------------------------------------
    # BLOCK 2: Route selection (decide which table + config to use)
    # -------------------------------------------------------------------------
    
    # Initialize GCS client to check object existence
    storage_client = storage.Client()
    blob = storage_client.bucket(bucket).blob(object_name)
    # Check if the object actually exists
    if not blob.exists(storage_client):
        logger.warning("Object not found (possibly deleted before load): gs://%s/%s", bucket, object_name)
        return ("Object not found, skipping", 200)

    # Find matching route
    route = match_route(object_name)
    if route is None:
        # This is a safe no-op: the trigger fired, but we don't handle this path.
        logger.info("No matching route for object '%s'. Skipping.", object_name)
        return ("No route for object", 200)

    gcs_uri = f"gs://{bucket}/{object_name}"
    logger.info("Matched route: prefix=%s -> table=%s", route["prefix"], route["table"])
    logger.info("Loading from GCS URI: %s", gcs_uri)

    # -------------------------------------------------------------------------
    # BLOCK 3: BigQuery client init (uses function's runtime service account)
    # -------------------------------------------------------------------------
    # Cloud Run uses Application Default Credentials.
    # IAM must allow:
    # - storage.objects.get on the bucket/object
    # - bigquery.jobs.create
    # - bigquery.tables.updateData / load permissions on destination table/dataset
    client = bigquery.Client()
    project = client.project

    # -------------------------------------------------------------------------
    # BLOCK 4: Resolve fully qualified table_id
    # -------------------------------------------------------------------------
    # Supported inputs:
    # - dataset.table  -> auto-prepend project
    # - project.dataset.table -> keep as-is
    raw_table = route["table"]
    if raw_table.count(".") == 1:
        table_id = f"{project}.{raw_table}"
    else:
        table_id = raw_table

    # -------------------------------------------------------------------------
    # BLOCK 5: Build LoadJobConfig (format + schema + CSV settings)
    # -------------------------------------------------------------------------
    source_format_flag = route["source_format"]

    if source_format_flag == "csv":
        source_format = bigquery.SourceFormat.CSV
    elif source_format_flag == "jsonl":
        source_format = bigquery.SourceFormat.NEWLINE_DELIMITED_JSON
    else:
        logger.error("Unsupported source_format: %s", source_format_flag)
        return ("Unsupported source_format", 500)

    write_disp = getattr(
        bigquery.WriteDisposition, route.get("write_disposition", "WRITE_APPEND")
    )

    job_config = bigquery.LoadJobConfig(
        source_format=source_format,
        write_disposition=write_disp,
    )

    # --- CSV settings block ---
    if source_format == bigquery.SourceFormat.CSV:
        # autodetect is fine for "flat" CSV raw loads.
        # For strict contracts, you can replace with an explicit schema later.
        job_config.autodetect = bool(route.get("autodetect", False))
        job_config.skip_leading_rows = int(route.get("skip_leading_rows", 1))

    # --- JSONL nested schema block ---
    schema_file = route.get("schema_file")
    if schema_file:
        # This is needed for nested/repeated JSONL like `summary`
        schema_path = (BASE_DIR / schema_file).resolve()
        if not schema_path.is_file():
            logger.error("Schema file not found at %s", schema_path)
            return ("Schema file not found", 500)
        job_config.schema = load_schema_from_json(schema_path)

    # -------------------------------------------------------------------------
    # BLOCK 6: Start BigQuery load job and wait for completion
    # -------------------------------------------------------------------------
    logger.info(
        "Starting BigQuery load job: table_id=%s, write_disposition=%s, source_format=%s",
        table_id,
        write_disp,
        source_format_flag,
    )

    try:
        load_job = client.load_table_from_uri(
            gcs_uri,
            table_id,
            job_config=job_config,
        )
        result = load_job.result()  # blocks until job completes
        destination_table = client.get_table(table_id)

        logger.info(
            "Load job completed: job_id=%s, output_rows=%s, table_rows=%s",
            load_job.job_id,
            result.output_rows,
            destination_table.num_rows,
        )
    except Exception as e:
        # If anything fails (schema mismatch, permission, malformed CSV/JSONL),
        # return 500 so you see errors clearly in Cloud Run logs.
        logger.exception("BigQuery load failed for %s -> %s: %s", gcs_uri, table_id, e)
        return ("BigQuery load failed", 500)

    # -------------------------------------------------------------------------
    # BLOCK 7: Return OK (Eventarc considers 2xx as success)
    # -------------------------------------------------------------------------
    return ("OK", 200)
