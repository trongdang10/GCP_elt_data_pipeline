"""
Load one export run from GCS into the BigQuery raw layer (decision log [2.4],
step 2.4b), from the script on the Mac or from the Cloud Function that reacts
to a new manifest (decision log [2.5], step 2.5b: handle_manifest_event).

One load job per source, from the objects listed in the export manifest
(gs://<bucket>/<prefix>/<run_id>/_manifests/<source>.json), never from a
wildcard: a file dropped into the prefix by mistake is not loaded.

Before the job:
- the manifest must be complete, for this source and run, with every part
  uploaded and inside the run's folder;
- every object must exist on GCS with the size and CRC32C of the manifest;
- the schema file (schemas/bigquery/<source>.json) must be valid; for the CSV
  source its column names must equal the CSV header recorded in the manifest
  (a CSV loads by position, so a different order would fill wrong columns);
- the dataset is created in the expected location if missing, and an existing
  dataset in another location stops the load. Access (ACL) is not touched;
- an existing table with rows stops the load unless replace=True.

The job ([2.4] Q4): declared schema, no autodetect, max_bad_records=0,
ignore_unknown_values=False (a bad row or an unknown field fails the whole
job, and a failed job writes nothing), WRITE_EMPTY by default and
WRITE_TRUNCATE only with replace=True, summary clustered by collection.

After the job the rows written and the rows in the table must equal the
manifest; the table then gets labels export_run / source and a description
that names the run, in one tables.update. The description is not part of the
load job: BigQuery accepts a description in a load job only when the job
creates the table, and rejects a different one for an existing table, so a
WRITE_TRUNCATE of a new run would fail (decision log 2.5d, T4).

Cloud Function ([2.5] Q1 = B): the export uploads a source's manifest last,
once, when the source is complete, so a new manifest object means "this
source of this run is ready". handle_manifest_event loads it:
- only export/<run_id>/_manifests/<source>.json in the configured bucket;
  every other object is ignored;
- run ids YYYYMMDD[-suffix] (lower case) go to the raw dataset, sample-...
  to the sandbox dataset, any other run id is ignored;
- the table keeps the newest complete snapshot: same run as the table's
  export_run label -> skip; newer run -> WRITE_TRUNCATE; older run, or rows
  without an export_run label -> refuse. In the sandbox a new run always
  replaces the old one;
- the function never creates a dataset.

Logs and run summaries hold object names, counts, checksums and job ids. Error
messages from BigQuery are logged as they come and can quote one value of the
failing row (already pseudonymized); do not publish logs as they are.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from gcp_data_collection.export_layout import (
    SOURCE_IP_LOCATIONS,
    SOURCE_PRODUCT_NAMES,
    SOURCE_SUMMARY,
    check_run_id,
    manifest_object_name,
)

logger = logging.getLogger(__name__)

DEFAULT_DATASET = "glamira_raw"
DEFAULT_SANDBOX_DATASET = "glamira_sandbox"
RAW_RUN = re.compile(r"\d{8}(?:-[a-z0-9]+)*")
SAMPLE_RUN = re.compile(r"sample-[a-z0-9-]+")
DATASET_DESCRIPTION = ("Glamira raw layer: export runs loaded from GCS as they are, personal fields "
                       "already pseudonymized (HMAC-SHA256). Decision log [2.4].")

FIELD_TYPES = {
    "STRING", "BYTES", "INT64", "INTEGER", "FLOAT64", "FLOAT", "NUMERIC", "BIGNUMERIC", "BOOL", "BOOLEAN",
    "TIMESTAMP", "DATE", "TIME", "DATETIME", "JSON", "GEOGRAPHY", "RECORD", "STRUCT",
}
NESTED_TYPES = {"RECORD", "STRUCT"}
FIELD_MODES = {"NULLABLE", "REQUIRED", "REPEATED"}
_LABEL_BAD = re.compile(r"[^a-z0-9_-]")


class LoadError(RuntimeError):
    pass


@dataclass(frozen=True)
class SourceSpec:
    name: str
    source_format: str          # BigQuery SourceFormat value
    manifest_format: str        # header.format written by the export
    clustering_fields: Tuple[str, ...] = ()
    skip_leading_rows: int = 0


SOURCE_SPECS: Dict[str, SourceSpec] = {
    SOURCE_SUMMARY: SourceSpec(SOURCE_SUMMARY, "NEWLINE_DELIMITED_JSON", "jsonl.gz", ("collection",)),
    SOURCE_IP_LOCATIONS: SourceSpec(SOURCE_IP_LOCATIONS, "NEWLINE_DELIMITED_JSON", "jsonl.gz"),
    SOURCE_PRODUCT_NAMES: SourceSpec(SOURCE_PRODUCT_NAMES, "CSV", "csv", skip_leading_rows=1),
}


# =========================
# Schema
# =========================

def _check_fields(fields: Any, where: str) -> None:
    if not isinstance(fields, list) or not fields:
        raise LoadError(f"{where}: expected a non-empty list of fields")
    seen = set()
    for f in fields:
        if not isinstance(f, dict):
            raise LoadError(f"{where}: every field must be an object")
        name = f.get("name")
        if not isinstance(name, str) or not name:
            raise LoadError(f"{where}: field without a name")
        if name.lower() in seen:  # BigQuery column names are case-insensitive
            raise LoadError(f"{where}: duplicate field {name!r}")
        seen.add(name.lower())
        ftype = f.get("type")
        if ftype not in FIELD_TYPES:
            raise LoadError(f"{where}.{name}: unknown type {ftype!r}")
        if f.get("mode", "NULLABLE") not in FIELD_MODES:
            raise LoadError(f"{where}.{name}: unknown mode {f.get('mode')!r}")
        if ftype in NESTED_TYPES:
            _check_fields(f.get("fields"), f"{where}.{name}")
        elif "fields" in f:
            raise LoadError(f"{where}.{name}: only RECORD fields have sub-fields")


def load_schema(path: Path) -> List[Dict[str, Any]]:
    """Read and check a schema file in the bq / API JSON form (name, type, mode, fields)."""
    path = Path(path)
    try:
        fields = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise LoadError(f"schema {path}: {exc}") from None
    _check_fields(fields, path.name)
    return fields


def to_schema_fields(fields: List[Dict[str, Any]]) -> List[Any]:
    from google.cloud import bigquery

    return [bigquery.SchemaField.from_api_repr(f) for f in fields]


def schema_sha256(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


# =========================
# Manifest and objects
# =========================

def read_manifest(bucket: Any, prefix: str, run_id: str, source: str) -> Dict[str, Any]:
    """Read the manifest of one source from GCS and check it describes a complete, uploaded export."""
    spec = SOURCE_SPECS[source]
    name = manifest_object_name(prefix, run_id, source)
    blob = bucket.get_blob(name)
    if blob is None:
        raise LoadError(f"manifest gs://{bucket.name}/{name} not found")
    try:
        manifest = json.loads(blob.download_as_bytes())
    except ValueError as exc:
        raise LoadError(f"manifest {name}: not JSON ({exc})") from None

    header = manifest.get("header") or {}
    expected = {"source": source, "run_id": run_id, "prefix": prefix, "format": spec.manifest_format}
    wrong = sorted(k for k, v in expected.items() if header.get(k) != v)
    if wrong:
        raise LoadError(f"manifest {name}: header does not match this load ({', '.join(wrong)})")
    if manifest.get("complete") is not True:
        raise LoadError(f"manifest {name}: export not complete")
    parts = manifest.get("parts") or []
    if not parts:
        raise LoadError(f"manifest {name}: no parts")
    folder = f"{prefix}/{run_id}/{source}/"
    for p in parts:
        if p.get("uploaded") is not True:
            raise LoadError(f"manifest {name}: part {p.get('part')} not uploaded")
        if not str(p.get("object", "")).startswith(folder):
            raise LoadError(f"manifest {name}: part {p.get('part')} is outside {folder}")
    rows = sum(int(p["rows"]) for p in parts)
    if (manifest.get("totals") or {}).get("rows") != rows:
        raise LoadError(f"manifest {name}: totals.rows differs from the sum of the parts ({rows})")
    return manifest


def manifest_rows(manifest: Dict[str, Any]) -> int:
    return sum(int(p["rows"]) for p in manifest["parts"])


def verify_objects(bucket: Any, manifest: Dict[str, Any]) -> List[str]:
    """Check every part on GCS against the manifest (exists, size, CRC32C); return the URIs in manifest order."""
    uris = []
    for p in manifest["parts"]:
        name = p["object"]
        blob = bucket.get_blob(name)
        if blob is None:
            raise LoadError(f"gs://{bucket.name}/{name} listed in the manifest is missing")
        if blob.size != p["bytes"]:
            raise LoadError(f"gs://{bucket.name}/{name}: {blob.size} bytes, manifest says {p['bytes']}")
        if blob.crc32c != p["crc32c"]:
            raise LoadError(f"gs://{bucket.name}/{name}: CRC32C differs from the manifest")
        uris.append(f"gs://{bucket.name}/{name}")
    return uris


def extra_objects(bucket: Any, manifest: Dict[str, Any]) -> List[str]:
    """Objects in the source folder that the manifest does not list (they are not loaded)."""
    header = manifest["header"]
    folder = f"{header['prefix']}/{header['run_id']}/{header['source']}/"
    listed = {p["object"] for p in manifest["parts"]}
    return sorted(b.name for b in bucket.list_blobs(prefix=folder) if b.name not in listed)


def check_csv_columns(manifest: Dict[str, Any], fields: List[Dict[str, Any]]) -> None:
    names = [f["name"] for f in fields]
    for p in manifest["parts"]:
        if p.get("columns") != names:
            raise LoadError(f"{p['object']}: CSV header {p.get('columns')} differs from the schema {names}")


# =========================
# BigQuery
# =========================

def ensure_dataset(client: Any, dataset_ref: str, location: str, create: bool) -> str:
    """Return "exists", "created" or "missing" (create=False). Stop if it exists in another location."""
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    try:
        ds = client.get_dataset(dataset_ref)
    except NotFound:
        if not create:
            return "missing"
        ds = bigquery.Dataset(dataset_ref)
        ds.location = location
        ds.description = DATASET_DESCRIPTION
        client.create_dataset(ds)
        logger.info("Created dataset %s in %s", dataset_ref, location)
        return "created"
    if (ds.location or "").lower() != location.lower():
        raise LoadError(f"dataset {dataset_ref} is in {ds.location}, expected {location}")
    return "exists"


def existing_rows(client: Any, table_ref: str) -> Optional[int]:
    from google.api_core.exceptions import NotFound

    try:
        return client.get_table(table_ref).num_rows
    except NotFound:
        return None


def label_value(text: str) -> str:
    """BigQuery label values: lowercase letters, digits, '_' and '-', at most 63 characters."""
    return _LABEL_BAD.sub("_", text.lower())[:63]


def table_labels(source: str, run_id: str) -> Dict[str, str]:
    return {"export_run": label_value(run_id), "source": label_value(source)}


def build_job_config(spec: SourceSpec, fields: List[Dict[str, Any]], replace: bool, labels: Dict[str, str]) -> Any:
    """Load job settings. labels are job labels; table labels and description are set after the job."""
    from google.cloud import bigquery

    config = bigquery.LoadJobConfig(
        source_format=spec.source_format,
        schema=to_schema_fields(fields),
        autodetect=False,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
        write_disposition=(bigquery.WriteDisposition.WRITE_TRUNCATE if replace
                           else bigquery.WriteDisposition.WRITE_EMPTY),
        max_bad_records=0,
        ignore_unknown_values=False,
        labels=labels,
    )
    if spec.clustering_fields:
        config.clustering_fields = list(spec.clustering_fields)
    if spec.skip_leading_rows:
        config.skip_leading_rows = spec.skip_leading_rows
    return config


def _seconds(start: Any, end: Any) -> Optional[float]:
    return round((end - start).total_seconds(), 2) if start and end else None


def run_load(client: Any, bucket: Any, project: str, dataset: str, location: str, source: str, run_id: str,
             prefix: str, schema_path: Path, replace: bool = False, check_only: bool = False,
             create_dataset: bool = True, loaded_by: str = "scripts/12_load_to_bigquery.py") -> Dict[str, Any]:
    """
    Check, then load one source of one export run. Returns a summary with
    status "checked" (check_only), "ok" or "row_mismatch"; raises LoadError
    when a check fails or the job fails. create_dataset=False (Cloud
    Function) stops when the dataset is missing instead of creating it.
    loaded_by names the caller in the table description.
    """
    check_run_id(run_id)
    if source not in SOURCE_SPECS:
        raise LoadError(f"unknown source {source!r}")
    spec = SOURCE_SPECS[source]
    dataset_ref = f"{project}.{dataset}"
    table_ref = f"{dataset_ref}.{source}"

    manifest = read_manifest(bucket, prefix, run_id, source)
    expected_rows = manifest_rows(manifest)
    uris = verify_objects(bucket, manifest)
    extras = extra_objects(bucket, manifest)
    if extras:
        logger.warning("%d object(s) in the source folder are not in the manifest and are not loaded: %s",
                       len(extras), ", ".join(extras[:5]))
    fields = load_schema(schema_path)
    if spec.source_format == "CSV":
        check_csv_columns(manifest, fields)

    summary: Dict[str, Any] = {
        "source": source,
        "run_id": run_id,
        "table": table_ref,
        "location": location,
        "manifest_object": manifest_object_name(prefix, run_id, source),
        "manifest_parts": len(manifest["parts"]),
        "manifest_rows": expected_rows,
        "manifest_bytes": sum(int(p["bytes"]) for p in manifest["parts"]),
        "objects_not_in_manifest": len(extras),
        "schema_file": str(schema_path),
        "schema_sha256": schema_sha256(schema_path),
        "write_disposition": "WRITE_TRUNCATE" if replace else "WRITE_EMPTY",
        "clustering_fields": list(spec.clustering_fields),
    }

    summary["dataset"] = ensure_dataset(client, dataset_ref, location, create=create_dataset and not check_only)
    if summary["dataset"] == "missing" and not check_only:
        raise LoadError(f"dataset {dataset_ref} does not exist; create it first (the function never creates one)")
    rows_before = existing_rows(client, table_ref) if summary["dataset"] != "missing" else None
    summary["table_rows_before"] = rows_before
    if rows_before and not replace:
        raise LoadError(f"{table_ref} already holds {rows_before} rows; rerun with replace to overwrite it")
    if check_only:
        summary["status"] = "checked"
        return summary

    labels = table_labels(source, run_id)
    description = (f"Raw {source} from export run {run_id} (gs://{bucket.name}/{prefix}/{run_id}/{source}/, "
                   f"{len(uris)} objects, {expected_rows} rows in the manifest). Loaded by "
                   f"gcp_data_collection.bq_load via {loaded_by}, decision log [2.4] / [2.5].")
    config = build_job_config(spec, fields, replace, labels)
    logger.info("Loading %d object(s), %d rows in the manifest, into %s (%s)",
                len(uris), expected_rows, table_ref, summary["write_disposition"])
    job = client.load_table_from_uri(uris, table_ref, job_config=config, location=location,
                                     job_id_prefix=f"load_{label_value(source)}_")
    summary["job_id"] = job.job_id
    try:
        job.result()
    except Exception as exc:
        for err in (getattr(job, "errors", None) or [])[:5]:
            logger.error("Job %s error: %s", job.job_id, err)
        raise LoadError(f"load job {job.job_id} failed: {exc}") from None

    table = client.get_table(table_ref)
    table.labels = {**(table.labels or {}), **labels}
    table.description = description
    client.update_table(table, ["labels", "description"])

    summary.update({
        "output_rows": job.output_rows,
        "table_rows": table.num_rows,
        "table_logical_bytes": table.num_bytes,
        "input_files": job.input_files,
        "input_file_bytes": job.input_file_bytes,
        "job_started_utc": job.started.isoformat() if job.started else None,
        "job_duration_s": _seconds(job.started, job.ended),
        "labels": labels,
    })
    ok = job.output_rows == expected_rows and table.num_rows == expected_rows
    summary["status"] = "ok" if ok else "row_mismatch"
    if not ok:
        logger.error("Row count differs: manifest %d, job wrote %s, table holds %s",
                     expected_rows, job.output_rows, table.num_rows)
    return summary


# =========================
# Cloud Function: react to a new manifest
# =========================

def parse_manifest_object(name: str, prefix: str) -> Optional[Tuple[str, str]]:
    """(run_id, source) for <prefix>/<run_id>/_manifests/<source>.json, else None."""
    m = re.fullmatch(rf"{re.escape(prefix)}/([^/]+)/_manifests/([^/]+)\.json", name or "")
    if not m or m.group(2) not in SOURCE_SPECS:
        return None
    try:
        check_run_id(m.group(1))
    except ValueError:
        return None
    return m.group(1), m.group(2)


def target_dataset(run_id: str, raw_dataset: str, sandbox_dataset: str) -> Optional[str]:
    if RAW_RUN.fullmatch(run_id):
        return raw_dataset
    if SAMPLE_RUN.fullmatch(run_id):
        return sandbox_dataset
    return None


def table_state(client: Any, table_ref: str) -> Tuple[Optional[int], Optional[str]]:
    """(rows, export_run label) of a table, (None, None) if it does not exist."""
    from google.api_core.exceptions import NotFound

    try:
        table = client.get_table(table_ref)
    except NotFound:
        return None, None
    return table.num_rows, (table.labels or {}).get("export_run")


def decide(rows: Optional[int], current_run: Optional[str], new_run: str, sandbox: bool) -> str:
    """
    "load" (table missing or empty), "replace" (newer run, or any run in the
    sandbox), "skip" (this run is already the table's run) or "refuse"
    (older run, or rows of unknown origin).
    """
    if not rows:
        return "load"
    if sandbox:
        return "skip" if current_run == label_value(new_run) else "replace"
    if current_run is None:
        return "refuse"
    new_label = label_value(new_run)
    if new_label == current_run:
        return "skip"
    return "replace" if new_label > current_run else "refuse"


def handle_manifest_event(client: Any, bucket: Any, event_bucket: str, object_name: str, project: str,
                          location: str, raw_dataset: str, sandbox_dataset: str, prefix: str,
                          schema_dir: Path) -> Dict[str, Any]:
    """
    Decide and, if needed, load for one finalized GCS object. Returns a dict
    with "action": ignored / skip / refuse / load / replace (and the load
    summary for the last two). Raises LoadError when a load check or the job
    fails.
    """
    result: Dict[str, Any] = {"bucket": event_bucket, "object": object_name}
    if event_bucket != bucket.name:
        return {**result, "action": "ignored", "reason": "other bucket"}
    parsed = parse_manifest_object(object_name, prefix)
    if parsed is None:
        return {**result, "action": "ignored", "reason": "not a manifest"}
    run_id, source = parsed
    dataset = target_dataset(run_id, raw_dataset, sandbox_dataset)
    result.update({"run_id": run_id, "source": source})
    if dataset is None:
        return {**result, "action": "ignored", "reason": "run id is neither YYYYMMDD[-suffix] nor sample-..."}

    table_ref = f"{project}.{dataset}.{source}"
    rows, current_run = table_state(client, table_ref)
    action = decide(rows, current_run, run_id, sandbox=(dataset == sandbox_dataset))
    result.update({"table": table_ref, "table_rows_before": rows, "table_export_run": current_run,
                   "action": action})
    if action in ("skip", "refuse"):
        return result

    result["load"] = run_load(client=client, bucket=bucket, project=project, dataset=dataset, location=location,
                              source=source, run_id=run_id, prefix=prefix,
                              schema_path=Path(schema_dir) / f"{source}.json",
                              replace=(action == "replace"), create_dataset=False,
                              loaded_by="Cloud Function bq-gcs-loader")
    return result
