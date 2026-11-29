#!/usr/bin/env python3
"""
Generic loader: load data from GCS into BigQuery raw layer.

Supports:
- CSV (ip_locations, product_names, ...)
- NEWLINE_DELIMITED_JSON (Mongo exports, e.g. summary)

Configuration:
- Uses config.settings.Settings for project + service account key.
- Dataset + table are passed via --table-id.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import List

from google.cloud import bigquery
from config.settings import settings


# ---------------------------
# CLI argument definition
# ---------------------------

def build_arg_parser() -> argparse.ArgumentParser:
    """
    Configure CLI flags for flexible, reusable BigQuery load jobs.
    """
    parser = argparse.ArgumentParser(
        description="Load a file or batch of files from GCS into a BigQuery table."
    )

    parser.add_argument(
        "--gcs-uri",
        required=True,
        help=(
            "GCS URI or pattern to load from, e.g. "
            "gs://raw_glamira_data/output/product_names_v2_final.csv "
            "or gs://raw_glamira_data/mongo/summary/*.jsonl"
        ),
    )

    parser.add_argument(
        "--table-id",
        required=True,
        help=(
            "Target BigQuery table. "
            "Examples: glamira_raw.product_names or project.dataset.table"
        ),
    )

    parser.add_argument(
        "--source-format",
        required=True,
        choices=["csv", "jsonl"],
        help="Input format: 'csv' for CSV, 'jsonl' for NEWLINE_DELIMITED_JSON.",
    )

    parser.add_argument(
        "--schema-path",
        default=None,
        help=(
            "Optional path to schema JSON file. "
            "Required for nested/repeated JSONL (e.g. summary). "
            "If omitted for CSV, you can use --autodetect."
        ),
    )

    parser.add_argument(
        "--autodetect",
        action="store_true",
        help="Enable schema autodetect (typically for simple CSV).",
    )

    parser.add_argument(
        "--skip-leading-rows",
        type=int,
        default=1,
        help="Number of header rows to skip for CSV (default: 1). Ignored for JSONL.",
    )

    parser.add_argument(
        "--write-disposition",
        default="WRITE_APPEND",
        choices=["WRITE_APPEND", "WRITE_TRUNCATE", "WRITE_EMPTY"],
        help="Write disposition for the load job (default: WRITE_APPEND).",
    )

    return parser


# ---------------------------
# Schema JSON loader
# ---------------------------

def load_schema_from_json(schema_path: Path) -> List[bigquery.SchemaField]:
    """
    Read a nested BigQuery schema specification from a JSON file and
    convert it into a list of SchemaField objects (recursive).

    Expected JSON format:
    [
      {
        "name": "...",
        "type": "...",
        "mode": "NULLABLE" | "REPEATED" | "REQUIRED",
        "fields": [ ... nested fields ... ]  # optional
      },
      ...
    ]
    """
    with schema_path.open("r", encoding="utf-8") as f:
        raw_fields = json.load(f)

    def to_schema_field(fdef: dict) -> bigquery.SchemaField:
        sub_fields_def = fdef.get("fields", [])
        sub_fields = [to_schema_field(sf) for sf in sub_fields_def]

        return bigquery.SchemaField(
            name=fdef["name"],
            field_type=fdef["type"],
            mode=fdef.get("mode", "NULLABLE"),
            fields=sub_fields,
        )

    return [to_schema_field(f) for f in raw_fields]


# ---------------------------
# Source format + job config
# ---------------------------

def build_load_job_config(
    args: argparse.Namespace,
    schema: List[bigquery.SchemaField] | None,
) -> bigquery.LoadJobConfig:
    """
    Construct a BigQuery LoadJobConfig based on CLI args and optional schema.
    """
    # Map simple string flag to BigQuery SourceFormat
    if args.source_format == "csv":
        source_format = bigquery.SourceFormat.CSV
    elif args.source_format == "jsonl":
        source_format = bigquery.SourceFormat.NEWLINE_DELIMITED_JSON
    else:
        raise ValueError(f"Unsupported source_format: {args.source_format}")

    job_config = bigquery.LoadJobConfig(
        source_format=source_format,
        write_disposition=getattr(bigquery.WriteDisposition, args.write_disposition),
        autodetect=args.autodetect,
    )

    # Attach schema if provided (autodetect can be False or True, schema wins)
    if schema is not None:
        job_config.schema = schema

    # CSV-specific options
    if source_format == bigquery.SourceFormat.CSV:
        job_config.skip_leading_rows = args.skip_leading_rows

    return job_config


# ---------------------------
# Main orchestration
# ---------------------------

def main() -> None:
    """
    High-level orchestration:
    - Parse CLI args
    - Resolve table_id with project
    - Load optional schema
    - Submit BigQuery load job and wait for completion
    """
    parser = build_arg_parser()
    args = parser.parse_args()

    # Resolve schema if schema_path is provided
    schema = None
    if args.schema_path:
        schema_path = Path(args.schema_path)
        if not schema_path.is_file():
            raise FileNotFoundError(f"Schema file not found: {schema_path}")
        schema = load_schema_from_json(schema_path)

    # Build a BigQuery client using service account key + project from settings
    client = bigquery.Client.from_service_account_json(
        str(settings.service_account_key),
        project=settings.gcp_project_id,
    )

    # Normalize table_id to fully-qualified form: project.dataset.table
    raw_table_id = args.table_id
    if raw_table_id.count(".") == 0:
        # Only table name given -> assume dataset=glamira_raw
        table_id = f"{settings.gcp_project_id}.glamira_raw.{raw_table_id}"
    elif raw_table_id.count(".") == 1:
        # dataset.table -> prefix project
        table_id = f"{settings.gcp_project_id}.{raw_table_id}"
    else:
        # project.dataset.table -> use as-is
        table_id = raw_table_id

    job_config = build_load_job_config(args, schema)

    print(f"Starting load job from {args.gcs_uri} into {table_id} ...")
    print(f"  source_format      = {args.source_format}")
    print(f"  autodetect         = {args.autodetect}")
    print(f"  write_disposition  = {args.write_disposition}")
    if args.source_format == "csv":
        print(f"  skip_leading_rows  = {args.skip_leading_rows}")
    if args.schema_path:
        print(f"  schema_path        = {args.schema_path}")

    load_job = client.load_table_from_uri(
        args.gcs_uri,
        table_id,
        job_config=job_config,
    )

    result = load_job.result()  # Block until completion
    destination_table = client.get_table(table_id)

    print(f"Load job completed: {load_job.job_id}")
    print(f"  output_rows = {result.output_rows}")
    print(f"  table_rows  = {destination_table.num_rows}")


if __name__ == "__main__":
    main()
