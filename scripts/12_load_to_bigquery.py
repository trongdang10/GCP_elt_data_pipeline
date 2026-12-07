#!/usr/bin/env python3
"""
Load one source of an export run from GCS into the BigQuery raw layer
(decision log [2.4], step 2.4b; module gcp_data_collection.bq_load).

    gs://<bucket>/<prefix>/<run_id>/_manifests/<source>.json   -> objects to load
    schemas/bigquery/<source>.json                             -> table schema
    <project>.<dataset>.<source>                               -> table

One load job per source, from the objects in the manifest (no wildcard).
The table must be empty or missing; --replace overwrites it (WRITE_TRUNCATE).
Exit code 0 only when the job succeeded and the table holds exactly the rows
of the manifest. Run summary: <output-dir>/<run_id>/<source>_load.json.

Runs on the Mac with your ADC (no VM needed):
    poetry run python scripts/12_load_to_bigquery.py --source summary --run-id 20261206 --check-only
    poetry run python scripts/12_load_to_bigquery.py --source summary --run-id 20261206
    poetry run python scripts/12_load_to_bigquery.py --source summary --run-id 20261206 --replace
"""

import argparse
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from config.settings import settings
from gcp_data_collection.bq_load import DEFAULT_DATASET, SOURCE_SPECS, LoadError, run_load
from gcp_data_collection.ip_location import write_run_summary

BASE_DIR = Path(__file__).resolve().parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "load_to_bigquery.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Load one source of an export run from GCS into BigQuery.")
    parser.add_argument("--source", required=True, choices=sorted(SOURCE_SPECS))
    parser.add_argument("--run-id", required=True, help="Export run to load, e.g. 20261206 or sample-01.")
    parser.add_argument("--dataset", default=DEFAULT_DATASET, help=f"Target dataset. Default: {DEFAULT_DATASET}")
    parser.add_argument("--location", default=settings.gcp_region,
                        help=f"Dataset location; an existing dataset elsewhere stops the load. "
                             f"Default: GCP_REGION ({settings.gcp_region})")
    parser.add_argument("--prefix", default="export", help="Top folder of the export in the bucket. Default: export")
    parser.add_argument("--schema-dir", default=str(BASE_DIR / "schemas" / "bigquery"),
                        help="Directory with <source>.json schema files.")
    parser.add_argument("--output-dir", default=str(BASE_DIR / "output" / "2.4_bigquery_load"),
                        help="Directory for run summaries.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--replace", action="store_true",
                      help="Overwrite a table that already holds rows (WRITE_TRUNCATE).")
    mode.add_argument("--check-only", action="store_true",
                      help="Check manifest, objects, schema, dataset and table; create and load nothing.")
    return parser


def run() -> int:
    args = build_arg_parser().parse_args()
    from google.cloud import bigquery, storage

    bq_client = bigquery.Client(project=settings.gcp_project_id, location=args.location)
    bucket = storage.Client(project=settings.gcp_project_id).bucket(settings.gcs_raw_bucket)

    start = time.monotonic()
    started_at = datetime.now(timezone.utc).replace(microsecond=0)
    logging.info("Starting load: source=%s run_id=%s dataset=%s location=%s replace=%s check_only=%s",
                 args.source, args.run_id, args.dataset, args.location, args.replace, args.check_only)
    try:
        summary = run_load(
            client=bq_client,
            bucket=bucket,
            project=settings.gcp_project_id,
            dataset=args.dataset,
            location=args.location,
            source=args.source,
            run_id=args.run_id,
            prefix=args.prefix,
            schema_path=Path(args.schema_dir) / f"{args.source}.json",
            replace=args.replace,
            check_only=args.check_only,
        )
    except (LoadError, ValueError) as exc:
        logging.error("Stopped: %s", exc)
        return 1

    summary["started_at_utc"] = started_at.isoformat()
    summary["duration_s"] = round(time.monotonic() - start, 2)
    name = f"{args.source}_check.json" if args.check_only else f"{args.source}_load.json"
    path = write_run_summary(summary, Path(args.output_dir) / args.run_id / name)
    logging.info("Done: status=%s manifest_rows=%s table_rows=%s in %.1f s; wrote %s",
                 summary["status"], summary["manifest_rows"], summary.get("table_rows"),
                 summary["duration_s"], path)
    return 0 if summary["status"] in ("ok", "checked") else 1


if __name__ == "__main__":
    sys.exit(run())
