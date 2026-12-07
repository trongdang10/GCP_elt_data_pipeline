#!/usr/bin/env python3
"""
Export the three raw sources to GCS for the BigQuery raw layer
(decision log [2.1], step 2.2; module gcp_data_collection.export).

    summary        MongoDB glamira.summary -> JSONL.gz parts, pseudonymized   (VM)
    ip_locations   MongoDB glamira.ip_locations -> JSONL.gz, IP pseudonymized (VM)
    product_names  crawler CSV, uploaded as it is                             (Mac)

Objects:
    gs://<bucket>/<prefix>/<run_id>/<source>/part-NNNNN.jsonl.gz
    gs://<bucket>/<prefix>/<run_id>/product_names/product_names.csv
    gs://<bucket>/<prefix>/<run_id>/_manifests/<source>.json

Local (state for resuming, run summary):
    <output-dir>/<run_id>/<source>/part-NNNNN.jsonl.gz  (deleted after upload unless --keep-local)
    <output-dir>/<run_id>/_manifests/<source>.json
    <output-dir>/<run_id>/<source>_run.json

The HMAC key is read from Secret Manager (PSEUDONYM_KEY_SECRET, pinned
version PSEUDONYM_KEY_VERSION) and kept in memory only. Rerunning the same
command after an interruption resumes after the last finished part; objects
already on GCS are never overwritten.

Run on the VM (MongoDB listens on 127.0.0.1 only):
    source ~/glamira/config/vm_env.sh
    ~/glamira/.venv/bin/python ~/glamira/scripts/11_export_to_gcs.py --source summary \
        --run-id sample-01 --limit 100000 --rows-per-file 50000 --no-upload
    ~/glamira/.venv/bin/python ~/glamira/scripts/11_export_to_gcs.py --source summary --run-id 20261207
On the Mac:
    poetry run python scripts/11_export_to_gcs.py --source product_names --run-id 20261207
"""

import argparse
import logging
import platform
import socket
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from config.settings import settings
from gcp_data_collection.export import (
    DEFAULT_ROWS_PER_FILE,
    MONGO_SOURCES,
    SOURCE_PRODUCT_NAMES,
    SOURCES,
    GcsUploader,
    MongoExport,
    Pseudonymizer,
    check_run_id,
    upload_file_source,
)
from gcp_data_collection.ip_location import write_run_summary

BASE_DIR = Path(__file__).resolve().parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "export_to_gcs.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def build_arg_parser() -> argparse.ArgumentParser:
    today = datetime.now(timezone.utc).strftime("%Y%m%d")
    parser = argparse.ArgumentParser(description="Export summary, ip_locations and product_names to GCS.")
    parser.add_argument("--source", required=True, choices=SOURCES)
    parser.add_argument("--run-id", default=today,
                        help=f"Export run, part of every object name. Default: today UTC ({today}). "
                             "Use sample-... for test runs.")
    parser.add_argument("--prefix", default="export", help="Top folder in the bucket. Default: export")
    parser.add_argument("--rows-per-file", type=int, default=DEFAULT_ROWS_PER_FILE,
                        help=f"Rows per part. Default: {DEFAULT_ROWS_PER_FILE}")
    parser.add_argument("--limit", type=int, default=None,
                        help="Export only the first N documents in _id order (test runs).")
    parser.add_argument("--no-upload", action="store_true",
                        help="Write parts and manifest locally only (keeps them). Rerun without it to upload.")
    parser.add_argument("--keep-local", action="store_true", help="Keep local parts after upload.")
    parser.add_argument("--file", default=str(BASE_DIR / "output" / "1.10_product_names" / "product_names_full.csv"),
                        help="CSV for --source product_names.")
    parser.add_argument("--db-name", default=settings.mongo_db, help=f"MongoDB database. Default: {settings.mongo_db}")
    parser.add_argument("--output-dir", default=str(BASE_DIR / "output" / "2.3_gcs_export"),
                        help="Local directory for parts, manifests and run summaries.")
    parser.add_argument("--key-secret", default=settings.pseudonym_key_secret)
    parser.add_argument("--key-version", default=settings.pseudonym_key_version,
                        help="Pinned key version (never 'latest': a new version would change every pseudonym).")
    return parser


def make_uploader() -> GcsUploader:
    from google.cloud import storage

    client = storage.Client(project=settings.gcp_project_id)
    return GcsUploader(client.bucket(settings.gcs_raw_bucket))


def run() -> int:
    args = build_arg_parser().parse_args()
    try:
        check_run_id(args.run_id)
    except ValueError as exc:
        raise SystemExit(f"--run-id: {exc}")
    if args.key_version == "latest":
        raise SystemExit("--key-version: pin a version number, not 'latest'")
    if args.source == SOURCE_PRODUCT_NAMES and (args.no_upload or args.limit is not None):
        raise SystemExit("--no-upload and --limit apply to MongoDB sources only")

    output_dir = Path(args.output_dir)
    start = time.monotonic()
    started_at = datetime.now(timezone.utc).replace(microsecond=0)
    logging.info("Starting export: source=%s run_id=%s prefix=%s bucket=%s upload=%s",
                 args.source, args.run_id, args.prefix, settings.gcs_raw_bucket, not args.no_upload)

    summary = {
        "source": args.source,
        "run_id": args.run_id,
        "bucket": settings.gcs_raw_bucket,
        "started_at_utc": started_at.isoformat(),
        "upload": not args.no_upload,
        "python_version": platform.python_version(),
        "host": socket.gethostname(),
    }

    if args.source in MONGO_SOURCES:
        from gcp_data_collection.mongo import get_mongo_client, read_secret_bytes

        key, key_version = read_secret_bytes(args.key_secret, args.key_version)
        pseudo = Pseudonymizer(key)
        del key
        client = get_mongo_client()
        export = MongoExport(
            collection=client[args.db_name][args.source],
            source=args.source,
            run_id=args.run_id,
            pseudo=pseudo,
            local_dir=output_dir,
            uploader=None if args.no_upload else make_uploader(),
            key_secret=args.key_secret,
            key_version=key_version,
            prefix=args.prefix,
            rows_per_file=args.rows_per_file,
            limit=args.limit,
            keep_local=args.keep_local,
        )
        manifest = export.run()
        summary["rows_from_earlier_runs"] = export.rows_at_start
        summary["mongodb_version"] = client.server_info().get("version")
    else:
        manifest = upload_file_source(Path(args.file), args.source, args.run_id, output_dir, make_uploader(),
                                      prefix=args.prefix)

    duration = time.monotonic() - start
    totals = manifest.totals()
    summary.update({
        "duration_s": round(duration, 2),
        **totals,
        "rows_per_s_this_run": round((totals["rows"] - summary.get("rows_from_earlier_runs", 0)) / duration, 1)
        if duration else None,
    })
    path = write_run_summary(summary, output_dir / args.run_id / f"{args.source}_run.json")
    logging.info("Done: %d rows, %d parts, %d bytes in %.1f s; wrote %s",
                 totals["rows"], totals["parts"], totals["bytes"], duration, path.name)
    return 0


if __name__ == "__main__":
    sys.exit(run())
