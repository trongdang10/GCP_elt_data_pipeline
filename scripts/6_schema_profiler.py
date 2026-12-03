#!/usr/bin/env python3
"""
CLI entrypoint for MongoDB schema profiling (decision log [1.7d]).

- Full scan by default; --sample N profiles N random documents ($sample)
  as a quick test before the full scan.
- Statistics per event type (`collection` field) plus an `__all__` group.
- Example values only for allow-listed fields (no personal data in outputs).
- Outputs, named after the mode (full / sample<N>):
    output/schema_profile_<mode>.csv
    output/schema_fields_<mode>.txt
    output/schema_profile_<mode>_run.json

Run on the VM (MongoDB listens on 127.0.0.1 only):
    source ~/glamira/config/vm_env.sh
    ~/glamira/.venv/bin/python ~/glamira/scripts/6_schema_profiler.py --sample 100000
"""

import argparse
import logging
import platform
import socket
import time
from datetime import datetime, timezone
from pathlib import Path

from config.settings import settings
from gcp_data_collection.mongo import get_mongo_client
from gcp_data_collection.schema_profiler_helpers import (
    ALL_GROUP,
    iter_collection,
    profile_documents,
    write_run_summary,
    write_schema_fields,
    write_schema_profile_csv,
)

BASE_DIR = Path(__file__).resolve().parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "schema_profiler.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="MongoDB schema profiler: nested fields, per event type, type consistency."
    )
    parser.add_argument(
        "--db-name",
        default=settings.mongo_db,
        help=f"MongoDB database. Default: {settings.mongo_db}",
    )
    parser.add_argument(
        "--collection-name",
        default="summary",
        help="MongoDB collection to profile. Default: summary",
    )
    parser.add_argument(
        "--sample",
        type=int,
        default=0,
        help="Profile N random documents with $sample. 0 (default) = full scan.",
    )
    parser.add_argument(
        "--progress-every",
        type=int,
        default=1_000_000,
        help="Log progress every N documents. Default: 1000000",
    )
    parser.add_argument(
        "--output-dir",
        default=str(BASE_DIR / "output"),
        help="Directory for the output files. Default: <project>/output",
    )
    return parser


def run() -> None:
    args = build_arg_parser().parse_args()
    if args.sample < 0:
        raise SystemExit("--sample must be 0 (full scan) or a positive number")

    sample = args.sample or None
    mode = f"sample{args.sample}" if sample else "full"
    output_dir = Path(args.output_dir)

    client = get_mongo_client()
    coll = client[args.db_name][args.collection_name]

    started_at = datetime.now(timezone.utc)
    logging.info(
        "Starting schema profiling: db=%s collection=%s mode=%s output_dir=%s",
        args.db_name, args.collection_name, mode, output_dir,
    )

    start = time.monotonic()
    profiler = profile_documents(
        iter_collection(coll, sample=sample),
        progress_every=args.progress_every,
    )
    duration = time.monotonic() - start

    profiles = profiler.profiles()
    total_docs = profiler.total_docs
    all_fields = [p for p in profiles if p.collection == ALL_GROUP]
    mixed = sorted(p.field for p in all_fields if p.mixed_type)
    logging.info(
        "Profiling completed: %d documents, %d event types, %d fields, "
        "%d mixed-type fields in %.2f s (%.0f docs/s)",
        total_docs, len(profiler.group_docs), len(all_fields), len(mixed),
        duration, total_docs / duration if duration else 0.0,
    )

    csv_path = write_schema_profile_csv(profiles, output_dir / f"schema_profile_{mode}.csv")
    fields_path = write_schema_fields(profiles, output_dir / f"schema_fields_{mode}.txt")
    summary_path = write_run_summary(
        {
            "mode": mode,
            "db": args.db_name,
            "collection": args.collection_name,
            "started_at_utc": started_at.isoformat(timespec="seconds"),
            "duration_s": round(duration, 2),
            "docs_per_s": round(total_docs / duration) if duration else None,
            "total_docs": total_docs,
            "docs_per_event_type": dict(sorted(profiler.group_docs.items())),
            "fields": len(all_fields),
            "mixed_type_fields": mixed,
            "mongodb_version": client.server_info().get("version"),
            "python_version": platform.python_version(),
            "host": socket.gethostname(),
        },
        output_dir / f"schema_profile_{mode}_run.json",
    )
    logging.info("Wrote %s, %s, %s", csv_path, fields_path, summary_path)


if __name__ == "__main__":
    run()
