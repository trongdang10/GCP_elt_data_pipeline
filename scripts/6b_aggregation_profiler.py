#!/usr/bin/env python3
"""
CLI for the server-side profiling queries (decision log [1.7d], 1.7d-2).

Counts that the schema profiler cannot give: documents and time_stamp range
per event type, distinct ip / device_id / user_id_db / product ids, and BSON
types of mixed fields. Output holds numbers and type names only.

- Full collection by default; --sample N runs every query on N random
  documents first ($sample), as a quick test.
- --type-fields-from adds the mixed_type_fields of a schema profiler run.
- --only runs some queries by name (e.g. after one failed).
- The report is rewritten after each query, so a stopped run keeps what it has.

Output: output/aggregation_profile_<mode>.json

Run on the VM (MongoDB listens on 127.0.0.1 only):
    source ~/glamira/config/vm_env.sh
    ~/glamira/.venv/bin/python ~/glamira/scripts/6b_aggregation_profiler.py --sample 100000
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
from gcp_data_collection.aggregation_profile import (
    DEFAULT_TYPE_FIELDS,
    build_queries,
    collection_stats,
    run_query,
    select_queries,
    type_fields_from_run_summary,
    write_report,
)
from gcp_data_collection.mongo import get_mongo_client

BASE_DIR = Path(__file__).resolve().parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "aggregation_profiler.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Server-side profiling queries: counts, distinct values, BSON types."
    )
    parser.add_argument("--db-name", default=settings.mongo_db,
                        help=f"MongoDB database. Default: {settings.mongo_db}")
    parser.add_argument("--collection-name", default="summary",
                        help="MongoDB collection. Default: summary")
    parser.add_argument("--sample", type=int, default=0,
                        help="Run on N random documents ($sample). 0 (default) = whole collection.")
    parser.add_argument("--type-fields-from", default=None,
                        help="schema_profile_<mode>_run.json: add its mixed_type_fields to the type queries.")
    parser.add_argument("--only", default=None,
                        help="Comma-separated query names to run. Default: all.")
    parser.add_argument("--output-dir", default=str(BASE_DIR / "output"),
                        help="Directory for the report. Default: <project>/output")
    return parser


def run() -> int:
    args = build_arg_parser().parse_args()
    if args.sample < 0:
        raise SystemExit("--sample must be 0 (whole collection) or a positive number")

    sample = args.sample or None
    mode = f"sample{args.sample}" if sample else "full"

    type_fields = set(DEFAULT_TYPE_FIELDS)
    if args.type_fields_from:
        type_fields |= set(type_fields_from_run_summary(Path(args.type_fields_from)))
    names = [n.strip() for n in args.only.split(",")] if args.only else None
    try:
        queries = select_queries(build_queries(sorted(type_fields)), names)
    except ValueError as exc:
        raise SystemExit(str(exc))

    client = get_mongo_client()
    coll = client[args.db_name][args.collection_name]
    started_at = datetime.now(timezone.utc)
    # A rerun of some queries gets its own file, so it never overwrites a full report
    suffix = f"_only_{started_at:%Y%m%dT%H%M%S}" if names else ""
    out_path = Path(args.output_dir) / f"aggregation_profile_{mode}{suffix}.json"

    report = {
        "mode": mode,
        "db": args.db_name,
        "collection": args.collection_name,
        "started_at_utc": started_at.isoformat(timespec="seconds"),
        "mongodb_version": client.server_info().get("version"),
        "python_version": platform.python_version(),
        "host": socket.gethostname(),
        "type_fields": sorted(type_fields),
        "collection_stats": collection_stats(coll),
        "queries": [],
    }
    logging.info("Starting aggregation profiling: db=%s collection=%s mode=%s queries=%d output=%s",
                 args.db_name, args.collection_name, mode, len(queries), out_path)

    start = time.monotonic()
    for i, query in enumerate(queries, 1):
        logging.info("[%d/%d] %s", i, len(queries), query.name)
        report["queries"].append(run_query(coll, query, sample=sample))
        report["total_duration_s"] = round(time.monotonic() - start, 2)
        write_report(report, out_path)

    errors = [q["name"] for q in report["queries"] if q["status"] != "ok"]
    logging.info("Aggregation profiling completed: %d queries, %d errors in %.1f s. Wrote %s",
                 len(queries), len(errors), report["total_duration_s"], out_path)
    if errors:
        logging.error("Failed queries (rerun with --only): %s", ",".join(errors))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(run())
