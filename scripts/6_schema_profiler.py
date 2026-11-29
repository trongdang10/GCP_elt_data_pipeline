#!/usr/bin/env python3
"""
CLI entrypoint for MongoDB schema profiling.

Responsibilities:
- Parse CLI arguments (MongoDB connection + scan limits + output directory).
- Connect to MongoDB.
- Orchestrate field discovery and profiling using helper functions.
- Emit schema_fields.txt and schema_profile.csv into the output directory.
"""

import argparse
import logging
import time
from pathlib import Path

from pymongo import MongoClient

from gcp_data_collection.schema_profiler_helpers import (
    profile_collection_one_pass,
    write_schema_fields,
    write_schema_profile_csv,
)

# =========================
# Logging configuration
# =========================
BASE_DIR = Path(__file__).resolve().parent.parent
# project root: gcp-data-collection/logs
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
log_file = LOG_DIR / f"schema_profiler.log"

# Cấu hình logging: ghi cả ra file, cả ra console
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(log_file, encoding="utf-8"),  # log file
        logging.StreamHandler(),                          # log ra stdout
    ],
)


# =========================
# CLI argument setup
# =========================

def build_arg_parser() -> argparse.ArgumentParser:
    """
    Configure the command-line interface for the schema profiler.
    This is the single source of truth for runtime parameters.
    """
    parser = argparse.ArgumentParser(
        description="MongoDB schema profiler (including nested fields via dot-notation)."
    )

    parser.add_argument(
        "--uri",
        default="mongodb://localhost:27017",
        help="MongoDB connection string. Default: mongodb://localhost:27017",
    )
    parser.add_argument(
        "--db-name",
        required=True,
        help="Target MongoDB database name.",
    )
    parser.add_argument(
        "--collection-name",
        required=True,
        help="Target MongoDB collection name to profile.",
    )
    parser.add_argument(
        "--scan-limit",
        type=int,
        default=100000,
        help=(
            "Max number of documents to scan for discovery and profiling. "
            "Use a positive integer for sampling, or 0/negative for full collection."
        ),
    )
    parser.add_argument(
        "--output-dir",
        default="output",
        help="Directory where schema_fields.txt and schema_profile.csv will be written.",
    )

    return parser


# =========================
# Orchestration logic
# =========================

# Core orchestration function: wires up MongoDB and helper utilities
def run() -> None:
    """
    Orchestration for one-pass schema profiling:

    1) Parse CLI arguments.
    2) Connect to MongoDB.
    3) Run one-pass profiling (discover + profile).
    4) Write:
        - schema_fields.txt
        - schema_profile.csv
    """

    parser = build_arg_parser()
    args = parser.parse_args()

    # Configure basic logging for operational visibility
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    output_dir = Path(args.output_dir)

    # Normalize scan_limit semantics
    scan_limit = args.scan_limit if args.scan_limit and args.scan_limit > 0 else None

    # Create MongoDB client – context-managed for clean shutdown
    client = MongoClient(args.uri)
    db = client[args.db_name]
    coll = db[args.collection_name]

    logging.info(
        "Starting schema profiling: db=%s collection=%s scan_limit=%s output_dir=%s",
        args.db_name,
        args.collection_name,
        args.scan_limit,
        output_dir,
    )

    # One-pass profiling
    logging.info("Profiling collection (including nested fields)...")
    start = time.monotonic()
    profiles = profile_collection_one_pass(coll, scan_limit=scan_limit)
    duration = time.monotonic() - start
    logging.info(
        "One-pass profiling completed: %d fields profiled in %.2f seconds "
        "(total_docs=%s)",
        len(profiles),
        duration,
        profiles[0].total_docs if profiles else 0,
    )

    # Write schema_fields.txt (derived from profiles)
    fields_path = write_schema_fields(profiles, output_dir=output_dir)
    logging.info(
        "Field list exported to %s (derived from one-pass stats, no extra DB scan).",
        fields_path,
    )

    # Write schema_profile.csv
    csv_path = write_schema_profile_csv(profiles, output_dir=output_dir)
    logging.info(
        "Field profile exported to %s.",
        csv_path,
    )

    logging.info("Schema profiling workflow completed successfully.")


# Standard Python entrypoint guard
if __name__ == "__main__":
    run()
