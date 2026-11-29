#!/usr/bin/env python3
"""
CLI entrypoint to export data from:
- MongoDB collections (running on the VM)
- Local ./output directory

to Google Cloud Storage (raw bucket).

Configuration:
- All connection details are loaded via config.settings.Settings
  (env_variable.sh must be sourced before running).
"""

import argparse
import time
from pathlib import Path

from gcp_data_collection.export_helpers import (
    get_logger,
    export_mongo_collection_to_gcs,
    export_local_output_dir_to_gcs,
)


def build_arg_parser() -> argparse.ArgumentParser:
    """
    Configure CLI arguments for the export pipeline.
    """
    parser = argparse.ArgumentParser(
        description="Export MongoDB collections and local output files to GCS."
    )

    parser.add_argument(
        "--collection-name",
        default="summary",
        help="MongoDB collection name to export (default: summary).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=10_000,
        help="Number of documents per JSONL batch when exporting MongoDB.",
    )
    parser.add_argument(
        "--max-docs",
        type=int,
        default=None,
        help="Optional cap on total documents exported from MongoDB (for sampling/testing).",
    )
    parser.add_argument(
        "--skip-mongo",
        action="store_true",
        help="Skip MongoDB export and only upload local output directory.",
    )
    parser.add_argument(
        "--skip-output-dir",
        action="store_true",
        help="Skip local output directory upload and only export MongoDB.",
    )
    parser.add_argument(
    "--file-prefix",
    default=None,
    help="Optional filename prefix filter when uploading local output directory. ",
    )
    parser.add_argument(
        "--mongo-export-dir",
        default="output/mongo_exports",
        help="Local directory where MongoDB JSONL exports will be written.",
    )
    parser.add_argument(
        "--output-dir",
        default="output",
        help="Local directory containing existing CSV/TXT outputs to upload.",
    )
    parser.add_argument(
        "--mongo-prefix",
        default="mongo",
        help="GCS prefix under raw bucket for MongoDB exports (default: mongo).",
    )
    parser.add_argument(
        "--output-prefix",
        default="output",
        help="GCS prefix under raw bucket for local output files (default: output).",
    )
    

    return parser


def main() -> None:
    """
    High-level orchestration:
    - Optionally export MongoDB collection -> JSONL -> GCS.
    - Optionally upload all local files under ./output -> GCS.
    """
    parser = build_arg_parser()
    args = parser.parse_args()

    logger = get_logger()
    logger.info("Starting export_to_gcs pipeline with args: %s", vars(args))

    # Start timing
    start_time = time.time()

    # 1) MongoDB -> JSONL -> GCS
    if not args.skip_mongo:
        local_export_dir = Path(args.mongo_export_dir)
        bucket_prefix = f"{args.mongo_prefix}/{args.collection_name}"

        export_mongo_collection_to_gcs(
            collection_name=args.collection_name,
            local_export_dir=local_export_dir,
            bucket_prefix=bucket_prefix,
            batch_size=args.batch_size,
            file_prefix=args.file_prefix,
            max_docs=args.max_docs,
        )
    else:
        logger.info("Skipping MongoDB export as requested via --skip-mongo.")

    # 2) Local output/ -> GCS
    if not args.skip_output_dir:
        output_dir = Path(args.output_dir)
        export_local_output_dir_to_gcs(
            output_dir=output_dir,
            bucket_prefix=args.output_prefix,
            file_prefix=args.file_prefix,
        )

    else:
        logger.info("Skipping local output directory export via --skip-output-dir.")

    # End timing
    end_time = time.time()
    duration_sec = end_time - start_time
    duration_min = duration_sec / 60

    logger.info(
        "export_to_gcs pipeline finished successfully. Duration: %.2f mins (%.2f seconds)",
        duration_min,
        duration_sec,
    )


if __name__ == "__main__":
    try:
        main()
    except Exception:
        # Global guardrail: log unexpected fatal errors
        logger = get_logger()
        logger.exception("Fatal error in export_to_gcs pipeline")
        raise
