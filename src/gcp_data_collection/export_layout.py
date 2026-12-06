"""
Names shared by the export (gcp_data_collection.export) and the BigQuery load
(gcp_data_collection.bq_load, also deployed in the Cloud Function): sources,
run ids and object names on GCS (decision log [2.2], [2.5]).

Standard library only, so the Cloud Function needs neither pymongo nor bson.

    gs://<bucket>/<prefix>/<run_id>/<source>/part-NNNNN.jsonl.gz
    gs://<bucket>/<prefix>/<run_id>/product_names/product_names.csv
    gs://<bucket>/<prefix>/<run_id>/_manifests/<source>.json   (written last)
"""

import re

SOURCE_SUMMARY = "summary"
SOURCE_IP_LOCATIONS = "ip_locations"
SOURCE_PRODUCT_NAMES = "product_names"
MONGO_SOURCES = (SOURCE_SUMMARY, SOURCE_IP_LOCATIONS)
SOURCES = (*MONGO_SOURCES, SOURCE_PRODUCT_NAMES)

_RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")


def check_run_id(run_id: str) -> str:
    if not _RUN_ID.fullmatch(run_id or ""):
        raise ValueError("run_id: 1-64 characters, letters, digits, '-' and '_', not starting with '-' or '_'")
    return run_id


def part_object_name(prefix: str, run_id: str, source: str, part: int) -> str:
    return f"{prefix}/{run_id}/{source}/part-{part:05d}.jsonl.gz"


def file_object_name(prefix: str, run_id: str, source: str, suffix: str = ".csv") -> str:
    return f"{prefix}/{run_id}/{source}/{source}{suffix}"


def manifest_object_name(prefix: str, run_id: str, source: str) -> str:
    return f"{prefix}/{run_id}/_manifests/{source}.json"
