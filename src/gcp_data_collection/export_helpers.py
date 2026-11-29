"""
Helpers for exporting data from MongoDB and local output directory to Google Cloud Storage.

Responsibilities:
- Connect to MongoDB using central settings.
- Stream documents in batches from a collection.
- Write batches to JSONL files on local disk.
- Upload local files to GCS raw bucket.
- Provide a shared logger for the export pipeline.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, Iterable, List, Tuple

from google.cloud import storage
from google.api_core.exceptions import GoogleAPIError
from pymongo import MongoClient
from pymongo.collection import Collection
from pymongo.errors import PyMongoError

from config.settings import settings


# Base directories for logs and local exports
LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)

EXPORT_BASE_DIR = Path("output")
EXPORT_BASE_DIR.mkdir(exist_ok=True)


def get_logger() -> logging.Logger:
    """
    Configure and return a logger dedicated to the export_to_gcs pipeline.
    Logs to both console and a dedicated file.
    """
    logger = logging.getLogger("export_to_gcs")
    if logger.handlers:
        # Logger already configured; avoid duplicate handlers when imported multiple times.
        return logger

    logger.setLevel(logging.INFO)

    # File handler for persistent logs
    file_handler = logging.FileHandler(LOG_DIR / "export_to_gcs.log")
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    )

    # Console handler for real-time feedback
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    )

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger


def get_mongo_collection(collection_name: str) -> Collection:
    """
    Create a MongoClient using settings.mongo_uri and return the target collection.
    Connection details are fully managed via environment variables.
    """
    client = MongoClient(settings.mongo_uri)
    db = client[settings.mongo_db]
    return db[collection_name]


def stream_collection_batches(
    coll: Collection,
    batch_size: int = 10_000,
    max_docs: int | None = None,
) -> Iterable[List[Dict[str, Any]]]:
    """
    Stream documents from a MongoDB collection in memory-friendly batches.

    - coll: target MongoDB collection.
    - batch_size: number of docs per batch.
    - max_docs: upper bound on total documents to read (for sampling/testing).

    Yields:
        List[dict]: a batch of documents from the collection.
    """
    cursor = coll.find({}, batch_size=batch_size)

    batch: List[Dict[str, Any]] = []
    count = 0

    for doc in cursor:
        # Optional cap on total docs processed
        if max_docs is not None and count >= max_docs:
            break

        # Remove MongoDB internal _id if needed, or convert to string
        if "_id" in doc:
            doc["_id"] = str(doc["_id"])

        batch.append(doc)
        count += 1

        if len(batch) >= batch_size:
            yield batch
            batch = []

    if batch:
        # Yield remaining partial batch
        yield batch


def write_batches_to_jsonl(
    batches: Iterable[List[Dict[str, Any]]],
    local_export_dir: Path,
    base_name: str,
    logger: logging.Logger,
) -> List[Tuple[Path, int]]:
    """
    Write each batch to a separate JSONL file in local_export_dir.

    - batches: iterable of document batches.
    - local_export_dir: where JSONL files will be created.
    - base_name: logical name prefix for files (e.g. 'summary').

    Returns:
        List of (file_path, record_count) tuples for downstream upload.
    """
    local_export_dir.mkdir(parents=True, exist_ok=True)

    results: List[Tuple[Path, int]] = []
    file_idx = 1

    for batch in batches:
        record_count = len(batch)
        if record_count == 0:
            continue

        filename = f"{base_name}_{file_idx:04d}.jsonl"
        path = local_export_dir / filename

        logger.info("Writing JSONL batch file: %s (%d records)",
                    path, record_count)

        with path.open("w", encoding="utf-8") as f:
            for doc in batch:
                f.write(json.dumps(doc, ensure_ascii=False) + "\n")

        results.append((path, record_count))
        file_idx += 1

    return results


def get_gcs_client() -> storage.Client:
    """
    Create and return a GCS client using Application Default Credentials (ADC).
    """
    return storage.Client(project=settings.gcp_project_id)


def upload_file_to_gcs(
    local_path: Path,
    bucket_prefix: str,
    logger: logging.Logger,
) -> str:
    """
    Upload a single local file to the raw GCS bucket under the given prefix.

    - local_path: path to the local file.
    - bucket_prefix: logical prefix in the bucket (e.g. 'mongo/summary').

    Returns:
        The full GCS URI (gs://...) for logging / auditing.
    """
    client = get_gcs_client()
    bucket = client.bucket(settings.gcs_raw_bucket)

    # Compose the GCS object path
    blob_name = f"{bucket_prefix}/{local_path.name}"
    blob = bucket.blob(blob_name)

    logger.info("Uploading %s to gs://%s/%s", local_path,
                settings.gcs_raw_bucket, blob_name)

    try:
        blob.upload_from_filename(str(local_path))
    except GoogleAPIError as exc:
        logger.error("Failed to upload %s: %s", local_path, exc)
        raise

    gcs_uri = f"gs://{settings.gcs_raw_bucket}/{blob_name}"
    logger.info("Upload complete: %s", gcs_uri)
    return gcs_uri


def export_mongo_collection_to_gcs(
    collection_name: str,
    local_export_dir: Path,
    bucket_prefix: str,
    batch_size: int = 10_000,
    max_docs: int | None = None,
) -> None:
    """
    High-level orchestration:
    - Read from MongoDB collection in batches.
    - Write each batch to a JSONL file.
    - Upload all JSONL files to GCS.

    This function is idempotent at the file level: if rerun, it will re-create
    JSONL files and re-upload them with the same names.
    """
    logger = get_logger()
    logger.info(
        "Starting MongoDB export: collection=%s, batch_size=%d, max_docs=%s",
        collection_name,
        batch_size,
        max_docs,
    )

    try:
        coll = get_mongo_collection(collection_name)
    except PyMongoError as exc:
        logger.error("Failed to connect to MongoDB: %s", exc)
        raise

    try:
        batches = stream_collection_batches(
            coll, batch_size=batch_size, max_docs=max_docs)
        batch_files = write_batches_to_jsonl(
            batches=batches,
            local_export_dir=local_export_dir,
            base_name=collection_name,
            logger=logger,
        )
    except PyMongoError as exc:
        logger.error(
            "Error while streaming/serializing MongoDB collection %s: %s", collection_name, exc)
        raise

    total_records = sum(count for _, count in batch_files)
    logger.info(
        "Finished writing %d JSONL files for collection %s (%d total records)",
        len(batch_files),
        collection_name,
        total_records,
    )

    # Upload all JSONL files to GCS
    for path, count in batch_files:
        try:
            upload_file_to_gcs(
                local_path=path, bucket_prefix=bucket_prefix, logger=logger)
        except GoogleAPIError:
            logger.error(
                "Skipping file after upload failure: %s (records: %d)", path, count)
            # Depending on requirements you may choose to continue or re-raise.
            continue

    logger.info("MongoDB export completed for collection %s", collection_name)


def export_local_output_dir_to_gcs(
    output_dir: Path,
    bucket_prefix: str,
) -> None:
    """
    Export all existing files in the given output_dir to GCS under the given prefix.

    This is meant to ship previously generated CSV/TXT artifacts (ip_locations, product_names, schema, etc.).
    """
    logger = get_logger()
    logger.info("Starting export of local output directory: %s", output_dir)

    if not output_dir.is_dir():
        logger.warning("Output directory does not exist: %s", output_dir)
        return

    client = get_gcs_client()
    bucket = client.bucket(settings.gcs_raw_bucket)

    # Iterate over all files in the output directory (non-recursive)
    for path in sorted(output_dir.iterdir()):
        if not path.is_file():
            continue

        blob_name = f"{bucket_prefix}/{path.name}"
        blob = bucket.blob(blob_name)

        logger.info("Uploading local file %s to gs://%s/%s",
                    path, settings.gcs_raw_bucket, blob_name)

        try:
            blob.upload_from_filename(str(path))
        except GoogleAPIError as exc:
            logger.error("Failed to upload %s: %s", path, exc)
            continue

    logger.info("Local output directory export completed: %s", output_dir)
