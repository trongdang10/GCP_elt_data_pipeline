"""
helper functions for Google Cloud Storage (GCS) interactions.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

from google.cloud import storage
from google.cloud.storage.constants import PUBLIC_ACCESS_PREVENTION_ENFORCED
from config.settings import Settings

import time

logger = logging.getLogger(__name__)


def _client() -> storage.Client:
    settings = Settings()
    return storage.Client(project=settings.gcp_project_id)


def create_bucket(
        bucket_name: Optional[str] = None,
        region: Optional[str] = None,
        storage_class: str = "STANDARD",
) -> None:
    """Create a new GCS bucket with security settings enabled.

    - Uniform bucket-level access: permissions are managed only by IAM (no per-object ACLs).
    - Public access prevention "enforced": the bucket and its objects can never be made public, even by mistake.
    """
    settings = Settings()
    client = _client()

    bucket_name = bucket_name or settings.gcs_raw_bucket
    region = region or settings.gcp_region

    existing = client.lookup_bucket(bucket_name)
    if existing:
        iam = existing.iam_configuration
        if (not iam.uniform_bucket_level_access_enabled
                or iam.public_access_prevention
                != PUBLIC_ACCESS_PREVENTION_ENFORCED):
            logger.warning(
                "Bucket %s exists but security settings differ: "
                "uniform_access=%s, public_access_prevention=%s",
                bucket_name,
                iam.uniform_bucket_level_access_enabled,
                iam.public_access_prevention,
            )
        logger.info("Bucket %s already exists; skipping create.", bucket_name)
        return

    bucket = storage.Bucket(client, name=bucket_name)
    bucket.storage_class = storage_class
    bucket.iam_configuration.uniform_bucket_level_access_enabled = True
    bucket.iam_configuration.public_access_prevention = (
        PUBLIC_ACCESS_PREVENTION_ENFORCED
    )

    logger.info("Creating bucket %s in region %s", bucket_name, region)

    start = time.monotonic()
    client.create_bucket(bucket, location=region)
    duration = time.monotonic() - start
    logger.info("Bucket %s created in %.2f seconds.", bucket_name, duration)


def upload_file(
        local_path: str | Path,
        dest_path: str,
        bucket_name: Optional[str] = None,
) -> None:
    """Upload a file to a GCS bucket."""

    settings = Settings()
    client = _client()

    # Use default bucket if not provided
    bucket_name = bucket_name or settings.gcs_raw_bucket
    local_path = Path(local_path)

    # Validate local file exists
    if not local_path.is_file():
        raise FileNotFoundError(f"Local file {local_path} does not exist.")

    # Upload the file
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(dest_path)

    logger.info("Uploading %s to gs://%s/%s",
                local_path,
                bucket_name,
                dest_path)

    start = time.monotonic()
    blob.upload_from_filename(str(local_path))
    duration = time.monotonic() - start
    logger.info("Upload complete in %.2f seconds.", duration)
