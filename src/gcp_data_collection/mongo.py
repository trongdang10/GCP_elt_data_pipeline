"""
MongoDB connection for every pipeline script (decision log [1.7a]).

Security:
- The password is never stored in a file, an environment variable or a URI.
  It is read from Secret Manager at runtime with Application Default
  Credentials (on the VM: the service account glamira-vm, which can read only
  the app secret; on the Mac: your own gcloud login).
- The password is passed to MongoClient as a separate argument and is never
  logged.
- MongoDB listens on 127.0.0.1 only, so these scripts must run on the VM.
"""

from __future__ import annotations

import logging
from functools import lru_cache
from typing import Tuple

import google_crc32c
from google.cloud import secretmanager
from pymongo import MongoClient
from pymongo.database import Database

from config.settings import settings

logger = logging.getLogger(__name__)


def read_secret_bytes(secret_id: str, version: str = "latest") -> Tuple[bytes, str]:
    """
    Return (payload, version number) of a Secret Manager secret. Never print or
    log the payload. The payload's CRC32C is checked against the one Secret
    Manager sends.
    """
    client = secretmanager.SecretManagerServiceClient()
    name = client.secret_version_path(settings.gcp_project_id, secret_id, version)
    response = client.access_secret_version(request={"name": name})
    data = response.payload.data
    expected = response.payload.data_crc32c
    if expected and google_crc32c.value(data) != expected:
        raise RuntimeError(f"Secret {secret_id}: payload CRC32C mismatch")
    return data, response.name.rsplit("/", 1)[-1]


def read_secret(secret_id: str, version: str = "latest") -> str:
    """Return the value of a Secret Manager secret as text. Never print or log it."""
    return read_secret_bytes(secret_id, version)[0].decode("utf-8")


@lru_cache(maxsize=1)
def get_mongo_client() -> MongoClient:
    """
    Return one authenticated MongoClient, shared by the whole process.

    Fails within 5 seconds (instead of hanging for 30) if MongoDB is not
    reachable or the credentials are wrong.
    """
    client = MongoClient(
        host=settings.mongo_host,
        port=settings.mongo_port,
        username=settings.mongo_app_user,
        password=read_secret(settings.mongo_app_secret),
        authSource="admin",
        appname="glamira-pipeline",
        serverSelectionTimeoutMS=5_000,
    )
    client.admin.command("ping")  # connect + authenticate now, fail fast
    logger.info(
        "Connected to MongoDB %s:%s as %s",
        settings.mongo_host,
        settings.mongo_port,
        settings.mongo_app_user,
    )
    return client


def get_db() -> Database:
    """Return the pipeline database (settings.mongo_db)."""
    return get_mongo_client()[settings.mongo_db]
