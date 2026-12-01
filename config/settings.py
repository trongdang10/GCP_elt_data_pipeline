"""
Configuration settings for the GCP data collection project.
Reads values from environment variables.
"""

from dataclasses import dataclass
import os


@dataclass
class Settings:
    gcp_project_id: str = os.environ["GCP_PROJECT_ID"]
    gcp_region: str = os.environ["GCP_REGION"]
    gcp_zone: str = os.environ["GCP_ZONE"]
    gcs_raw_bucket: str = os.environ["GCS_RAW_BUCKET"]
    pipeline_sa: str = os.environ.get("PIPELINE_SA", "")

    # MongoDB runs on the VM and listens on 127.0.0.1 only (decision log [1.6]).
    # No password here: gcp_data_collection.mongo reads it from Secret Manager.
    # Defaults match config/vm_env.sh.
    mongo_host: str = os.environ.get("MONGO_HOST", "127.0.0.1")
    mongo_port: int = int(os.environ.get("MONGO_PORT", "27017"))
    mongo_db: str = os.environ.get("MONGO_DB", "glamira")
    mongo_app_user: str = os.environ.get("MONGO_APP_USER", "glamira_app")
    mongo_app_secret: str = os.environ.get("MONGO_APP_SECRET", "mongo-app-password")


settings = Settings()
