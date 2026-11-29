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
    mongo_uri: str = os.environ["MONGO_URI"]
    mongo_db: str = os.environ["MONGO_DB"]


settings = Settings()
