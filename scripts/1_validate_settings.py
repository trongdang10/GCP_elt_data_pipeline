#!/usr/bin/env python3
"""
Sanity-check config/settings.py against environment variables and
Application Default Credentials (ADC).
Run with: poetry run python scripts/1_validate_settings.py
"""

from config.settings import settings
from google.auth.exceptions import DefaultCredentialsError
import google.auth
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def check_adc() -> None:
    try:
        creds, adc_project = google.auth.default()
    except DefaultCredentialsError as exc:
        raise SystemExit(
            "No Application Default Credentials found. "
            "Run: gcloud auth application-default login"
        ) from exc
    print(
        f"  ADC:          OK ({type(creds).__name__}, adc_project={adc_project})")


def main() -> None:
    print("Loaded settings:")
    print(f"  GCP project:  {settings.gcp_project_id}")
    print(f"  Region/Zone:  {settings.gcp_region} / {settings.gcp_zone}")
    print(f"  Raw bucket:   {settings.gcs_raw_bucket}")
    print(f"  Pipeline SA:  {settings.pipeline_sa or '(not set)'}")
    print(f"  Mongo DB:     {settings.mongo_db}")
    print(f"  Mongo user:   {settings.mongo_app_user}@{settings.mongo_host}:{settings.mongo_port}"
          f" (password: Secret Manager '{settings.mongo_app_secret}')")

    check_adc()
    print("All required environment variables and credentials are present.")


if __name__ == "__main__":
    main()
