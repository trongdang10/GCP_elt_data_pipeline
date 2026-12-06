#!/usr/bin/env bash
# Deploy bq-gcs-loader (Cloud Run function, gen2) with its GCS trigger (decision log [2.5], step 2.5b).
#
#   source config/env_variable.sh
#   bash cloud_functions/deploy_loader.sh --dry-run   # print the commands only
#   bash cloud_functions/deploy_loader.sh
#
# The function source is assembled in a temporary directory from:
#   cloud_functions/bq_gcs_loader/main.py, requirements.txt (hashes, from poetry.lock)
#   src/gcp_data_collection/bq_load.py, export_layout.py
#   schemas/bigquery/*.json            (the same schemas as scripts/12_load_to_bigquery.py)
#
# Identities (created in step 2.5a):
#   runtime  glamira-loader   read the bucket, write glamira_raw / glamira_sandbox, run jobs
#   trigger  glamira-trigger  receive the GCS events, invoke this service only
#   build    <number>-compute default SA, without roles/editor (narrow build roles, step 2.5c)
# Ingress internal-only, no unauthenticated calls, no retries, one instance.
set -euo pipefail

: "${GCP_PROJECT_ID:?GCP_PROJECT_ID is not set - run: source config/env_variable.sh}"
: "${GCP_REGION:?GCP_REGION is not set - run: source config/env_variable.sh}"
: "${GCS_RAW_BUCKET:?GCS_RAW_BUCKET is not set - run: source config/env_variable.sh}"

DRY_RUN=0
if [[ "${1:-}" == "--dry-run" ]]; then
  DRY_RUN=1
elif [[ $# -gt 0 ]]; then
  echo "usage: $0 [--dry-run]" >&2
  exit 2
fi

FUNCTION=bq-gcs-loader
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOADER_SA="glamira-loader@${GCP_PROJECT_ID}.iam.gserviceaccount.com"
TRIGGER_SA="glamira-trigger@${GCP_PROJECT_ID}.iam.gserviceaccount.com"
PROJECT_NUMBER="${PROJECT_NUMBER:-$(gcloud projects describe "$GCP_PROJECT_ID" --format='value(projectNumber)')}"
BUILD_SA="projects/${GCP_PROJECT_ID}/serviceAccounts/${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$STAGE/gcp_data_collection" "$STAGE/schemas/bigquery"
cp "$ROOT/cloud_functions/bq_gcs_loader/main.py" "$ROOT/cloud_functions/bq_gcs_loader/requirements.txt" "$STAGE/"
cp "$ROOT/src/gcp_data_collection/bq_load.py" "$ROOT/src/gcp_data_collection/export_layout.py" "$STAGE/gcp_data_collection/"
: > "$STAGE/gcp_data_collection/__init__.py"
cp "$ROOT"/schemas/bigquery/*.json "$STAGE/schemas/bigquery/"

echo "Function source ($STAGE):"
(cd "$STAGE" && find . -type f | sort | sed 's/^/  /')

run() {
  printf '+'
  printf ' %q' "$@"
  printf '\n'
  if [[ $DRY_RUN -eq 0 ]]; then
    "$@"
  fi
}

run gcloud functions deploy "$FUNCTION" \
  --project="$GCP_PROJECT_ID" \
  --region="$GCP_REGION" \
  --gen2 \
  --runtime=python312 \
  --source="$STAGE" \
  --entry-point=on_object_finalized \
  --trigger-bucket="$GCS_RAW_BUCKET" \
  --trigger-service-account="$TRIGGER_SA" \
  --service-account="$LOADER_SA" \
  --build-service-account="$BUILD_SA" \
  --ingress-settings=internal-only \
  --no-allow-unauthenticated \
  --timeout=540s \
  --memory=512Mi \
  --max-instances=1 \
  --set-env-vars="PROJECT_ID=${GCP_PROJECT_ID},RAW_BUCKET=${GCS_RAW_BUCKET},BQ_LOCATION=${GCP_REGION},RAW_DATASET=glamira_raw,SANDBOX_DATASET=glamira_sandbox,EXPORT_PREFIX=export"

run gcloud functions add-invoker-policy-binding "$FUNCTION" \
  --project="$GCP_PROJECT_ID" \
  --region="$GCP_REGION" \
  --member="serviceAccount:${TRIGGER_SA}"

if [[ $DRY_RUN -eq 1 ]]; then
  echo "Dry run: nothing deployed."
fi
