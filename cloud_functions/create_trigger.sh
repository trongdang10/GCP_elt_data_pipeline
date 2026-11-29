cat > cloud_functions/create_trigger.sh <<'EOF'
#!/usr/bin/env bash
# Deploy the bq-gcs-loader Cloud Run function and its Eventarc trigger on the raw bucket.
# Requires: source config/env_variable.sh (GCP_PROJECT_ID, GCP_REGION, GCS_RAW_BUCKET, INVOKER_SA)
#
# INVOKER_SA needs at least these roles:
#   roles/run.invoker, roles/eventarc.eventReceiver,
#   roles/storage.objectViewer, roles/bigquery.jobUser, roles/bigquery.dataEditor
# (Exact IAM setup is decided in Phase 2.)
set -euo pipefail

: "${GCP_PROJECT_ID:?GCP_PROJECT_ID is not set - run: source config/env_variable.sh}"
: "${GCP_REGION:?GCP_REGION is not set - run: source config/env_variable.sh}"
: "${GCS_RAW_BUCKET:?GCS_RAW_BUCKET is not set - run: source config/env_variable.sh}"
: "${INVOKER_SA:?INVOKER_SA is not set - run: source config/env_variable.sh}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

gcloud run deploy bq-gcs-loader \
  --project="$GCP_PROJECT_ID" \
  --region="$GCP_REGION" \
  --source="$SCRIPT_DIR/bq_gcs_loader" \
  --function=trigger_bigquery_load

gcloud eventarc triggers create bq-gcs-loader-trigger \
  --project="$GCP_PROJECT_ID" \
  --location="$GCP_REGION" \
  --destination-run-service=bq-gcs-loader \
  --destination-run-region="$GCP_REGION" \
  --event-filters="type=google.cloud.storage.object.v1.finalized" \
  --event-filters="bucket=${GCS_RAW_BUCKET}" \
  --service-account="${INVOKER_SA}"
EOF