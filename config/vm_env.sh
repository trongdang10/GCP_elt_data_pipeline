# Environment for scripts that run ON THE VM (step 1.6+).
# Contains NO secrets: MongoDB passwords stay in Secret Manager and are read
# by the scripts at runtime with the VM's service account.
#
# Usage on the VM:  source config/vm_env.sh

_metadata() {
  curl -fsS -H "Metadata-Flavor: Google" \
    "http://metadata.google.internal/computeMetadata/v1/$1"
}

# --- GCP (read from the metadata server, nothing hard-coded) ---
export GCP_PROJECT_ID="$(_metadata project/project-id)"
export GCP_ZONE="$(_metadata instance/zone | awk -F/ '{print $NF}')"
export GCP_REGION="${GCP_ZONE%-*}"
export GCS_RAW_BUCKET="${GCP_PROJECT_ID}-raw-glamira"
export PIPELINE_SA="$(_metadata instance/service-accounts/default/email)"

# --- MongoDB (local only: bindIp 127.0.0.1) ---
export MONGO_HOST="127.0.0.1"
export MONGO_PORT="27017"
export MONGO_DB="glamira"
export MONGO_ADMIN_USER="admin"         # user management only (userAdminAnyDatabase)
export MONGO_APP_USER="glamira_app"     # pipeline user (readWrite on $MONGO_DB)
export MONGO_ADMIN_SECRET="mongo-admin-password"
export MONGO_APP_SECRET="mongo-app-password"

# --- Export (step 2.3): HMAC key for pseudonymization, pinned version ---
export PSEUDONYM_KEY_SECRET="pseudonym-hmac-key"
export PSEUDONYM_KEY_VERSION="1"

unset -f _metadata