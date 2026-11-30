#!/usr/bin/env bash
# Restore the Glamira dump from GCS into MongoDB (step 1.6d). Run ON THE VM,
# inside tmux so an SSH disconnect does not kill it.
#
#   source config/vm_env.sh
#   bash scripts/5_mongodb_restore.sh download   # stream gs://.../tar.gz | tar -xz (no tar on disk)
#   bash scripts/5_mongodb_restore.sh restore    # mongorestore countly.* -> glamira.*
#   bash scripts/5_mongodb_restore.sh verify     # document count + indexes
#   bash scripts/5_mongodb_restore.sh cleanup    # delete the extracted dump (33 GB)
#   bash scripts/5_mongodb_restore.sh all        # download + restore + verify (no cleanup)
#
# Each phase logs its duration. The password is passed to mongorestore through
# a temporary config file (mode 600, deleted on exit), never on the command line.
set -euo pipefail

: "${GCS_RAW_BUCKET:?Run: source config/vm_env.sh}"
: "${MONGO_HOST:?Run: source config/vm_env.sh}"
: "${MONGO_PORT:?Run: source config/vm_env.sh}"
: "${MONGO_DB:?Run: source config/vm_env.sh}"
: "${MONGO_APP_USER:?Run: source config/vm_env.sh}"
: "${MONGO_APP_SECRET:?Run: source config/vm_env.sh}"

GCS_URI="${GCS_URI:-gs://${GCS_RAW_BUCKET}/glamira_ubl_oct2019_nov2019.tar.gz}"
WORK_DIR="${WORK_DIR:-$HOME/glamira_restore}"
DUMP_DIR="$WORK_DIR/dump"
SRC_DB="${SRC_DB:-countly}"                  # database name inside the dump
WORKERS="${WORKERS:-8}"                      # insertion workers for the one big collection
EXPECTED_DOCS="${EXPECTED_DOCS:-41432473}"   # summary docs exported in run 1 (decision log)
MONGO_URL="mongodb://${MONGO_HOST}:${MONGO_PORT}/admin"
CONF_FILE=""                                 # temporary mongorestore config (holds the password)
trap 'if [[ -n "$CONF_FILE" ]]; then rm -f "$CONF_FILE"; fi' EXIT

log() { printf '[%s] %s\n' "$(date +'%F %T')" "$*"; }

timed() {  # timed <label> <command...>
  local label=$1 start end
  shift
  start=$(date +%s)
  "$@"
  end=$(date +%s)
  log "$label took $((end - start)) s"
}

secret() { gcloud secrets versions access latest --secret="$1"; }

download() {
  if [[ -f "$DUMP_DIR/$SRC_DB/summary.bson" ]]; then
    log "Dump already extracted in $DUMP_DIR, skip (run cleanup to start over)"
    return 0
  fi
  mkdir -p "$WORK_DIR"
  log "Streaming $GCS_URI into $WORK_DIR (download and extract at the same time)"
  gcloud storage cat "$GCS_URI" | tar -xz -C "$WORK_DIR"
  ls -l "$DUMP_DIR/$SRC_DB"
}

restore() {
  if [[ ! -d "$DUMP_DIR/$SRC_DB" ]]; then
    log "ERROR: $DUMP_DIR/$SRC_DB not found; run download first"
    exit 1
  fi
  CONF_FILE=$(mktemp)                # created with mode 600; removed by the EXIT trap
  printf 'password: %s\n' "$(secret "$MONGO_APP_SECRET")" > "$CONF_FILE"

  log "mongorestore ${SRC_DB}.* -> ${MONGO_DB}.* (workers per collection: $WORKERS)"
  mongorestore \
    --host="$MONGO_HOST" --port="$MONGO_PORT" \
    --username="$MONGO_APP_USER" --authenticationDatabase=admin \
    --config="$CONF_FILE" \
    --nsInclude="${SRC_DB}.*" --nsFrom="${SRC_DB}.*" --nsTo="${MONGO_DB}.*" \
    --drop \
    --numInsertionWorkersPerCollection="$WORKERS" \
    "$DUMP_DIR"

  rm -f "$CONF_FILE"
  CONF_FILE=""
}

verify() {
  local js
  js=$(cat <<'JS'
const env = process.env;
db.getSiblingDB('admin').auth(env.MONGO_APP_USER, env.MONGO_APP_PW);
const coll = db.getSiblingDB(env.MONGO_DB).summary;
const count = coll.countDocuments({});
print('summary documents: ' + count + ' (expected ' + env.EXPECTED_DOCS + ')');
print('indexes: ' + coll.getIndexes().map(i => i.name).join(', '));
const s = db.getSiblingDB(env.MONGO_DB).stats();
const gb = (bytes) => (bytes / 1024 ** 3).toFixed(2);
print('dataSize GB: ' + gb(s.dataSize) + ', storageSize GB: ' + gb(s.storageSize)
      + ', indexSize GB: ' + gb(s.indexSize));
if (count !== Number(env.EXPECTED_DOCS)) { throw new Error('document count mismatch'); }
print('PASS document count matches');
JS
)
  MONGO_APP_PW="$(secret "$MONGO_APP_SECRET")" EXPECTED_DOCS="$EXPECTED_DOCS" \
    mongosh --quiet "$MONGO_URL" --eval "$js"
  df -h /
}

cleanup() {
  log "Deleting $WORK_DIR"
  rm -rf "$WORK_DIR"
  df -h /
}

case "${1:-}" in
  download) timed "download+extract" download ;;
  restore) timed "restore (data + indexes)" restore ;;
  verify) timed "verify" verify ;;
  cleanup) cleanup ;;
  all)
    timed "download+extract" download
    timed "restore (data + indexes)" restore
    timed "verify" verify
    ;;
  *)
    echo "Usage: bash $0 {download|restore|verify|cleanup|all}" >&2
    exit 1
    ;;
esac