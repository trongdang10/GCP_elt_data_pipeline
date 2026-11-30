#!/usr/bin/env bash
# Install and secure MongoDB 8.0 on the VM (step 1.6c). Run ON THE VM.
#
#   source config/vm_env.sh
#   bash scripts/4_install_mongo.sh install   # packages + mongod.conf + start (idempotent)
#   bash scripts/4_install_mongo.sh users     # create admin + app users (idempotent)
#   bash scripts/4_install_mongo.sh verify    # smoke test: positive and negative checks
#   bash scripts/4_install_mongo.sh all       # install + users + verify
#
# Security (decision log [1.6]):
#   - bindIp 127.0.0.1: MongoDB is reachable only from the VM itself.
#   - authorization enabled; two users: admin (user management only) and
#     glamira_app (readWrite on the glamira database only).
#   - Passwords come from Secret Manager; they are never printed, never put on
#     a command line (visible in `ps`), only passed to mongosh via its environment.
set -euo pipefail

: "${MONGO_HOST:?Run: source config/vm_env.sh}"
: "${MONGO_PORT:?Run: source config/vm_env.sh}"
: "${MONGO_DB:?Run: source config/vm_env.sh}"
: "${MONGO_ADMIN_USER:?Run: source config/vm_env.sh}"
: "${MONGO_APP_USER:?Run: source config/vm_env.sh}"
: "${MONGO_ADMIN_SECRET:?Run: source config/vm_env.sh}"
: "${MONGO_APP_SECRET:?Run: source config/vm_env.sh}"

MONGO_VERSION="8.0"
KEYRING="/usr/share/keyrings/mongodb-server-${MONGO_VERSION}.gpg"
APT_LIST="/etc/apt/sources.list.d/mongodb-org-${MONGO_VERSION}.list"
MONGO_URL="mongodb://${MONGO_HOST}:${MONGO_PORT}/admin"

log() { printf '[%s] %s\n' "$(date +'%F %T')" "$*"; }

secret() { gcloud secrets versions access latest --secret="$1"; }

install_mongo() {
  if command -v mongod >/dev/null 2>&1; then
    log "mongod already installed: $(mongod --version | head -1)"
  else
    log "Installing MongoDB ${MONGO_VERSION}"
    sudo apt-get update -q
    sudo apt-get install -y -q gnupg curl
    curl -fsSL "https://www.mongodb.org/static/pgp/server-${MONGO_VERSION}.asc" \
      | sudo gpg --dearmor --yes -o "$KEYRING"
    echo "deb [ arch=amd64,arm64 signed-by=${KEYRING} ] https://repo.mongodb.org/apt/ubuntu $(lsb_release -sc)/mongodb-org/${MONGO_VERSION} multiverse" \
      | sudo tee "$APT_LIST" >/dev/null
    sudo apt-get update -q
    sudo apt-get install -y -q mongodb-org
  fi

  log "Writing /etc/mongod.conf (bindIp 127.0.0.1, authorization enabled)"
  if [[ ! -f /etc/mongod.conf.orig ]]; then
    sudo cp /etc/mongod.conf /etc/mongod.conf.orig
  fi
  sudo tee /etc/mongod.conf >/dev/null <<'CONF'
# Managed by scripts/4_install_mongo.sh (step 1.6). Original: /etc/mongod.conf.orig
storage:
  dbPath: /var/lib/mongodb
systemLog:
  destination: file
  logAppend: true
  path: /var/log/mongodb/mongod.log
net:
  port: 27017
  bindIp: 127.0.0.1
processManagement:
  timeZoneInfo: /usr/share/zoneinfo
security:
  authorization: enabled
CONF

  sudo systemctl enable mongod
  sudo systemctl restart mongod

  log "Waiting for mongod to accept connections"
  for _ in $(seq 1 30); do
    if mongosh --quiet "$MONGO_URL" --eval 'db.runCommand({ ping: 1 }).ok' >/dev/null 2>&1; then
      log "mongod is up: $(mongod --version | head -1)"
      return 0
    fi
    sleep 1
  done
  log "ERROR: mongod did not start; see /var/log/mongodb/mongod.log"
  exit 1
}

create_users() {
  log "Creating users (passwords from Secret Manager)"
  # The JS reads everything from the environment, so no password is on the command line.
  local js
  js=$(cat <<'JS'
const env = process.env;
const admin = db.getSiblingDB('admin');
function authAsAdmin() {
  try { admin.auth(env.MONGO_ADMIN_USER, env.MONGO_ADMIN_PW); return true; }
  catch (e) { return false; }
}
if (!authAsAdmin()) {
  // No users yet: the localhost exception allows creating the first user.
  admin.createUser({ user: env.MONGO_ADMIN_USER, pwd: env.MONGO_ADMIN_PW,
                     roles: [{ role: 'userAdminAnyDatabase', db: 'admin' }] });
  print('created user ' + env.MONGO_ADMIN_USER);
  if (!authAsAdmin()) { throw new Error('cannot authenticate as ' + env.MONGO_ADMIN_USER); }
} else {
  print('user ' + env.MONGO_ADMIN_USER + ' already exists, skip');
}
if (admin.getUser(env.MONGO_APP_USER) === null) {
  admin.createUser({ user: env.MONGO_APP_USER, pwd: env.MONGO_APP_PW,
                     roles: [{ role: 'readWrite', db: env.MONGO_DB }] });
  print('created user ' + env.MONGO_APP_USER + ' (readWrite on ' + env.MONGO_DB + ')');
} else {
  print('user ' + env.MONGO_APP_USER + ' already exists, skip');
}
JS
)
  MONGO_ADMIN_PW="$(secret "$MONGO_ADMIN_SECRET")" \
  MONGO_APP_PW="$(secret "$MONGO_APP_SECRET")" \
    mongosh --quiet "$MONGO_URL" --eval "$js"
}

verify() {
  log "Smoke test"
  local js
  js=$(cat <<'JS'
const env = process.env;
let failed = 0;
function check(name, ok) { print((ok ? 'PASS ' : 'FAIL ') + name); if (!ok) failed++; }
function denied(fn) {
  try { fn(); return false; }
  catch (e) { return /not authorized|requires authentication|Unauthorized/i.test(String(e)); }
}
const admin = db.getSiblingDB('admin');
const app = db.getSiblingDB(env.MONGO_DB);

// 1. Without logging in, reading data must be refused.
check('unauthenticated read is denied', denied(() => app.smoke_test.findOne()));

// 2. App user can write, read and drop in its own database.
admin.auth(env.MONGO_APP_USER, env.MONGO_APP_PW);
app.smoke_test.insertOne({ check: 'smoke', at: new Date() });
check('app user can insert and read', app.smoke_test.countDocuments({ check: 'smoke' }) >= 1);
app.smoke_test.drop();

// 3. App user must NOT manage users or touch other databases.
check('app user cannot create users', denied(() =>
  admin.createUser({ user: 'should_fail', pwd: 'x', roles: [] })));
check('app user cannot write to another database', denied(() =>
  db.getSiblingDB('other_db').t.insertOne({ x: 1 })));

if (failed > 0) { throw new Error(failed + ' check(s) failed'); }
print('all checks passed');
JS
)
  MONGO_APP_PW="$(secret "$MONGO_APP_SECRET")" \
    mongosh --quiet "$MONGO_URL" --eval "$js"

  log "Listening sockets for port ${MONGO_PORT} (expect 127.0.0.1 only):"
  sudo ss -ltnp | grep ":${MONGO_PORT} " || true
}

case "${1:-}" in
  install) install_mongo ;;
  users) create_users ;;
  verify) verify ;;
  all) install_mongo; create_users; verify ;;
  *)
    echo "Usage: bash $0 {install|users|verify|all}" >&2
    exit 1
    ;;
esac