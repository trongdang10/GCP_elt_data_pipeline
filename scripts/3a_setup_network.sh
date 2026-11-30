#!/usr/bin/env bash
# Network and access setup for the Glamira MongoDB VM (step 1.5a).
#
# Design (decision log [1.5], option A2):
#   - The VM has NO external IP address.
#   - SSH only through Identity-Aware Proxy (IAP) TCP forwarding.
#   - Outbound internet (apt, MongoDB repo) through Cloud NAT.
#   - Google APIs (Cloud Storage) through Private Google Access, not through NAT.
#   - OS Login required for every VM in the project.
#
# Usage:
#   source config/env_variable.sh
#   bash scripts/3a_setup_network.sh up        # create / harden (safe to re-run)
#   bash scripts/3a_setup_network.sh nat-down  # delete Cloud NAT + router (the billable part)
#   bash scripts/3a_setup_network.sh down      # nat-down + delete the IAP SSH rule
#
# 'down' does NOT recreate the deleted default rules and does NOT turn off
# Private Google Access or OS Login: those are the secure state and cost nothing.
set -euo pipefail

: "${GCP_PROJECT_ID:?GCP_PROJECT_ID is not set - run: source config/env_variable.sh}"
: "${GCP_REGION:?GCP_REGION is not set - run: source config/env_variable.sh}"

NETWORK="default"
SUBNET="default"
ROUTER="glamira-router"
NAT="glamira-nat"
IAP_RULE="allow-ssh-from-iap"
IAP_RANGE="35.235.240.0/20"  # source range used by IAP TCP forwarding
VM_TAG="iap-ssh"             # the VM must carry this network tag
DEFAULT_RULES=(default-allow-ssh default-allow-rdp default-allow-icmp)

GC=(gcloud --project="$GCP_PROJECT_ID" --quiet)

log() { echo "[$(date '+%H:%M:%S')] $*"; }

# exists <gcloud args of a 'describe' command>: true if the resource exists
exists() { "${GC[@]}" "$@" >/dev/null 2>&1; }

up() {
  log "1/5 Delete default firewall rules open to 0.0.0.0/0"
  for rule in "${DEFAULT_RULES[@]}"; do
    if exists compute firewall-rules describe "$rule"; then
      "${GC[@]}" compute firewall-rules delete "$rule"
      log "    deleted $rule"
    else
      log "    $rule not found, skip"
    fi
  done

  log "2/5 Allow SSH (tcp:22) only from IAP to VMs tagged '$VM_TAG'"
  if exists compute firewall-rules describe "$IAP_RULE"; then
    log "    $IAP_RULE already exists, skip"
  else
    "${GC[@]}" compute firewall-rules create "$IAP_RULE" \
      --network="$NETWORK" \
      --direction=INGRESS \
      --action=ALLOW \
      --rules=tcp:22 \
      --source-ranges="$IAP_RANGE" \
      --target-tags="$VM_TAG" \
      --enable-logging \
      --description="SSH via IAP TCP forwarding only (step 1.5a)"
  fi

  log "3/5 Enable Private Google Access on subnet '$SUBNET' ($GCP_REGION)"
  "${GC[@]}" compute networks subnets update "$SUBNET" \
    --region="$GCP_REGION" \
    --enable-private-ip-google-access

  log "4/5 Cloud Router + Cloud NAT for outbound internet"
  if exists compute routers describe "$ROUTER" --region="$GCP_REGION"; then
    log "    router $ROUTER already exists, skip"
  else
    "${GC[@]}" compute routers create "$ROUTER" \
      --network="$NETWORK" \
      --region="$GCP_REGION"
  fi
  if exists compute routers nats describe "$NAT" --router="$ROUTER" --region="$GCP_REGION"; then
    log "    NAT $NAT already exists, skip"
  else
    "${GC[@]}" compute routers nats create "$NAT" \
      --router="$ROUTER" \
      --region="$GCP_REGION" \
      --auto-allocate-nat-external-ips \
      --nat-all-subnet-ip-ranges
  fi

  log "5/5 Require OS Login for every VM in the project"
  "${GC[@]}" compute project-info add-metadata --metadata=enable-oslogin=TRUE

  log "Done: network and access are set up."
}

nat_down() {
  log "Delete Cloud NAT and Cloud Router"
  if exists compute routers nats describe "$NAT" --router="$ROUTER" --region="$GCP_REGION"; then
    "${GC[@]}" compute routers nats delete "$NAT" --router="$ROUTER" --region="$GCP_REGION"
    log "    deleted NAT $NAT"
  fi
  if exists compute routers describe "$ROUTER" --region="$GCP_REGION"; then
    "${GC[@]}" compute routers delete "$ROUTER" --region="$GCP_REGION"
    log "    deleted router $ROUTER"
  fi
}

down() {
  nat_down
  log "Delete firewall rule $IAP_RULE"
  if exists compute firewall-rules describe "$IAP_RULE"; then
    "${GC[@]}" compute firewall-rules delete "$IAP_RULE"
    log "    deleted $IAP_RULE"
  fi
}

case "${1:-}" in
  up) up ;;
  nat-down) nat_down ;;
  down) down ;;
  *)
    echo "Usage: bash $0 {up|nat-down|down}" >&2
    exit 1
    ;;
esac
