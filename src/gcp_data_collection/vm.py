"""
Helper functions for Google Compute Engine (GCE) VM management.
"""
from __future__ import annotations

import json
import logging
import time
from pathlib import Path
from typing import Optional

import google.auth
from googleapiclient import discovery
from googleapiclient.errors import HttpError

from config.settings import settings

logger = logging.getLogger(__name__)

_SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]


def service_account_email() -> str:
    """Service account attached to the VM: the pipeline's identity when running on the VM."""
    if not settings.pipeline_sa:
        raise RuntimeError(
            "PIPELINE_SA is not set - run: source config/env_variable.sh")
    return settings.pipeline_sa


def _compute_client():
    """Build a Compute Engine client using Application Default Credentials (ADC)."""
    creds, _ = google.auth.default(scopes=_SCOPES)
    return discovery.build("compute", "v1", credentials=creds, cache_discovery=False)


def _machine_type(zone: str, machine_type: str) -> str:
    return f"zones/{zone}/machineTypes/{machine_type}"


def instance_exists(instance_name: str) -> bool:
    """Return True if the instance already exists in the project+zone."""
    client = _compute_client()
    try:
        client.instances().get(
            project=settings.gcp_project_id,
            zone=settings.gcp_zone,
            instance=instance_name,
        ).execute()
        return True
    except HttpError as exc:  # 404 => not found
        if exc.resp.status == 404:
            return False
        raise


def _wait_for_operation(operation_name: str) -> None:
    """Poll the compute API until the long-running operation is done."""
    client = _compute_client()
    project = settings.gcp_project_id
    zone = settings.gcp_zone
    while True:
        result = client.zoneOperations().get(
            project=project,
            zone=zone,
            operation=operation_name,
        ).execute()

        if result.get("status") == "DONE":
            if "error" in result:
                raise RuntimeError(result["error"])
            logger.info("Operation %s completed.", operation_name)
            return

        time.sleep(3)


def create_vm(
    instance_name: str,
    *,
    machine_type: str = "e2-standard-8",
    boot_disk_size_gb: int = 150,
    boot_disk_type: str = "pd-balanced",
    image_project: str = "ubuntu-os-cloud",
    image_family: str = "ubuntu-2404-lts-amd64",
    tags: Optional[list[str]] = None,
    labels: Optional[dict[str, str]] = None,
    external_ip: bool = False,
    startup_script: Optional[Path] = None,
    dry_run: bool = False,
) -> None:
    """
    Create a VM instance if it does not exist.

    Security defaults (decision log [1.5]):
    - No external IP (external_ip=False): reach the VM through IAP only;
      outbound traffic goes through Cloud NAT / Private Google Access.
    - Shielded VM: Secure Boot, vTPM and integrity monitoring.
    - OS Login required (also enforced project-wide by 3a_setup_network.sh).
    - Runs as the pipeline service account (PIPELINE_SA), not the default
      compute service account.

    tags: network tags, e.g. ["iap-ssh"] so the IAP firewall rule applies.
    labels: key/value labels on the VM and its boot disk; they show up in
      the billing export, so costs can be grouped per component.
    dry_run: log the request body and return without creating anything.
    """
    if instance_exists(instance_name):
        logger.info("Instance %s already exists; skipping create.",
                    instance_name)
        return

    client = _compute_client()
    zone = settings.gcp_zone
    region = settings.gcp_region

    image_response = client.images().getFromFamily(
        project=image_project,
        family=image_family,
    ).execute()
    source_disk_image = image_response["selfLink"]

    metadata_items = [{"key": "enable-oslogin", "value": "TRUE"}]
    if startup_script:
        script_text = Path(startup_script).read_text()
        metadata_items.append({"key": "startup-script", "value": script_text})

    network_interface = {
        "network": "global/networks/default",
        "subnetwork": f"regions/{region}/subnetworks/default",
    }
    if external_ip:
        network_interface["accessConfigs"] = [
            {"type": "ONE_TO_ONE_NAT", "name": "External NAT"}
        ]

    config = {
        "name": instance_name,
        "machineType": _machine_type(zone, machine_type),
        "tags": {"items": tags or []},
        "labels": labels or {},
        "disks": [
            {
                "boot": True,
                "autoDelete": True,
                "initializeParams": {
                    "sourceImage": source_disk_image,
                    "diskSizeGb": boot_disk_size_gb,
                    "diskType": f"zones/{zone}/diskTypes/{boot_disk_type}",
                    "labels": labels or {},
                },
            }
        ],
        "networkInterfaces": [network_interface],
        "serviceAccounts": [
            {
                "email": service_account_email(),
                "scopes": _SCOPES,
            }
        ],
        "shieldedInstanceConfig": {
            "enableSecureBoot": True,
            "enableVtpm": True,
            "enableIntegrityMonitoring": True,
        },
        "metadata": {"items": metadata_items},
    }

    if dry_run:
        logger.info("Dry run, request body:\n%s", json.dumps(config, indent=2))
        return

    logger.info("Creating VM %s in %s (%s, %s GB %s)", instance_name, zone,
                machine_type, boot_disk_size_gb, boot_disk_type)
    start = time.monotonic()
    operation = client.instances().insert(
        project=settings.gcp_project_id,
        zone=zone,
        body=config,
    ).execute()
    _wait_for_operation(operation["name"])
    duration = time.monotonic() - start
    logger.info("VM %s created in %.1f seconds.", instance_name, duration)
