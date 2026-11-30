#!/usr/bin/env python3
"""
Create the MongoDB VM (step 1.5b).

Configuration chosen in decision log [1.5]: e2-standard-8, 150 GB pd-balanced,
Ubuntu 24.04 LTS, no external IP, SSH through IAP only (tag iap-ssh).
Run scripts/3a_setup_network.sh up first.

Usage:
    poetry run python scripts/3_create_vm.py --dry-run   # show request, create nothing
    poetry run python scripts/3_create_vm.py             # create the VM (billing starts)
"""
import argparse
import logging

from gcp_data_collection import vm

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def main():
    parser = argparse.ArgumentParser(description="Create the MongoDB VM.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the request body and exit without creating the VM.",
    )
    args = parser.parse_args()

    vm.create_vm(
        instance_name="glamira-mongo-vm",
        machine_type="e2-standard-8",
        boot_disk_size_gb=150,
        boot_disk_type="pd-balanced",
        image_project="ubuntu-os-cloud",
        image_family="ubuntu-2404-lts-amd64",
        tags=["iap-ssh"],
        labels={"project": "glamira", "component": "mongodb"},
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
