#!/usr/bin/env python3
"""
IP location enrichment (decision log [1.8]), Phase 1 step 5.

- Reads distinct IPs (and events per IP) from the summary collection.
- Looks each IP up in an IP2Location BIN file; placeholder strings become
  NULL and every IP gets a lookup_status.
- Writes a build collection + one CSV, checks the count, then renames the
  build collection to the target (ip_locations; ip_locations_sample for
  --sample runs, so a test never replaces the real collection).
- Logs and the run summary contain counts only, never an IP address.

Outputs:
    MongoDB  <db>.ip_locations            (_id = ip)
    output/ip_locations_<mode>.csv        (stays on the VM until the Phase 2 export)
    output/ip_locations_<mode>_run.json

Run on the VM (MongoDB listens on 127.0.0.1 only):
    source ~/glamira/config/vm_env.sh
    ~/glamira/.venv/bin/python ~/glamira/scripts/7_process_ip_location.py --sample 100000
"""

import argparse
import logging
import platform
import socket
import sys
import time
from pathlib import Path

import IP2Location

from config.settings import settings
from gcp_data_collection.ip_location import (
    LookupStats,
    bin_info,
    build_documents,
    iter_distinct_ips,
    publish_collection,
    utc_now,
    write_results,
    write_run_summary,
)
from gcp_data_collection.mongo import get_mongo_client

BASE_DIR = Path(__file__).resolve().parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "process_ip_location.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Look up the location of every distinct IP with an IP2Location BIN.")
    parser.add_argument("--bin-path", default=str(BASE_DIR / "input" / "IP-COUNTRY-REGION-CITY.BIN"),
                        help="IP2Location BIN file. Default: <project>/input/IP-COUNTRY-REGION-CITY.BIN")
    parser.add_argument("--db-name", default=settings.mongo_db, help=f"MongoDB database. Default: {settings.mongo_db}")
    parser.add_argument("--source-collection", default="summary", help="Collection with the events. Default: summary")
    parser.add_argument("--target-collection", default="ip_locations",
                        help="Result collection. Default: ip_locations (ip_locations_sample with --sample)")
    parser.add_argument("--sample", type=int, default=0,
                        help="Use the IPs of N random events ($sample). 0 (default) = all events.")
    parser.add_argument("--batch-size", type=int, default=10_000, help="Documents per insert. Default: 10000")
    parser.add_argument("--progress-every", type=int, default=500_000, help="Log progress every N IPs. Default: 500000")
    parser.add_argument("--output-dir", default=str(BASE_DIR / "output"), help="Directory for the CSV and run summary.")
    return parser


def run() -> int:
    args = build_arg_parser().parse_args()
    if args.sample < 0:
        raise SystemExit("--sample must be 0 (all events) or a positive number")
    bin_path = Path(args.bin_path)
    if not bin_path.is_file():
        raise SystemExit(f"IP2Location BIN not found: {bin_path.name} (use --bin-path)")

    ipdb = IP2Location.IP2Location(str(bin_path))
    try:
        return enrich(args, ipdb, bin_path)
    finally:
        ipdb.close()


def enrich(args: argparse.Namespace, ipdb: IP2Location.IP2Location, bin_path: Path) -> int:
    sample = args.sample or None
    mode = f"sample{args.sample}" if sample else "full"
    target = args.target_collection if not sample or args.target_collection != "ip_locations" else "ip_locations_sample"
    build = f"{target}_build"
    output_dir = Path(args.output_dir)
    csv_path = output_dir / f"ip_locations_{mode}.csv"

    info = bin_info(ipdb, bin_path)
    client = get_mongo_client()
    db = client[args.db_name]
    source = db[args.source_collection]

    lookup_at = utc_now()
    logging.info("Starting IP location: mode=%s source=%s target=%s bin=%s (IPv4 ranges %d, IPv6 ranges %d)",
                 mode, args.source_collection, target, info.source, info.ipv4_ranges, info.ipv6_ranges)

    db[build].drop()  # leftover of an earlier failed run
    stats = LookupStats()
    start = time.monotonic()
    docs = build_documents(iter_distinct_ips(source, sample=sample), ipdb, info, lookup_at, stats,
                           progress_every=args.progress_every)
    written = write_results(docs, db[build], csv_path, batch_size=args.batch_size)
    lookup_s = time.monotonic() - start

    publish_collection(db, build, target, expected=stats.total_ips)
    total_s = time.monotonic() - start
    logging.info("Lookup + write: %d IPs in %.1f s (%.0f IPs/s); published %s.%s",
                 written, lookup_s, written / lookup_s if lookup_s else 0.0, args.db_name, target)
    for status, n in stats.ips.most_common():
        logging.info("  %-20s %9d IPs  %11d events", status, n, stats.events[status])

    summary_path = write_run_summary(
        {
            "mode": mode,
            "db": args.db_name,
            "source_collection": args.source_collection,
            "target_collection": target,
            "csv": csv_path.name,
            "lookup_at_utc": lookup_at.isoformat(),
            "duration_s": round(total_s, 2),
            "ips_per_s": round(written / lookup_s) if lookup_s else None,
            "bin": {"file": bin_path.name, "source": info.source, "ipv4_ranges": info.ipv4_ranges,
                    "ipv6_ranges": info.ipv6_ranges},
            **stats.as_dict(),
            "documents_written": written,
            "mongodb_version": client.server_info().get("version"),
            "python_version": platform.python_version(),
            "host": socket.gethostname(),
        },
        output_dir / f"ip_locations_{mode}_run.json",
    )
    logging.info("Wrote %s and %s", csv_path.name, summary_path.name)
    return 0


if __name__ == "__main__":
    sys.exit(run())
