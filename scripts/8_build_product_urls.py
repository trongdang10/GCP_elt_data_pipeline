#!/usr/bin/env python3
"""
Product id -> URL list (decision log [1.9]), Phase 1 step 6, before crawling.

- Reads product ids and page URLs from the 7 event types of step 6 (one
  aggregation; query strings are cut inside MongoDB).
- Writes a build collection + one CSV, checks the count, then renames the
  build collection to the target (product_urls; product_urls_sample for
  --sample runs, so a test never replaces the real collection).
- Full runs also count checkout_success cart lines whose product is not in
  the list (--skip-cart-check to leave it out) and write every such product
  id to a CSV (extra input of the crawler, decision log [1.10]).
- --cart-check-only: only the cart check, against the product ids already in
  the target collection (no aggregation, nothing republished).
- Logs and the run summary hold counts, host names and catalog product ids.

Outputs:
    MongoDB  <db>.product_urls            (_id = product_id)
    output/product_urls_<mode>.csv        (input of the crawler, step 1.10)
    output/product_urls_<mode>_run.json
    output/cart_missing_product_ids.csv   (full runs and --cart-check-only)

Run on the VM (MongoDB listens on 127.0.0.1 only):
    source ~/glamira/config/vm_env.sh
    ~/glamira/.venv/bin/python ~/glamira/scripts/8_build_product_urls.py --sample 100000
    ~/glamira/.venv/bin/python ~/glamira/scripts/8_build_product_urls.py --cart-check-only
"""

import argparse
import logging
import platform
import socket
import sys
import time
from pathlib import Path

from config.settings import settings
from gcp_data_collection.ip_location import publish_collection, utc_now, write_run_summary
from gcp_data_collection.mongo import get_mongo_client
from gcp_data_collection.product_urls import (
    ProductUrlBuilder,
    cart_query,
    check_cart_coverage,
    iter_url_groups,
    write_cart_missing_ids,
    write_results,
)

BASE_DIR = Path(__file__).resolve().parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "build_product_urls.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Build the product id -> URL list for the product name crawler.")
    parser.add_argument("--db-name", default=settings.mongo_db, help=f"MongoDB database. Default: {settings.mongo_db}")
    parser.add_argument("--source-collection", default="summary", help="Collection with the events. Default: summary")
    parser.add_argument("--target-collection", default="product_urls",
                        help="Result collection. Default: product_urls (product_urls_sample with --sample)")
    parser.add_argument("--sample", type=int, default=0,
                        help="Use N random events ($sample). 0 (default) = all events. Skips the cart check.")
    parser.add_argument("--skip-cart-check", action="store_true", help="Do not count unmatched checkout_success lines.")
    parser.add_argument("--cart-check-only", action="store_true",
                        help="Only the cart check, against the ids already in --target-collection.")
    parser.add_argument("--batch-size", type=int, default=10_000, help="Documents per insert. Default: 10000")
    parser.add_argument("--output-dir", default=str(BASE_DIR / "output"), help="Directory for the CSV and run summary.")
    return parser


def run_cart_check(source, product_ids, output_dir: Path):
    """Count unmatched cart lines; write every missing id to a CSV. Returns (summary, seconds)."""
    t0 = time.monotonic()
    query, projection = cart_query()
    cursor = source.find(query, projection, batch_size=10_000)
    try:
        cart = check_cart_coverage(cursor, product_ids)
    finally:
        cursor.close()
    missing_csv = output_dir / "cart_missing_product_ids.csv"
    listed = write_cart_missing_ids(cart.pop("missing_products"), missing_csv)
    cart["missing_products_csv"] = missing_csv.name
    cart["missing_products_csv_rows"] = listed
    cart_s = time.monotonic() - t0
    logging.info("Cart check: %d of %d lines not in the product list (%d distinct products) in %.1f s; %d ids in %s",
                 cart["lines_not_in_product_list"], cart["lines"],
                 cart["distinct_cart_products_not_in_list"], cart_s, listed, missing_csv.name)
    return cart, cart_s


def run_cart_check_only(args) -> int:
    output_dir = Path(args.output_dir)
    client = get_mongo_client()
    db = client[args.db_name]
    product_ids = set(db[args.target_collection].distinct("_id"))
    if not product_ids:
        raise SystemExit(f"{args.db_name}.{args.target_collection} is empty: run a full build first")
    logging.info("Cart check only: %d product ids from %s", len(product_ids), args.target_collection)
    cart, cart_s = run_cart_check(db[args.source_collection], product_ids, output_dir)
    summary_path = write_run_summary(
        {
            "mode": "cart_check_only",
            "db": args.db_name,
            "source_collection": args.source_collection,
            "product_list_collection": args.target_collection,
            "products": len(product_ids),
            "checked_at_utc": utc_now().isoformat(),
            "cart_check_s": round(cart_s, 2),
            "cart_coverage": cart,
            "mongodb_version": client.server_info().get("version"),
            "python_version": platform.python_version(),
            "host": socket.gethostname(),
        },
        output_dir / "product_urls_cartcheck_run.json",
    )
    logging.info("Wrote %s", summary_path.name)
    return 0


def run() -> int:
    args = build_arg_parser().parse_args()
    if args.sample < 0:
        raise SystemExit("--sample must be 0 (all events) or a positive number")
    if args.cart_check_only:
        if args.sample or args.skip_cart_check:
            raise SystemExit("--cart-check-only cannot be combined with --sample or --skip-cart-check")
        return run_cart_check_only(args)

    sample = args.sample or None
    mode = f"sample{args.sample}" if sample else "full"
    target = args.target_collection if not sample or args.target_collection != "product_urls" else "product_urls_sample"
    build = f"{target}_build"
    output_dir = Path(args.output_dir)
    csv_path = output_dir / f"product_urls_{mode}.csv"

    client = get_mongo_client()
    db = client[args.db_name]
    source = db[args.source_collection]
    built_at = utc_now()
    logging.info("Starting product URL list: mode=%s source=%s target=%s", mode, args.source_collection, target)

    start = time.monotonic()
    builder = ProductUrlBuilder()
    groups = 0
    for group in iter_url_groups(source, sample=sample):
        builder.add(group)
        groups += 1
    aggregate_s = time.monotonic() - start
    logging.info("Aggregation: %d groups in %.1f s", groups, aggregate_s)

    docs = builder.documents(built_at)
    db[build].drop()  # leftover of an earlier failed run
    written = write_results(docs, db[build], csv_path, batch_size=args.batch_size)
    publish_collection(db, build, target, expected=len(docs))
    stats = builder.stats()
    logging.info("Published %s.%s: %d products, %d with a store URL, %d without",
                 args.db_name, target, written, stats["products_with_store_url"], stats["products_without_store_url"])
    logging.info("Events by host class: %s", stats["events_by_host_class"])

    cart = None
    cart_s = None
    if sample or args.skip_cart_check:
        logging.info("Cart check skipped (%s)", "sample run" if sample else "--skip-cart-check")
    else:
        cart, cart_s = run_cart_check(source, {d["_id"] for d in docs}, output_dir)

    total_s = time.monotonic() - start
    summary_path = write_run_summary(
        {
            "mode": mode,
            "db": args.db_name,
            "source_collection": args.source_collection,
            "target_collection": target,
            "csv": csv_path.name,
            "built_at_utc": built_at.isoformat(),
            "duration_s": round(total_s, 2),
            "aggregation_s": round(aggregate_s, 2),
            "cart_check_s": round(cart_s, 2) if cart_s is not None else None,
            "url_groups": groups,
            **stats,
            "documents_written": written,
            "cart_coverage": cart,
            "mongodb_version": client.server_info().get("version"),
            "python_version": platform.python_version(),
            "host": socket.gethostname(),
        },
        output_dir / f"product_urls_{mode}_run.json",
    )
    logging.info("Wrote %s and %s in %.1f s", csv_path.name, summary_path.name, total_s)
    return 0


if __name__ == "__main__":
    sys.exit(run())
