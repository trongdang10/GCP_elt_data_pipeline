#!/usr/bin/env python3
"""
Product name crawler (decision log [1.10]), Phase 1 step 6. Runs on the Mac:
it needs no MongoDB and no GCP credentials, only the CSVs of step 1.9.

- Input: output/1.9b_product_urls/product_urls_full.csv (product id + store hosts) and,
  optionally, cart_missing_product_ids.csv (--extra-ids, step 1.10b).
- Asks the reactdata endpoint of www.glamira.co.uk, then www.glamira.ie, then
  the product's own stores; only "404 Product not found" moves to the next.
- One shared rate limit (--rate, default 2 requests/s), --concurrency
  requests at a time, robots.txt checked per host, 429 -> Retry-After, stops
  when blocks / 429s pass the threshold (exit code 2).
- Resumable: finished products go to a JSONL checkpoint at once; a rerun
  skips products that ended ok / not_found / no_store_url and asks the rest
  again. The CSV is rebuilt from the checkpoint at the end of every run.

Outputs (mode = full or sample<N>):
    output/1.10_product_names/product_names_<mode>.csv
    output/1.10_product_names/product_names_<mode>_checkpoint.jsonl
    output/1.10_product_names/product_names_<mode>_run.json
    logs/crawl_product_names.log

Examples:
    poetry run python scripts/10_crawl_product_names.py --sample 200 --extra-ids output/1.10b_cart_product_check/cart_missing_product_ids.csv
    caffeinate -i poetry run python scripts/10_crawl_product_names.py --extra-ids output/1.10b_cart_product_check/cart_missing_product_ids.csv
"""

import argparse
import asyncio
import logging
import platform
import sys
import time
from collections import Counter
from pathlib import Path

import aiohttp

from gcp_data_collection.ip_location import utc_now, write_run_summary
from gcp_data_collection.product_names import (
    DONE_STATUSES,
    OK,
    USER_AGENT,
    CheckpointWriter,
    CircuitBreaker,
    CrawlAborted,
    Crawler,
    RateLimiter,
    build_plan,
    load_checkpoint,
    new_session,
    read_extra_ids,
    read_product_urls,
    run_crawl,
    sample_group,
    select_sample,
    write_csv,
)

BASE_DIR = Path(__file__).resolve().parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "crawl_product_names.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Crawl one product name per product id (reactdata endpoint).")
    parser.add_argument("--input", default=str(BASE_DIR / "output" / "1.9b_product_urls" / "product_urls_full.csv"),
                        help="product_urls CSV of step 1.9. Default: output/1.9b_product_urls/product_urls_full.csv")
    parser.add_argument("--extra-ids", default=None,
                        help="CSV with a product_id column (cart ids missing from the list, step 1.10b).")
    parser.add_argument("--sample", type=int, default=0,
                        help="Crawl N products spread over 4 groups (english store / other store / cart / no URL). "
                             "0 (default) = all.")
    parser.add_argument("--seed", type=int, default=20261205, help="Seed of --sample. Default: 20261205")
    parser.add_argument("--rate", type=float, default=2.0, help="Requests per second, all hosts together. Default: 2")
    parser.add_argument("--concurrency", type=int, default=4, help="Requests at a time. Default: 4")
    parser.add_argument("--currency", default=None, help="Add ?currency=<X> to every request. Default: none")
    parser.add_argument("--max-bad", type=int, default=10,
                        help="Stop when more than this many of the last 100 answers are blocks or 429s. Default: 10")
    parser.add_argument("--output-dir", default=str(BASE_DIR / "output" / "1.10_product_names"),
                        help="Directory for the CSV, checkpoint and run summary. Default: output/1.10_product_names")
    return parser


async def crawl(args, targets, todo, checkpoint_path):
    limiter = RateLimiter(args.rate)
    breaker = CircuitBreaker(window=100, max_bad=args.max_bad)
    async with new_session(args.concurrency) as session:
        crawler = Crawler(session, limiter, breaker, currency=args.currency)
        writer = CheckpointWriter(checkpoint_path)
        try:
            try:
                await crawler.load_robots(h for t in todo for h in t.hosts)
            except CrawlAborted:
                return crawler, {"products_done": {}, "aborted": True, "crawl_s": 0.0}
            for host, state in sorted(crawler.stats.robots.items()):
                if state != "allowed":
                    logging.warning("robots.txt of %s: %s (host skipped)", host, state)
            result = await run_crawl(todo, crawler, writer, concurrency=args.concurrency)
        finally:
            writer.close()
    return crawler, result


def run() -> int:
    args = build_arg_parser().parse_args()
    if args.sample < 0 or args.rate <= 0 or args.concurrency < 1:
        raise SystemExit("--sample must be >= 0, --rate > 0, --concurrency >= 1")
    if args.currency is not None and not (len(args.currency) == 3 and args.currency.isalpha() and args.currency.isupper()):
        raise SystemExit("--currency must be a 3-letter code such as GBP")

    mode = f"sample{args.sample}" if args.sample else "full"
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_path = output_dir / f"product_names_{mode}_checkpoint.jsonl"
    csv_path = output_dir / f"product_names_{mode}.csv"

    products = read_product_urls(Path(args.input))
    extra = read_extra_ids(Path(args.extra_ids)) if args.extra_ids else []
    targets = build_plan(products, extra)
    if args.sample:
        targets = select_sample(targets, args.sample, seed=args.seed)
    previous = load_checkpoint(checkpoint_path)
    todo = [t for t in targets if previous.get(t.product_id, {}).get("crawl_status") not in DONE_STATUSES]
    logging.info("Plan: %d products (%d from events, %d extra ids), %d already done, %d to crawl; "
                 "rate %.2f/s, concurrency %d, user agent %s",
                 len(targets), sum(t.source == "events" for t in targets), sum(t.source == "cart" for t in targets),
                 len(targets) - len(todo), len(todo), args.rate, args.concurrency, USER_AGENT)

    started_at = utc_now()
    t0 = time.monotonic()
    crawler, result = asyncio.run(crawl(args, targets, todo, checkpoint_path))
    total_s = time.monotonic() - t0

    records = load_checkpoint(checkpoint_path)
    final = [records[t.product_id] for t in targets if t.product_id in records]
    written = write_csv(final, csv_path)
    by_status = Counter(r["crawl_status"] for r in final)
    ok_by_store = Counter(r["store_host"] for r in final if r["crawl_status"] == OK)
    by_source_status = Counter(f'{r["source"]}:{r["crawl_status"]}' for r in final)
    groups = Counter(sample_group(t) for t in targets)
    requests = sum(v for k, v in crawler.stats.requests.items() if k != "robots")

    summary_path = write_run_summary(
        {
            "mode": mode,
            "input": Path(args.input).name,
            "extra_ids": Path(args.extra_ids).name if args.extra_ids else None,
            "started_at_utc": started_at.isoformat(),
            "duration_s": round(total_s, 2),
            "crawl_s": result["crawl_s"],
            "aborted": result["aborted"],
            "settings": {"rate_per_s": args.rate, "concurrency": args.concurrency, "currency": args.currency,
                         "max_bad_per_100": args.max_bad, "user_agent": USER_AGENT, "seed": args.seed},
            "products_planned": len(targets),
            "products_by_group": dict(groups),
            "products_skipped_done_before": len(targets) - len(todo),
            "products_in_csv": written,
            "products_not_crawled_yet": len(targets) - written,
            "products_to_retry": sum(1 for r in final if r["crawl_status"] not in DONE_STATUSES),
            "products_by_status": dict(by_status),
            "products_by_source_status": dict(by_source_status),
            "ok_by_store_host": dict(ok_by_store.most_common()),
            "requests_this_run": requests,
            "robots_requests_this_run": crawler.stats.requests.get("robots", 0),
            "requests_by_kind": dict(crawler.stats.requests),
            "http_status": {str(k): v for k, v in sorted(crawler.stats.http_status.items())},
            "bytes_downloaded": crawler.stats.bytes,
            "requests_per_s": round(requests / result["crawl_s"], 3) if result["crawl_s"] else None,
            "robots": crawler.stats.robots,
            "hosts_skipped_by_robots": dict(crawler.stats.hosts_skipped_by_robots),
            "python_version": platform.python_version(),
            "aiohttp_version": aiohttp.__version__,
        },
        output_dir / f"product_names_{mode}_run.json",
    )
    logging.info("Wrote %s (%d products: %s) and %s in %.1f s",
                 csv_path.name, written, dict(by_status), summary_path.name, total_s)
    return 2 if result["aborted"] else 0


if __name__ == "__main__":
    sys.exit(run())
