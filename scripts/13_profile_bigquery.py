#!/usr/bin/env python3
"""
Profile tables of the BigQuery raw layer and append the result to
<project>.glamira_audit.column_profile (decision log [2.6], step 2.6b;
module gcp_data_collection.bq_profile).

    schemas/bigquery/<table>.json                    -> declared schema (compared with the live table)
    schemas/bigquery/glamira_audit/column_profile.json -> schema of the result table

Every query is dry-run first; the run stops before any real query when the
total would read more than --max-gib. Sensitive columns get counts only.
A profile run that already has rows for a table is refused (no duplicates).
Run summary and the rows written: <output-dir>/<run_id>/.

Runs on the Mac with your ADC (no VM needed):
    poetry run python scripts/13_profile_bigquery.py --tables product_names ip_locations --dry-run-only
    poetry run python scripts/13_profile_bigquery.py --tables product_names ip_locations
    poetry run python scripts/13_profile_bigquery.py --tables summary --dry-run-only
    poetry run python scripts/13_profile_bigquery.py --tables summary
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from config.settings import settings
from gcp_data_collection.bq_profile import (
    CLASSIFICATION,
    DEFAULT_AUDIT_DATASET,
    ProfileError,
    dry_run_plans,
    ensure_audit_table,
    label_value,
    load_profile_schema,
    plan_table,
    profile_tables,
    tables_in_run,
    write_rows,
)
from gcp_data_collection.ip_location import write_run_summary

BASE_DIR = Path(__file__).resolve().parent.parent
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
SCHEMA_DIR = BASE_DIR / "schemas" / "bigquery"
GIB = 1024 ** 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "profile_bigquery.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Profile raw-layer tables into glamira_audit.column_profile.")
    parser.add_argument("--tables", nargs="+", required=True, choices=sorted(CLASSIFICATION))
    parser.add_argument("--dataset", default="glamira_raw", help="Dataset of the tables. Default: glamira_raw")
    parser.add_argument("--audit-dataset", default=DEFAULT_AUDIT_DATASET,
                        help=f"Dataset of the result table. Default: {DEFAULT_AUDIT_DATASET}")
    parser.add_argument("--location", default=settings.gcp_region,
                        help=f"BigQuery location. Default: GCP_REGION ({settings.gcp_region})")
    parser.add_argument("--run-id", default=None,
                        help="Profile run id. Default: start time, e.g. 20261206T221500Z.")
    parser.add_argument("--max-gib", type=float, default=30.0,
                        help="Stop if the queries of this run would read more (GiB). Also the per-query "
                             "maximum_bytes_billed. Default: 30")
    parser.add_argument("--columns-per-query", type=int, default=0,
                        help="Split the top-level columns of a table into queries of this many columns "
                             "(each one reads the group column again). Default: 0 = one query per table.")
    parser.add_argument("--dry-run-only", action="store_true",
                        help="Plan and dry-run the queries; run nothing, write nothing.")
    parser.add_argument("--output-dir", default=str(BASE_DIR / "output" / "2.6b_bigquery_profile"),
                        help="Directory for run summaries and the rows written.")
    return parser


def run() -> int:
    args = build_arg_parser().parse_args()
    from google.cloud import bigquery

    client = bigquery.Client(project=settings.gcp_project_id, location=args.location)
    project = settings.gcp_project_id
    started_at = datetime.now(timezone.utc).replace(microsecond=0)
    run_id = args.run_id or started_at.strftime("%Y%m%dT%H%M%SZ")
    max_bytes = int(args.max_gib * GIB)
    start = time.monotonic()
    out_dir = Path(args.output_dir) / run_id
    profile_schema = load_profile_schema(SCHEMA_DIR / args.audit_dataset / "column_profile.json")
    audit_ref = f"{project}.{args.audit_dataset}.column_profile"
    logging.info("Starting profile run %s: tables=%s dataset=%s max=%.1f GiB dry_run_only=%s",
                 run_id, args.tables, args.dataset, args.max_gib, args.dry_run_only)

    summary = {"profile_run_id": run_id, "started_at_utc": started_at.isoformat(), "dataset": args.dataset,
               "audit_table": audit_ref, "max_bytes": max_bytes, "dry_run_only": args.dry_run_only}
    try:
        if not args.dry_run_only:
            done = set(tables_in_run(client, audit_ref, run_id))
            again = [t for t in args.tables if f"{args.dataset}.{t}" in done]
            if again:
                raise ProfileError(f"profile run {run_id} already has rows for {again}; use another --run-id")

        plans = []
        for table in args.tables:
            declared_path = SCHEMA_DIR / f"{table}.json"
            declared = json.loads(declared_path.read_text(encoding="utf-8")) if declared_path.exists() else None
            plan = plan_table(client, project, args.dataset, table, declared, args.columns_per_query or None)
            if plan.schema_differences:
                logging.warning("%s: live schema differs from %s: %s", table, declared_path.name,
                                plan.schema_differences)
            if plan.unclassified:
                logging.warning("%s: unclassified columns treated as sensitive: %s", table, plan.unclassified)
            plans.append(plan)

        total = dry_run_plans(client, plans, max_bytes)
        summary["tables"] = [{
            "table": p.table,
            "source_export_run": p.source_export_run,
            "table_rows": p.table_rows,
            "columns": len(p.columns),
            "schema_differences": p.schema_differences,
            "unclassified_columns": p.unclassified,
            "queries": [{"kind": q.kind, "measures": len(q.plan), "dry_run_bytes": b}
                        for q, b in zip(p.queries, p.dry_run_bytes)],
        } for p in plans]
        summary["dry_run_bytes"] = total
        logging.info("Dry run: %d queries would read %d bytes (%.2f GiB)",
                     sum(len(p.queries) for p in plans), total, total / GIB)

        if args.dry_run_only:
            summary["status"] = "dry_run"
        else:
            ensure_audit_table(client, project, args.audit_dataset, args.location, profile_schema)
            rows, details = profile_tables(client, plans, run_id, started_at.isoformat(), project,
                                           args.dataset, max_bytes)
            job = write_rows(client, audit_ref, rows, profile_schema,
                             {"step": "2-6b", "profile_run": label_value(run_id)})
            out_dir.mkdir(parents=True, exist_ok=True)
            with open(out_dir / "column_profile.jsonl", "w", encoding="utf-8") as fh:
                for r in rows:
                    fh.write(json.dumps(r, ensure_ascii=False) + "\n")
            summary.update({
                "status": "ok",
                "queries": details,
                "bytes_billed": sum(d["bytes_billed"] or 0 for d in details),
                "rows_written": len(rows),
                "load_job_id": job.job_id,
            })
    except ProfileError as exc:
        logging.error("Stopped: %s", exc)
        summary.update({"status": "stopped", "error": str(exc)})
        write_run_summary(summary, out_dir / "profile_summary.json")
        return 1

    summary["duration_s"] = round(time.monotonic() - start, 2)
    path = write_run_summary(summary, out_dir / "profile_summary.json")
    logging.info("Done: status=%s rows_written=%s bytes_billed=%s in %.1f s; wrote %s",
                 summary["status"], summary.get("rows_written"), summary.get("bytes_billed"),
                 summary["duration_s"], path)
    return 0


if __name__ == "__main__":
    sys.exit(run())
