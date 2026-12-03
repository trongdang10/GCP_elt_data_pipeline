"""
Server-side aggregation queries for data profiling (decision log [1.7d], 1.7d-2).

The schema profiler (schema_profiler_helpers.py) reads documents in Python and
cannot count distinct values without keeping millions of them in memory. These
queries let MongoDB compute that on the server (allowDiskUse=True lets large
$group stages spill to disk instead of failing at the 100 MB memory limit).

Data minimization: every query returns only counts, type names, event type
names and time_stamp bounds. Values of ip, device_id, user_id_db or product
ids never leave MongoDB.

Each query is one full scan of the collection, so related numbers are computed
in the same query where possible (event counts + time_stamp range; all
top-level field types in one pass).
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence

from pymongo.errors import PyMongoError

logger = logging.getLogger(__name__)

GROUP_FIELD = "collection"
MISSING_GROUP = "__missing__"

# project_task.md, Phase 1 step 6: events that carry product_id
# (or viewing_product_id when product_id is missing) and current_url.
PRODUCT_EVENTS = (
    "view_product_detail",
    "select_product_option",
    "select_product_option_quality",
    "add_to_cart_action",
    "product_detail_recommendation_visible",
    "product_detail_recommendation_noticed",
)
# ... and the event that carries viewing_product_id and referrer_url.
RECOMMEND_CLICKED_EVENT = "product_view_all_recommend_clicked"

# Fields with more than one non-null type in profiling run 1 (decision log [1.7d]).
# The full profiling run can add more with --type-fields-from.
DEFAULT_TYPE_FIELDS = (
    "cart_products.option",
    "option",
    "order_id",
    "recommendation_product_position",
    "utm_medium",
    "utm_source",
)


@dataclass(frozen=True)
class Query:
    name: str
    description: str
    pipeline: List[Dict[str, Any]]
    summarize: Callable[[List[Mapping[str, Any]]], Any]


# =========================
# Helpers for results
# =========================

def group_label(value: Any) -> str:
    """Name of an event type as written to the report (same rule as the profiler)."""
    if value is None:
        return MISSING_GROUP
    return value if isinstance(value, str) else f"__{type(value).__name__}__"


def epoch_readings(value: Any) -> Dict[str, Optional[str]]:
    """
    Read a number as a Unix time in seconds and in milliseconds, so the report
    shows which unit gives plausible dates.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return {}
    readings: Dict[str, Optional[str]] = {}
    for unit, divisor in (("seconds", 1), ("milliseconds", 1000)):
        try:
            moment = datetime.fromtimestamp(value / divisor, tz=timezone.utc)
            readings[f"as_utc_if_{unit}"] = moment.isoformat(timespec="seconds")
        except (OverflowError, OSError, ValueError):
            readings[f"as_utc_if_{unit}"] = None
    return readings


# =========================
# 1. Documents and time_stamp range per event type
# =========================

def events_by_collection_pipeline() -> List[Dict[str, Any]]:
    return [
        {
            "$group": {
                "_id": f"${GROUP_FIELD}",
                "docs": {"$sum": 1},
                "time_stamp_min": {"$min": "$time_stamp"},
                "time_stamp_max": {"$max": "$time_stamp"},
                "time_stamp_not_number": {
                    "$sum": {"$cond": [{"$isNumber": "$time_stamp"}, 0, 1]}
                },
            }
        },
        {"$sort": {"_id": 1}},
    ]


def summarize_events(rows: List[Mapping[str, Any]]) -> Dict[str, Any]:
    by_collection = [
        {
            "collection": group_label(row["_id"]),
            "docs": row["docs"],
            "time_stamp_min": row.get("time_stamp_min"),
            "time_stamp_max": row.get("time_stamp_max"),
            "time_stamp_not_number": row.get("time_stamp_not_number", 0),
        }
        for row in rows
    ]
    numbers_min = [r["time_stamp_min"] for r in by_collection if _is_number(r["time_stamp_min"])]
    numbers_max = [r["time_stamp_max"] for r in by_collection if _is_number(r["time_stamp_max"])]
    ts_min = min(numbers_min) if numbers_min else None
    ts_max = max(numbers_max) if numbers_max else None
    return {
        "total_docs": sum(r["docs"] for r in by_collection),
        "event_types": len(by_collection),
        "time_stamp_min": ts_min,
        "time_stamp_min_readings": epoch_readings(ts_min),
        "time_stamp_max": ts_max,
        "time_stamp_max_readings": epoch_readings(ts_max),
        "time_stamp_not_number": sum(r["time_stamp_not_number"] for r in by_collection),
        "by_collection": by_collection,
    }


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


# =========================
# 2. Distinct counts
# =========================

def distinct_count_pipeline(
    value_expr: Any, match: Optional[Dict[str, Any]] = None
) -> List[Dict[str, Any]]:
    """
    Count distinct values of an expression without returning any value.

    The first $group makes one row per value; the second folds those rows into
    numbers. null and missing fall into one bucket that is not counted as a
    value. Values of different types are different values ("1" vs 1).
    """
    is_null = {"$eq": ["$_id", None]}
    pipeline: List[Dict[str, Any]] = [{"$match": match}] if match else []
    pipeline += [
        {"$group": {"_id": value_expr, "docs": {"$sum": 1}}},
        {
            "$group": {
                "_id": None,
                "distinct_values": {"$sum": {"$cond": [is_null, 0, 1]}},
                "docs_with_value": {"$sum": {"$cond": [is_null, 0, "$docs"]}},
                "docs_null_or_missing": {"$sum": {"$cond": [is_null, "$docs", 0]}},
                "docs_empty_string": {"$sum": {"$cond": [{"$eq": ["$_id", ""]}, "$docs", 0]}},
                "max_docs_per_value": {"$max": {"$cond": [is_null, None, "$docs"]}},
            }
        },
        {"$project": {"_id": 0}},
    ]
    return pipeline


DISTINCT_KEYS = (
    "distinct_values",
    "docs_with_value",
    "docs_null_or_missing",
    "docs_empty_string",
    "max_docs_per_value",
)


def summarize_distinct(rows: List[Mapping[str, Any]]) -> Dict[str, Any]:
    """Keep only the known numeric keys (zeros when nothing matched)."""
    row = rows[0] if rows else {}
    return {key: row.get(key, 0 if key != "max_docs_per_value" else None) for key in DISTINCT_KEYS}


def product_key_expr() -> Dict[str, Any]:
    """
    Product id used for crawling (project_task.md, Phase 1 step 6):
    viewing_product_id for product_view_all_recommend_clicked,
    otherwise product_id, or viewing_product_id when product_id is missing.
    """
    return {
        "$cond": [
            {"$eq": [f"${GROUP_FIELD}", RECOMMEND_CLICKED_EVENT]},
            "$viewing_product_id",
            {"$ifNull": ["$product_id", "$viewing_product_id"]},
        ]
    }


# =========================
# 3. BSON types of mixed fields
# =========================

def is_top_level(field_path: str) -> bool:
    return "." not in field_path and not field_path.endswith("[]")


def top_level_types_pipeline(fields: Sequence[str]) -> List[Dict[str, Any]]:
    """BSON type of several top-level fields per event type, in one scan."""
    pairs = [{"f": {"$literal": f}, "t": {"$type": f"${f}"}} for f in fields]
    return [
        {"$project": {"_id": 0, "c": f"${GROUP_FIELD}", "pairs": pairs}},
        {"$unwind": "$pairs"},
        {
            "$group": {
                "_id": {"collection": "$c", "field": "$pairs.f", "type": "$pairs.t"},
                "count": {"$sum": 1},
            }
        },
        {"$sort": {"_id.field": 1, "_id.collection": 1, "_id.type": 1}},
    ]


def nested_types_pipeline(field_path: str) -> List[Dict[str, Any]]:
    """
    BSON type of a nested field, counted per value (not per document).

    Every parent on the path is unwound: arrays give one row per element, an
    object counts as one element, and documents without the parent are
    dropped. "a.b[]" (scalar items of array a.b, as the profiler names them)
    also unwinds a.b itself.
    """
    items = field_path.endswith("[]")
    base = field_path[:-2] if items else field_path
    parts = base.split(".")
    prefixes = [".".join(parts[:i]) for i in range(1, len(parts))]
    if items:
        prefixes.append(base)
    pipeline: List[Dict[str, Any]] = [{"$match": {parts[0]: {"$exists": True}}}]
    pipeline += [{"$unwind": f"${prefix}"} for prefix in prefixes]
    pipeline += [
        {
            "$group": {
                "_id": {"collection": f"${GROUP_FIELD}", "type": {"$type": f"${base}"}},
                "count": {"$sum": 1},
            }
        },
        {"$sort": {"_id.collection": 1, "_id.type": 1}},
    ]
    return pipeline


def summarize_types(rows: List[Mapping[str, Any]], field_path: Optional[str] = None) -> Dict[str, Any]:
    """
    Rows of (collection, field, type, count) plus, per field, the type counts
    over all event types. "missing" means the document (or array element) has
    no such field.
    """
    out = []
    overall: Dict[str, Dict[str, int]] = {}
    for row in rows:
        key = row["_id"]
        field = field_path or key.get("field")
        type_name = key.get("type")
        out.append(
            {
                "collection": group_label(key.get("collection")),
                "field": field,
                "type": type_name,
                "count": row["count"],
            }
        )
        per_field = overall.setdefault(field, {})
        per_field[type_name] = per_field.get(type_name, 0) + row["count"]
    mixed = sorted(
        f for f, types in overall.items()
        if len([t for t in types if t not in ("null", "missing")]) > 1
    )
    return {"overall": overall, "mixed_fields": mixed, "rows": out}


# =========================
# Query list
# =========================

def build_queries(type_fields: Sequence[str] = DEFAULT_TYPE_FIELDS) -> List[Query]:
    product_events = {GROUP_FIELD: {"$in": list(PRODUCT_EVENTS)}}
    crawl_events = {GROUP_FIELD: {"$in": [*PRODUCT_EVENTS, RECOMMEND_CLICKED_EVENT]}}

    queries = [
        Query(
            "events_by_collection",
            "Documents and time_stamp min/max per event type (cross-check of the profiler's counts).",
            events_by_collection_pipeline(),
            summarize_events,
        ),
        Query(
            "distinct_ip",
            "Distinct ip values: how many IPs step 1.8 has to look up.",
            distinct_count_pipeline("$ip"),
            summarize_distinct,
        ),
        Query(
            "distinct_device_id",
            "Distinct device_id values (rough number of devices).",
            distinct_count_pipeline("$device_id"),
            summarize_distinct,
        ),
        Query(
            "distinct_user_id_db",
            "Distinct user_id_db values (logged-in customers; empty string = not logged in?).",
            distinct_count_pipeline("$user_id_db"),
            summarize_distinct,
        ),
        Query(
            "distinct_product_id_6_events",
            "Distinct product_id in the 6 product events of Phase 1 step 6.",
            distinct_count_pipeline("$product_id", product_events),
            summarize_distinct,
        ),
        Query(
            "distinct_product_key_6_events",
            "Distinct product_id, or viewing_product_id when product_id is missing, in the 6 product events.",
            distinct_count_pipeline({"$ifNull": ["$product_id", "$viewing_product_id"]}, product_events),
            summarize_distinct,
        ),
        Query(
            "distinct_viewing_product_id_recommend_clicked",
            f"Distinct viewing_product_id in {RECOMMEND_CLICKED_EVENT}.",
            distinct_count_pipeline("$viewing_product_id", {GROUP_FIELD: RECOMMEND_CLICKED_EVENT}),
            summarize_distinct,
        ),
        Query(
            "distinct_product_key_7_events",
            "Distinct product ids to crawl in steps 1.9-1.10 (6 product events + recommend clicked).",
            distinct_count_pipeline(product_key_expr(), crawl_events),
            summarize_distinct,
        ),
    ]

    fields = sorted(set(type_fields))
    top = [f for f in fields if is_top_level(f)]
    if top:
        queries.append(
            Query(
                "types_top_level",
                "BSON types per event type, counted per document: " + ", ".join(top) + ".",
                top_level_types_pipeline(top),
                summarize_types,
            )
        )
    for f in fields:
        if not is_top_level(f):
            queries.append(
                Query(
                    f"types_{f}",
                    f"BSON types of {f} per event type, counted per value (parents unwound).",
                    nested_types_pipeline(f),
                    lambda rows, f=f: summarize_types(rows, f),
                )
            )
    return queries


def type_fields_from_run_summary(path: Path) -> List[str]:
    """mixed_type_fields of a schema profiler run (schema_profile_<mode>_run.json)."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return list(data.get("mixed_type_fields", []))


def select_queries(queries: List[Query], names: Optional[Sequence[str]]) -> List[Query]:
    if not names:
        return queries
    known = {q.name for q in queries}
    unknown = [n for n in names if n not in known]
    if unknown:
        raise ValueError(f"Unknown query names: {unknown}. Known: {sorted(known)}")
    return [q for q in queries if q.name in set(names)]


# =========================
# Running and writing
# =========================

def run_query(coll: Any, query: Query, sample: Optional[int] = None) -> Dict[str, Any]:
    """
    Run one query and return its report entry. A failed query is recorded
    with its error class and message (no document values), so the other
    queries still run.
    """
    pipeline = ([{"$sample": {"size": sample}}] if sample else []) + query.pipeline
    entry: Dict[str, Any] = {"name": query.name, "description": query.description}
    start = time.monotonic()
    try:
        rows = list(coll.aggregate(pipeline, allowDiskUse=True))
        entry["result"] = query.summarize(rows)
        entry["status"] = "ok"
    except PyMongoError as exc:
        entry["status"] = "error"
        entry["error"] = f"{type(exc).__name__}: {str(exc)[:300]}"
        logger.error("Query %s failed: %s", query.name, entry["error"])
    entry["duration_s"] = round(time.monotonic() - start, 2)
    entry["pipeline"] = pipeline
    logger.info("Query %s: %s in %.1f s", query.name, entry["status"], entry["duration_s"])
    return entry


def collection_stats(coll: Any) -> Dict[str, Any]:
    """Size and index facts for the report and metrics.md (no document values)."""
    try:
        rows = list(coll.aggregate([{"$collStats": {"storageStats": {}}}]))
        storage = rows[0].get("storageStats", {}) if rows else {}
        return {
            "count": storage.get("count"),
            "size_bytes": storage.get("size"),
            "storage_size_bytes": storage.get("storageSize"),
            "avg_obj_size_bytes": storage.get("avgObjSize"),
            "total_index_size_bytes": storage.get("totalIndexSize"),
            "indexes": sorted(coll.index_information().keys()),
        }
    except PyMongoError as exc:
        return {"error": f"{type(exc).__name__}: {str(exc)[:300]}"}


def write_report(report: Mapping[str, Any], path: Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    return path
