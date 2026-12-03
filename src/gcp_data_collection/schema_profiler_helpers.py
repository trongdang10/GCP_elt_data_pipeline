"""
Helper utilities for MongoDB schema profiling (decision log [1.7d]).

Key capabilities:
- Discover nested field paths (dot-notation) in one pass over the documents.
- Group statistics by the event type stored in the `collection` field, plus an
  `__all__` group for the whole collection.
- Count per field: documents that have the field, documents where it is not
  null, value occurrences (several per document inside arrays), and the type
  distribution, and flag fields with more than one non-null type.
- Keep up to 3 example values, but only for fields on an allow-list
  (default deny): personal data never reaches the output files.
- Persist results as CSV, a field list and a JSON run summary.

The profiling logic works on any iterable of documents, so it can be tested
with plain dicts on a machine without MongoDB.
"""

from __future__ import annotations

import csv
import json
import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Mapping, Optional, Tuple
from urllib.parse import urlsplit, urlunsplit

from bson import ObjectId
from pymongo.collection import Collection

logger = logging.getLogger(__name__)

ALL_GROUP = "__all__"
MISSING_GROUP = "__missing__"
GROUP_FIELD = "collection"

MAX_EXAMPLES = 3
MAX_EXAMPLE_LEN = 100
# Stop looking for new examples of a field (per group) after this many
# non-null values: examples are illustrative, and fields with fewer than
# 3 distinct values would otherwise be checked on every document.
MAX_EXAMPLE_ATTEMPTS = 1000

# =========================
# Example-value policy (data minimization, decision log [1.7d])
# =========================

# Never write values of these fields; the reason goes into the output instead.
SENSITIVE_FIELDS: Dict[str, str] = {
    "email_address": "personal data",
    "ip": "personal data (GDPR)",
    "device_id": "device identifier",
    "user_id_db": "user identifier",
    "key_search": "free text typed by users",
}

# Write these as scheme://host/path only: no query string, no fragment.
URL_FIELDS = frozenset({"current_url", "referrer_url"})

# Reviewed as safe to show (product, event and campaign attributes).
# Any field not listed here gets no examples ("not_reviewed").
EXAMPLE_ALLOWLIST = frozenset(
    {
        "_id",
        "api_version",
        "cart_products.amount",
        "cart_products.currency",
        "cart_products.option.option_id",
        "cart_products.option.option_label",
        "cart_products.option.value_id",
        "cart_products.option.value_label",
        "cart_products.price",
        "cart_products.product_id",
        "cat_id",
        "collect_id",
        "collection",
        "currency",
        "is_paypal",
        "local_time",
        "option.Kollektion",
        "option.alloy",
        "option.category id",
        "option.diamond",
        "option.finish",
        "option.kollektion_id",
        "option.option_id",
        "option.option_label",
        "option.pearlcolor",
        "option.price",
        "option.quality",
        "option.quality_label",
        "option.shapediamond",
        "option.stone",
        "option.value_id",
        "option.value_label",
        "order_id",
        "price",
        "product_id",
        "recommendation",
        "recommendation_clicked_position",
        "recommendation_product_id",
        "recommendation_product_position",
        "resolution",
        "show_recommendation",
        "store_id",
        "time_stamp",
        "user_agent",
        "utm_medium",
        "utm_source",
        "viewing_product_id",
    }
)


def example_policy(field_path: str) -> str:
    """Return how examples of a field are handled, as written to the CSV."""
    if field_path in SENSITIVE_FIELDS:
        return f"sensitive: {SENSITIVE_FIELDS[field_path]}"
    if field_path in URL_FIELDS:
        return "url_without_query"
    if field_path in EXAMPLE_ALLOWLIST:
        return "allowed"
    return "not_reviewed"


def sanitize_example(field_path: str, value: Any) -> Optional[str]:
    """
    Return the text to store as an example, or None if this value must not be
    stored. Only scalar, non-null values of allowed fields are kept.
    """
    if value is None or isinstance(value, (dict, list)):
        return None
    if field_path in URL_FIELDS:
        if not isinstance(value, str):
            return None
        parts = urlsplit(value)
        text = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
    elif field_path in EXAMPLE_ALLOWLIST:
        text = str(value)
    else:
        return None
    return text[:MAX_EXAMPLE_LEN]


# =========================
# Type normalization
# =========================

_EXACT_TYPE_NAMES: Dict[type, str] = {
    type(None): "null",
    bool: "bool",
    int: "int",
    float: "float",
    str: "string",
    ObjectId: "ObjectId",
    dict: "object",
    list: "array",
}


def get_type_name(value: Any) -> str:
    """
    Map a decoded MongoDB value to a stable type name:
    null, bool, int, float, string, ObjectId, object, array, or the Python
    type name for anything else (datetime, Decimal128, Binary, ...).
    PyMongo decodes both BSON int32 and int64 to Python int.
    """
    name = _EXACT_TYPE_NAMES.get(type(value))  # fast path for exact types
    if name is not None:
        return name
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "string"
    if isinstance(value, ObjectId):
        return "ObjectId"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    return type(value).__name__


# =========================
# Field path discovery (dot-notation)
# =========================

def iter_field_paths(obj: Any, prefix: Optional[str] = None) -> Iterator[Tuple[str, Any]]:
    """
    Recursively yield (field_path, value) pairs from a document.

    - Objects:  {"option": {"alloy": "x"}}
                -> ("option", {...}), ("option.alloy", "x")
    - Arrays of objects keep the prefix:
                {"option": [{"alloy": "x"}, {"alloy": "y"}]}
                -> ("option", [...]), ("option.alloy", "x"), ("option.alloy", "y")
    - Scalar array items are reported under "<path>[]":
                {"tags": ["a", "b"]}
                -> ("tags", [...]), ("tags[]", "a"), ("tags[]", "b")
    """
    if isinstance(obj, dict):
        for key, value in obj.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            yield path, value
            if isinstance(value, (dict, list)):
                yield from iter_field_paths(value, path)
    elif isinstance(obj, list):
        for item in obj:
            if isinstance(item, (dict, list)):
                yield from iter_field_paths(item, prefix)
            else:
                yield (f"{prefix}[]" if prefix else "[]"), item


def group_of(doc: Mapping[str, Any]) -> str:
    """Return the event type of a document (value of `collection`)."""
    value = doc.get(GROUP_FIELD)
    if value is None:
        return MISSING_GROUP
    return value if isinstance(value, str) else f"__{get_type_name(value)}__"


# =========================
# Statistics
# =========================

@dataclass(slots=True)
class FieldStats:
    """Running counters for one field in one group."""
    collect_examples: bool = False
    example_attempts: int = 0
    docs_with_field: int = 0
    docs_non_null: int = 0
    occurrences: int = 0
    type_counts: Counter = field(default_factory=Counter)
    examples: List[str] = field(default_factory=list)

    def add_example(self, text: str) -> None:
        if len(self.examples) < MAX_EXAMPLES and text not in self.examples:
            self.examples.append(text)

    def merge(self, other: "FieldStats") -> None:
        self.docs_with_field += other.docs_with_field
        self.docs_non_null += other.docs_non_null
        self.occurrences += other.occurrences
        self.type_counts.update(other.type_counts)
        for text in other.examples:
            self.add_example(text)


@dataclass
class FieldProfile:
    """Final metrics for one (group, field) pair, as written to the CSV."""
    collection: str
    field: str
    docs_in_group: int
    docs_with_field: int
    docs_non_null: int
    occurrences: int
    type_counts: Dict[str, int]
    examples: List[str]

    @property
    def present_pct(self) -> float:
        """Share of documents in the group that have the field at all."""
        if self.docs_in_group == 0:
            return 0.0
        return self.docs_with_field * 100.0 / self.docs_in_group

    @property
    def non_null_pct(self) -> float:
        """Share of documents in the group with at least one non-null value."""
        if self.docs_in_group == 0:
            return 0.0
        return self.docs_non_null * 100.0 / self.docs_in_group

    @property
    def mixed_type(self) -> bool:
        """True if the field has more than one non-null type."""
        return len([t for t in self.type_counts if t != "null"]) > 1

    @property
    def types_summary(self) -> str:
        """For example "int=1200; null=5; string=34" (counted per occurrence)."""
        return "; ".join(f"{t}={c}" for t, c in sorted(self.type_counts.items()))

    @property
    def example_policy(self) -> str:
        return example_policy(self.field)


class SchemaProfiler:
    """Accumulates field statistics per event type, one document at a time."""

    def __init__(self) -> None:
        self.group_docs: Counter = Counter()
        self.stats: Dict[str, Dict[str, FieldStats]] = {}

    @property
    def total_docs(self) -> int:
        return sum(self.group_docs.values())

    def add(self, doc: Mapping[str, Any]) -> None:
        group = group_of(doc)
        self.group_docs[group] += 1
        group_stats = self.stats.setdefault(group, {})

        seen: set = set()
        non_null: set = set()
        for path, value in iter_field_paths(doc):
            stats = group_stats.get(path)
            if stats is None:
                # The example policy is decided once per field, not per value
                stats = group_stats[path] = FieldStats(
                    collect_examples=example_policy(path) in ("allowed", "url_without_query")
                )
            stats.occurrences += 1
            stats.type_counts[get_type_name(value)] += 1
            seen.add(path)
            if value is not None:
                non_null.add(path)
                if (
                    stats.collect_examples
                    and len(stats.examples) < MAX_EXAMPLES
                    and stats.example_attempts < MAX_EXAMPLE_ATTEMPTS
                ):
                    stats.example_attempts += 1
                    text = sanitize_example(path, value)
                    if text is not None:
                        stats.add_example(text)

        # Document-level counts: once per document, however many occurrences
        for path in seen:
            group_stats[path].docs_with_field += 1
        for path in non_null:
            group_stats[path].docs_non_null += 1

    def profiles(self) -> List[FieldProfile]:
        """
        Return one profile per (group, field), plus `__all__` rows built by
        summing the groups (groups never share a document).
        Sorted by group (`__all__` first) and field.
        """
        merged: Dict[str, FieldStats] = {}
        for group in sorted(self.stats):
            for path, stats in self.stats[group].items():
                merged.setdefault(path, FieldStats()).merge(stats)

        result: List[FieldProfile] = []

        def emit(group: str, docs: int, items: Mapping[str, FieldStats]) -> None:
            for path in sorted(items):
                s = items[path]
                result.append(
                    FieldProfile(
                        collection=group,
                        field=path,
                        docs_in_group=docs,
                        docs_with_field=s.docs_with_field,
                        docs_non_null=s.docs_non_null,
                        occurrences=s.occurrences,
                        type_counts=dict(s.type_counts),
                        examples=list(s.examples),
                    )
                )

        emit(ALL_GROUP, self.total_docs, merged)
        for group in sorted(self.stats):
            emit(group, self.group_docs[group], self.stats[group])
        return result


def profile_documents(
    docs: Iterable[Mapping[str, Any]],
    progress_every: Optional[int] = None,
) -> SchemaProfiler:
    """Profile every document of the iterable; log progress if requested."""
    profiler = SchemaProfiler()
    start = time.monotonic()
    n = 0
    for doc in docs:
        profiler.add(doc)
        n += 1
        if progress_every and n % progress_every == 0:
            elapsed = time.monotonic() - start
            logger.info(
                "Progress: %d documents in %.1f s (%.0f docs/s)",
                n, elapsed, n / elapsed if elapsed else 0.0,
            )
    return profiler


def iter_collection(coll: Collection, sample: Optional[int] = None) -> Iterator[Mapping[str, Any]]:
    """
    Read the documents to profile:
    - sample=None: every document, in natural order (full scan).
    - sample=N: N random documents via $sample (may repeat a document).
    """
    if sample:
        cursor = coll.aggregate(
            [{"$sample": {"size": sample}}], allowDiskUse=True, batchSize=1000
        )
    else:
        cursor = coll.find({}, batch_size=1000)
    try:
        yield from cursor
    finally:
        cursor.close()


# =========================
# Persistence
# =========================

CSV_COLUMNS = [
    "collection",
    "field",
    "docs_in_group",
    "docs_with_field",
    "present_pct",
    "docs_non_null",
    "non_null_pct",
    "occurrences",
    "types",
    "mixed_type",
    "example_policy",
    "examples",
]


def write_schema_profile_csv(profiles: Iterable[FieldProfile], path: Path) -> Path:
    """Write one row per (collection, field) with the columns in CSV_COLUMNS."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(CSV_COLUMNS)
        for p in profiles:
            writer.writerow(
                [
                    p.collection,
                    p.field,
                    p.docs_in_group,
                    p.docs_with_field,
                    round(p.present_pct, 2),
                    p.docs_non_null,
                    round(p.non_null_pct, 2),
                    p.occurrences,
                    p.types_summary,
                    p.mixed_type,
                    p.example_policy,
                    " | ".join(p.examples),
                ]
            )
    return path


def write_schema_fields(profiles: Iterable[FieldProfile], path: Path) -> Path:
    """Write the field paths of the whole collection, one per line."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({p.field for p in profiles if p.collection == ALL_GROUP})
    path.write_text("\n".join(fields) + "\n", encoding="utf-8")
    return path


def write_run_summary(summary: Mapping[str, Any], path: Path) -> Path:
    """Write metadata about the run (mode, counts, timing) as JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return path
