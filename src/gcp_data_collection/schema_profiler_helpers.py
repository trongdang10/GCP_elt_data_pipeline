"""
Helper utilities for MongoDB schema discovery and profiling (one-pass version).

Key capabilities:
- Recursively discover nested field paths (dot-notation) in a single collection scan.
- Aggregate per-field statistics: presence counts, non-null counts, type distribution.
- Persist results into:
  - schema_fields.txt
  - schema_profile.csv
"""

from __future__ import annotations

import csv
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Tuple

from bson import ObjectId
from pymongo.collection import Collection


# =========================
# Data model for per-field metrics
# =========================

@dataclass
class FieldProfile:
    """
    Aggregate metrics for a single field path (dot-notation).
    Example: "option", "option.alloy", "option.diamond".
    """
    field: str
    total_docs: int
    present_count: int
    non_null_count: int
    type_counts: Dict[str, int]

    @property
    def missing_count(self) -> int:
        """Number of documents where this field path is not present at all."""
        return self.total_docs - self.present_count

    @property
    def missing_pct(self) -> float:
        """Percentage of documents where this field path is missing."""
        if self.total_docs == 0:
            return 0.0
        return self.missing_count * 100.0 / self.total_docs

    @property
    def types_summary(self) -> str:
        """
        Human-readable summary of type distribution,
        e.g. "string=1200; int=34; NoneType=5".
        """
        if not self.type_counts:
            return ""
        parts = [f"{t}={c}" for t, c in sorted(self.type_counts.items())]
        return "; ".join(parts)


# =========================
# Type normalization utilities
# =========================

def get_type_name(value: Any) -> str:
    """
    Map Python/MongoDB values to a stable, business-readable type name.

    This function normalizes:
    - None -> "NoneType"
    - bool, int, float, string
    - ObjectId, dict, list
    - Any exotic types fall back to their Python type.__name__.
    """
    if value is None:
        return "NoneType"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int) and not isinstance(value, bool):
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
# Recursive field path discovery (dot-notation)
# =========================

def iter_field_paths(obj: Any, prefix: str | None = None) -> Iterator[Tuple[str, Any]]:
    """
    Recursively yield (field_path, value) pairs from a MongoDB document.

    Semantics:
    - For dicts:
        {"option": {"alloy": ""}}
      -> yields ("option", {...}), ("option.alloy", "")

    - For lists:
        {"option": [{"alloy": ""}, {"diamond": ""}]}
      -> yields ("option", [...]), ("option.alloy", ""), ("option.diamond", "")

    Arrays of scalars:
        {"tags": ["a", "b"]}
      -> yields ("tags", ["a", "b"]), but no "tags.0", "tags.1".
    """
    if isinstance(obj, dict):
        for key, value in obj.items():
            path = f"{prefix}.{key}" if prefix else key
            # Emit the current field path itself
            yield path, value

            # If nested structure, keep drilling down
            if isinstance(value, (dict, list)):
                yield from iter_field_paths(value, path)

    elif isinstance(obj, list):
        # For arrays, maintain the same prefix; descend only into nested structures.
        for item in obj:
            if isinstance(item, (dict, list)):
                yield from iter_field_paths(item, prefix)
            else:
                # Scalar list items are represented by the prefix only.
                continue


# =========================
# One-pass collection profiling
# =========================

def profile_collection_one_pass(
    coll: Collection,
    scan_limit: int | None = None,
) -> List[FieldProfile]:
    """
    One-pass profiler:
    - Scans the collection ONCE (up to scan_limit documents).
    - Discovers all nested field paths (dot-notation).
    - Aggregates:
        - total_docs
        - present_count (per field path)
        - non_null_count
        - type_counts

    Output: list[FieldProfile] sorted by field path.

    This replaces the previous "discover_fields + profile_collection" two-pass design.
    """
    # Structure: field_path -> stats
    stats: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {
            "present_count": 0,
            "non_null_count": 0,
            "type_counts": Counter(),
        }
    )

    total_docs = 0

    # Streaming cursor over the collection; safe for large collections
    cursor = coll.find({}, batch_size=1000, no_cursor_timeout=True)

    try:
        for doc in cursor:
            total_docs += 1

            # Optional sampling cap for very large collections
            if scan_limit is not None and scan_limit > 0 and total_docs > scan_limit:
                break

            # Track which field paths appeared in this document
            seen_paths: set[str] = set()

            # Expand nested fields and update type-level statistics
            for path, value in iter_field_paths(doc):
                seen_paths.add(path)

                type_name = get_type_name(value)
                stats[path]["type_counts"][type_name] += 1

                if value is not None:
                    stats[path]["non_null_count"] += 1

            # After processing this document, update presence counts once per path
            for path in seen_paths:
                stats[path]["present_count"] += 1

    finally:
        cursor.close()

    # Materialize FieldProfile objects from raw stats
    profiles: List[FieldProfile] = []
    for field_path, s in stats.items():
        profiles.append(
            FieldProfile(
                field=field_path,
                total_docs=total_docs,
                present_count=s["present_count"],
                non_null_count=s["non_null_count"],
                type_counts=dict(s["type_counts"]),
            )
        )

    # Stable ordering for downstream consumption
    profiles.sort(key=lambda p: p.field)
    return profiles


# =========================
# Persistence utilities
# =========================

def write_schema_fields(
    profiles: Iterable[FieldProfile],
    output_dir: Path,
    filename: str = "schema_fields.txt",
) -> Path:
    """
    Write all field paths (derived from FieldProfile objects)
    into a plain-text file (one field path per line).
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / filename

    # Derive field list from profiles (no extra DB scan)
    fields = sorted({p.field for p in profiles})
    path.write_text("\n".join(fields), encoding="utf-8")

    return path


def write_schema_profile_csv(
    profiles: Iterable[FieldProfile],
    output_dir: Path,
    filename: str = "schema_profile.csv",
) -> Path:
    """
    Write the per-field profile into a CSV file optimized for analytics and documentation.

    Columns:
    - field_name
    - total_docs
    - present_count
    - non_null_count
    - missing_count
    - missing_pct
    - types_summary
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / filename

    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "field_name",
                "total_docs",
                "present_count",
                "non_null_count",
                "missing_count",
                "missing_pct",
                "types_summary",
            ]
        )

        for p in profiles:
            writer.writerow(
                [
                    p.field,
                    p.total_docs,
                    p.present_count,
                    p.non_null_count,
                    p.missing_count,
                    round(p.missing_pct, 2),
                    p.types_summary,
                ]
            )

    return path
