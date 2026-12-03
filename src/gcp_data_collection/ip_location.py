"""
IP location lookup with an IP2Location BIN file (decision log [1.8]).

- Distinct IPs are read from MongoDB with one $group (plus the number of
  events per IP, to measure how many events each lookup status affects).
- Every IP gets a lookup_status instead of IP2Location's placeholder strings
  ("-", "This parameter is unavailable ...", "IPV6 ADDRESS MISSING IN IPV4
  BIN", "INVALID IP ADDRESS"), which become NULL.
- Results are written to a build collection first and renamed to the target
  only after the counts check out, so a failed run never leaves a half-filled
  collection under the real name.

Logs and run summaries hold counts only, never an IP address.
"""

from __future__ import annotations

import csv
import ipaddress
import json
import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

from pymongo.errors import PyMongoError

logger = logging.getLogger(__name__)

STATUS_OK = "ok"
STATUS_NOT_FOUND = "not_found"            # public IPv4, no country in the BIN
STATUS_NOT_PUBLIC = "not_public"          # private, loopback, reserved, ...
STATUS_IPV6_NOT_SUPPORTED = "ipv6_not_supported"
STATUS_INVALID = "invalid"                # not an IP address at all
STATUS_ERROR = "error"                    # the library raised an exception
STATUSES = (STATUS_OK, STATUS_NOT_FOUND, STATUS_NOT_PUBLIC, STATUS_IPV6_NOT_SUPPORTED, STATUS_INVALID, STATUS_ERROR)

LOCATION_FIELDS = ("country_code", "country_name", "region", "city")
CSV_COLUMNS = ("ip", *LOCATION_FIELDS, "lookup_status")

# Placeholder strings IP2Location returns instead of a value
_PLACEHOLDER_PREFIXES = (
    "This parameter is unavailable",
    "IPV6 ADDRESS MISSING IN IPV4 BIN",
    "INVALID IP ADDRESS",
)


def clean_value(value: Any) -> Optional[str]:
    """Return the value, or None for empty / "-" / IP2Location placeholder strings."""
    if value is None:
        return None
    text = str(value).strip()
    if text in ("", "-") or text.startswith(_PLACEHOLDER_PREFIXES):
        return None
    return text


@dataclass(frozen=True)
class BinInfo:
    """Facts about the BIN file, for the run summary and each result row."""
    path: str
    db_type: int
    db_date: str
    ipv4_ranges: int
    ipv6_ranges: int

    @property
    def supports_ipv6(self) -> bool:
        return self.ipv6_ranges > 0

    @property
    def source(self) -> str:
        return f"IP2Location DB{self.db_type} {self.db_date}"


def bin_info(db: Any, path: Path) -> BinInfo:
    """
    Read the BIN header. The library has no public getter for the database
    date, so this uses its attributes (_dbyear is the year minus 2000).
    """
    return BinInfo(
        path=str(path),
        db_type=int(db._dbtype),
        db_date=f"{2000 + int(db._dbyear):04d}-{int(db._dbmonth):02d}-{int(db._dbday):02d}",
        ipv4_ranges=int(db._ipv4dbcount),
        ipv6_ranges=int(db._ipv6dbcount),
    )


def lookup(db: Any, ip: Any, supports_ipv6: bool) -> Dict[str, Optional[str]]:
    """Return the location fields and lookup_status of one IP."""
    empty: Dict[str, Optional[str]] = {f: None for f in LOCATION_FIELDS}
    try:
        addr = ipaddress.ip_address(str(ip).strip())
    except ValueError:
        return {**empty, "lookup_status": STATUS_INVALID}
    if addr.version == 6 and not supports_ipv6:
        return {**empty, "lookup_status": STATUS_IPV6_NOT_SUPPORTED}
    if not addr.is_global:
        return {**empty, "lookup_status": STATUS_NOT_PUBLIC}
    try:
        rec = db.get_all(str(addr))
    except Exception as exc:  # the library raises plain exceptions on bad files
        logger.debug("Lookup failed: %s", type(exc).__name__)
        return {**empty, "lookup_status": STATUS_ERROR}
    result = {
        "country_code": clean_value(rec.country_short),
        "country_name": clean_value(rec.country_long),
        "region": clean_value(rec.region),
        "city": clean_value(rec.city),
    }
    status = STATUS_OK if result["country_code"] else STATUS_NOT_FOUND
    return {**result, "lookup_status": status}


# =========================
# Reading IPs
# =========================

def distinct_ips_pipeline(sample: Optional[int] = None) -> List[Dict[str, Any]]:
    """One row per distinct ip with its number of events."""
    pipeline: List[Dict[str, Any]] = [{"$sample": {"size": sample}}] if sample else []
    pipeline += [
        {"$match": {"ip": {"$exists": True}}},
        {"$group": {"_id": "$ip", "events": {"$sum": 1}}},
    ]
    return pipeline


def iter_distinct_ips(coll: Any, sample: Optional[int] = None) -> Iterator[Tuple[Any, int]]:
    """Yield (ip, events). allowDiskUse: 3.2 million groups do not fit in 100 MB."""
    cursor = coll.aggregate(distinct_ips_pipeline(sample), allowDiskUse=True, batchSize=10_000)
    try:
        for row in cursor:
            yield row["_id"], row["events"]
    finally:
        cursor.close()


# =========================
# Building results
# =========================

@dataclass
class LookupStats:
    ips: Counter = field(default_factory=Counter)
    events: Counter = field(default_factory=Counter)

    def add(self, status: str, events: int) -> None:
        self.ips[status] += 1
        self.events[status] += events

    @property
    def total_ips(self) -> int:
        return sum(self.ips.values())

    @property
    def total_events(self) -> int:
        return sum(self.events.values())

    def as_dict(self) -> Dict[str, Any]:
        def share(counter: Counter, total: int) -> Dict[str, Any]:
            return {
                s: {"count": counter[s], "pct": round(counter[s] * 100 / total, 4) if total else 0.0}
                for s in STATUSES
            }
        return {
            "total_ips": self.total_ips,
            "total_events": self.total_events,
            "ips_by_status": share(self.ips, self.total_ips),
            "events_by_status": share(self.events, self.total_events),
        }


def build_documents(
    rows: Iterable[Tuple[Any, int]],
    db: Any,
    info: BinInfo,
    lookup_at: datetime,
    stats: LookupStats,
    progress_every: Optional[int] = None,
) -> Iterator[Dict[str, Any]]:
    """Yield one result document per distinct IP and fill stats."""
    start = time.monotonic()
    for i, (ip, events) in enumerate(rows, 1):
        result = lookup(db, ip, info.supports_ipv6)
        stats.add(result["lookup_status"], events)
        yield {"_id": str(ip), **result, "lookup_at": lookup_at, "source": info.source}
        if progress_every and i % progress_every == 0:
            elapsed = time.monotonic() - start
            logger.info("Progress: %d IPs in %.1f s (%.0f IPs/s)", i, elapsed, i / elapsed if elapsed else 0.0)


def write_results(
    docs: Iterable[Dict[str, Any]],
    build_coll: Any,
    csv_path: Path,
    batch_size: int = 10_000,
) -> int:
    """Insert into the (empty) build collection and write the CSV in one pass."""
    csv_path = Path(csv_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    batch: List[Dict[str, Any]] = []
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(CSV_COLUMNS)
        for doc in docs:
            writer.writerow([doc["_id"], *(doc[c] if doc[c] is not None else "" for c in LOCATION_FIELDS), doc["lookup_status"]])
            batch.append(doc)
            if len(batch) >= batch_size:
                build_coll.insert_many(batch, ordered=False)
                written += len(batch)
                batch = []
        if batch:
            build_coll.insert_many(batch, ordered=False)
            written += len(batch)
    return written


def publish_collection(db: Any, build_name: str, target_name: str, expected: int) -> None:
    """
    Replace the target with the build collection, but only if the build holds
    exactly the expected number of documents. renameCollection with
    dropTarget swaps it in one step.
    """
    actual = db[build_name].count_documents({})
    if actual != expected:
        raise RuntimeError(f"Build collection has {actual} documents, expected {expected}; target left unchanged")
    db[build_name].rename(target_name, dropTarget=True)


def write_run_summary(summary: Dict[str, Any], path: Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(summary, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    return path


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)
