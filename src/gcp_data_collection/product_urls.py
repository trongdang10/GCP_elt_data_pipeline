"""
Product id -> URL list for the product name crawler (decision log [1.9]).

- One aggregation in MongoDB reads the 7 event types of Phase 1 step 6:
  product_id (viewing_product_id when product_id is missing or empty) with
  current_url from 6 product events, and viewing_product_id with referrer_url
  from product_view_all_recommend_clicked. MongoDB already cuts the query
  string and the fragment, so click ids (fbclid, gclid, ...) never reach
  Python; it only counts how many events had them.
- Python cleans each URL again (scheme + host + path only: no query,
  fragment, user info or port) and classifies its host:
    store     www.glamira.<tld>: a live shop, the only crawl candidates
    internal  any other glamira host (stage., test., ...): not a shop
    other     every other host (sister shops, external referrers)
- Per product: a representative store URL (the most frequent one; ties go to
  the alphabetically first, so reruns give the same answer) and the store
  hosts ordered by number of events (crawl fallback order, decision [1.9] Q2).
- check_cart_coverage counts checkout_success cart lines whose product is not
  in the list (rows of fact_sales_order without a dim_product match) and
  returns every such product id, written to a CSV for the crawler ([1.10]).

Logs and run summaries hold counts, host names and catalog product ids only.
"""

from __future__ import annotations

import csv
import logging
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Set, Tuple
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

PRODUCT_EVENTS = (
    "view_product_detail",
    "select_product_option",
    "select_product_option_quality",
    "add_to_cart_action",
    "product_detail_recommendation_visible",
    "product_detail_recommendation_noticed",
)
RECO_EVENT = "product_view_all_recommend_clicked"
CART_EVENT = "checkout_success"

SOURCE_PRODUCT = "product_events"   # PRODUCT_EVENTS, current_url
SOURCE_RECO = "view_all_reco"       # RECO_EVENT, referrer_url
SOURCES = (SOURCE_PRODUCT, SOURCE_RECO)

HOST_STORE = "store"
HOST_INTERNAL = "internal"
HOST_OTHER = "other"
HOST_CLASSES = (HOST_STORE, HOST_INTERNAL, HOST_OTHER)

# www.glamira.de, www.glamira.co.uk, www.glamira.com.tr, www.glamira.africa
_STORE_HOST = re.compile(r"www\.glamira\.(?:[a-z]{2,6}|(?:co|com)\.[a-z]{2})")
_GLAMIRA_HOST = re.compile(r"(?:[a-z0-9-]+\.)*glamira\.(?:[a-z]{2,6}|(?:co|com)\.[a-z]{2})")
_CLICK_ID = r"[?&](?:fbclid|gclid|msclkid|dclid|yclid)="

CSV_COLUMNS = ("product_id", "url", "url_events", "events", "hosts")
CART_MISSING_COLUMNS = ("product_id", "lines")
HOSTS_SEPARATOR = "|"


# =========================
# URLs and hosts
# =========================

def normalize_url(url: Any) -> Optional[str]:
    """Return scheme://host/path (no query, fragment, user info or port), or None."""
    if not isinstance(url, str):
        return None
    text = url.strip()
    if not text:
        return None
    try:
        parts = urlsplit(text)
        host = parts.hostname  # lower case, without user info and port
    except ValueError:
        return None
    scheme = parts.scheme.lower()
    if scheme not in ("http", "https") or not host:
        return None
    return f"{scheme}://{host}{parts.path or '/'}"


def classify_host(host: Optional[str]) -> str:
    if host and _STORE_HOST.fullmatch(host):
        return HOST_STORE
    if host and _GLAMIRA_HOST.fullmatch(host):
        return HOST_INTERNAL
    return HOST_OTHER


def host_of(url: str) -> Optional[str]:
    return urlsplit(url).hostname


# =========================
# Reading events
# =========================

def _url_base(field_path: str) -> Dict[str, Any]:
    """The URL without fragment and query string, computed inside MongoDB."""
    no_fragment = {"$arrayElemAt": [{"$split": [field_path, "#"]}, 0]}
    return {"$cond": [
        {"$eq": [{"$type": field_path}, "string"]},
        {"$arrayElemAt": [{"$split": [no_fragment, "?"]}, 0]},
        None,
    ]}


def url_groups_pipeline(sample: Optional[int] = None) -> List[Dict[str, Any]]:
    """One row per (source, product id, URL without query) with event counts."""
    is_reco = {"$eq": ["$collection", RECO_EVENT]}
    product_id = {"$cond": [
        {"$in": [{"$ifNull": ["$product_id", ""]}, ["", None]]},
        "$viewing_product_id",
        "$product_id",
    ]}
    pipeline: List[Dict[str, Any]] = [{"$sample": {"size": sample}}] if sample else []
    pipeline += [
        {"$match": {"collection": {"$in": [*PRODUCT_EVENTS, RECO_EVENT]}}},
        {"$project": {
            "_id": 0,
            "src": {"$cond": [is_reco, SOURCE_RECO, SOURCE_PRODUCT]},
            "pid": {"$cond": [is_reco, "$viewing_product_id", product_id]},
            "url": {"$cond": [is_reco, "$referrer_url", "$current_url"]},
        }},
        {"$project": {
            "src": 1,
            "pid": 1,
            "base": _url_base("$url"),
            "has_query": {"$cond": [
                {"$eq": [{"$type": "$url"}, "string"]},
                {"$gte": [{"$indexOfCP": ["$url", "?"]}, 0]},
                False,
            ]},
            "has_click_id": {"$cond": [
                {"$eq": [{"$type": "$url"}, "string"]},
                {"$regexMatch": {"input": "$url", "regex": _CLICK_ID, "options": "i"}},
                False,
            ]},
        }},
        {"$group": {
            "_id": {"src": "$src", "pid": "$pid", "base": "$base"},
            "events": {"$sum": 1},
            "with_query": {"$sum": {"$cond": ["$has_query", 1, 0]}},
            "with_click_id": {"$sum": {"$cond": ["$has_click_id", 1, 0]}},
        }},
    ]
    return pipeline


@dataclass(frozen=True)
class UrlGroup:
    src: str
    pid: Any
    base: Any
    events: int
    with_query: int = 0
    with_click_id: int = 0


def iter_url_groups(coll: Any, sample: Optional[int] = None) -> Iterator[UrlGroup]:
    cursor = coll.aggregate(url_groups_pipeline(sample), allowDiskUse=True, batchSize=10_000)
    try:
        for row in cursor:
            key = row["_id"]
            yield UrlGroup(src=key.get("src"), pid=key.get("pid"), base=key.get("base"),
                           events=row["events"], with_query=row.get("with_query", 0),
                           with_click_id=row.get("with_click_id", 0))
    finally:
        cursor.close()


def clean_product_id(value: Any) -> Optional[str]:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text or None


# =========================
# Building the product list
# =========================

@dataclass
class _Product:
    events: Counter = field(default_factory=Counter)        # per source
    store_urls: Counter = field(default_factory=Counter)
    store_hosts: Counter = field(default_factory=Counter)
    events_by_host_class: Counter = field(default_factory=Counter)


@dataclass
class ProductUrlBuilder:
    products: Dict[str, _Product] = field(default_factory=lambda: defaultdict(_Product))
    events: Counter = field(default_factory=Counter)                 # per source
    events_with_query: Counter = field(default_factory=Counter)
    events_with_click_id: Counter = field(default_factory=Counter)
    events_without_product_id: Counter = field(default_factory=Counter)
    events_without_url: Counter = field(default_factory=Counter)
    events_by_host_class: Counter = field(default_factory=Counter)
    non_store_hosts: Counter = field(default_factory=Counter)        # host -> events

    def add(self, group: UrlGroup) -> None:
        src, n = group.src, group.events
        self.events[src] += n
        self.events_with_query[src] += group.with_query
        self.events_with_click_id[src] += group.with_click_id
        pid = clean_product_id(group.pid)
        if pid is None:
            self.events_without_product_id[src] += n
            return
        product = self.products[pid]
        product.events[src] += n
        url = normalize_url(group.base)
        if url is None:
            self.events_without_url[src] += n
            return
        host = host_of(url)
        host_class = classify_host(host)
        self.events_by_host_class[host_class] += n
        product.events_by_host_class[host_class] += n
        if host_class == HOST_STORE:
            product.store_urls[url] += n
            product.store_hosts[host] += n
        else:
            self.non_store_hosts[host] += n

    def documents(self, built_at: datetime) -> List[Dict[str, Any]]:
        docs = []
        for pid in sorted(self.products, key=_product_sort_key):
            p = self.products[pid]
            url, url_events = _most_frequent(p.store_urls)
            docs.append({
                "_id": pid,
                "url": url,
                "url_events": url_events,
                "events": sum(p.events.values()),
                "events_by_source": {s: p.events[s] for s in SOURCES},
                "events_by_host_class": {c: p.events_by_host_class[c] for c in HOST_CLASSES},
                "hosts": [{"host": h, "events": n} for h, n in _ordered(p.store_hosts)],
                "distinct_store_urls": len(p.store_urls),
                "built_at": built_at,
            })
        return docs

    def stats(self, top_hosts: int = 20) -> Dict[str, Any]:
        per_source = lambda c: {s: c[s] for s in SOURCES}  # noqa: E731
        products = self.products.values()
        return {
            "events": per_source(self.events),
            "events_with_query_string": per_source(self.events_with_query),
            "events_with_click_id": per_source(self.events_with_click_id),
            "events_without_product_id": per_source(self.events_without_product_id),
            "events_without_url": per_source(self.events_without_url),
            "events_by_host_class": {c: self.events_by_host_class[c] for c in HOST_CLASSES},
            "products": len(self.products),
            "products_with_store_url": sum(1 for p in products if p.store_urls),
            "products_without_store_url": sum(1 for p in products if not p.store_urls),
            "products_with_internal_host_events": sum(1 for p in products if p.events_by_host_class[HOST_INTERNAL]),
            "products_non_numeric_id": sum(1 for pid in self.products if not pid.isdigit()),
            "products_from_view_all_reco_only": sum(
                1 for p in products if p.events[SOURCE_RECO] and not p.events[SOURCE_PRODUCT]),
            "top_non_store_hosts": [{"host": h, "events": n} for h, n in _ordered(self.non_store_hosts)[:top_hosts]],
        }


def _ordered(counter: Counter) -> List[Tuple[str, int]]:
    """Most events first; ties alphabetically, so reruns give the same order."""
    return sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))


def _most_frequent(counter: Counter) -> Tuple[Optional[str], int]:
    ordered = _ordered(counter)
    return ordered[0] if ordered else (None, 0)


def _product_sort_key(pid: str) -> Tuple[int, int, str]:
    return (0, int(pid), pid) if pid.isdigit() else (1, 0, pid)


# =========================
# Writing results
# =========================

def csv_row(doc: Dict[str, Any]) -> List[Any]:
    return [
        doc["_id"],
        doc["url"] or "",
        doc["url_events"],
        doc["events"],
        HOSTS_SEPARATOR.join(h["host"] for h in doc["hosts"]),
    ]


def write_results(docs: Iterable[Dict[str, Any]], build_coll: Any, csv_path: Path, batch_size: int = 10_000) -> int:
    """Insert into the (empty) build collection and write the CSV in one pass."""
    csv_path = Path(csv_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    batch: List[Dict[str, Any]] = []
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(CSV_COLUMNS)
        for doc in docs:
            writer.writerow(csv_row(doc))
            batch.append(doc)
            if len(batch) >= batch_size:
                build_coll.insert_many(batch, ordered=False)
                written += len(batch)
                batch = []
        if batch:
            build_coll.insert_many(batch, ordered=False)
            written += len(batch)
    return written


# =========================
# Cart coverage (decision [1.9] Q4)
# =========================

def cart_query() -> Tuple[Dict[str, Any], Dict[str, Any]]:
    return {"collection": CART_EVENT}, {"_id": 0, "cart_products.product_id": 1}


def check_cart_coverage(events: Iterable[Dict[str, Any]], product_ids: Set[str],
                        max_missing_listed: int = 50) -> Dict[str, Any]:
    """Count checkout_success cart lines whose product_id is not in product_ids."""
    c: Counter = Counter()
    cart_ids: Set[str] = set()
    missing: Counter = Counter()  # product id -> lines
    for event in events:
        c["events"] += 1
        lines = event.get("cart_products")
        if not isinstance(lines, list) or not lines:
            c["events_without_cart"] += 1
            continue
        event_missing = False
        for line in lines:
            c["lines"] += 1
            pid = clean_product_id(line.get("product_id") if isinstance(line, dict) else None)
            if pid is None:
                c["lines_without_product_id"] += 1
                event_missing = True
                continue
            cart_ids.add(pid)
            if pid not in product_ids:
                c["lines_not_in_product_list"] += 1
                missing[pid] += 1
                event_missing = True
        if event_missing:
            c["events_with_unmatched_line"] += 1
    return {
        "events": c["events"],
        "events_without_cart": c["events_without_cart"],
        "lines": c["lines"],
        "lines_without_product_id": c["lines_without_product_id"],
        "lines_not_in_product_list": c["lines_not_in_product_list"],
        "events_with_unmatched_line": c["events_with_unmatched_line"],
        "distinct_cart_products": len(cart_ids),
        "distinct_cart_products_not_in_list": len(missing),
        "missing_product_ids_top": [pid for pid, _ in _ordered(missing)[:max_missing_listed]],
        # every missing id, for write_cart_missing_ids; not meant for the run summary
        "missing_products": [{"product_id": pid, "lines": n} for pid, n in _ordered(missing)],
    }


def write_cart_missing_ids(missing_products: Iterable[Dict[str, Any]], csv_path: Path) -> int:
    """CSV product_id,lines (catalog ids, most lines first): extra input of the crawler."""
    csv_path = Path(csv_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(CART_MISSING_COLUMNS)
        for row in missing_products:
            writer.writerow([row["product_id"], row["lines"]])
            n += 1
    return n
