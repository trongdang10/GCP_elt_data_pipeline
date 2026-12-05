"""
Product name crawler (decision log [1.10]), Phase 1 step 6.

What it asks for: one JSON document per product from the store endpoint
    https://www.glamira.<tld>/productcustomizer/reactdata/index/id/<product_id>/
(allowed in robots.txt; the same data the first run read from the page).
"Active name" = the name the live catalog returns now (decision [1.10] Q3).

Which store (decision [1.10] Q3):
    www.glamira.co.uk, then www.glamira.ie (English), then the product's own
    store hosts from the events, most events first. www.glamira.com is left
    out: it answers with a bot challenge. Products without a store URL get
    crawl_status no_store_url and no request. Product ids from the cart check
    (no events, no URL) are tried on the English stores only.
    The crawler moves to the next store ONLY on "404 Product not found".
    Any other answer ends the product with its status; products that did not
    end with ok / not_found / no_store_url are tried again on the next run.

Being polite (decision [1.10] Q2):
    one rate limit for every glamira host (default 2 requests/s), a few
    requests at a time, robots.txt checked per host before the first request,
    429 -> wait Retry-After (whole crawler), 5xx / timeout -> back off and
    retry, and stop the whole run when bot blocks or 429s pass a threshold.
    No attempt is made to get past a bot challenge: it is recorded as blocked.

Safety:
    only https://www.glamira.<tld> hosts (checked again right before each
    request), redirects are not followed, response size and time are capped,
    the body is read with json.loads only, cookies are not kept, and only a
    fixed list of fields is written. The raw JSON is not stored.

Resume: each finished product is appended to a JSONL checkpoint at once.
Run summaries hold counts and host names only.
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import os
import random
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Awaitable, Callable, Deque, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

import aiohttp

from gcp_data_collection.product_urls import HOST_STORE, HOSTS_SEPARATOR, classify_host

logger = logging.getLogger(__name__)

USER_AGENT = "glamira-elt-portfolio-crawler/0.1"
ENDPOINT_PATH = "/productcustomizer/reactdata/index/id/{pid}/"
PREFERRED_HOSTS = ("www.glamira.co.uk", "www.glamira.ie")
EXCLUDED_HOSTS = frozenset({"www.glamira.com"})  # Akamai bot challenge (1.10.0)

SOURCE_EVENTS = "events"  # product list of step 1.9 (product_urls)
SOURCE_CART = "cart"      # checkout_success product ids missing from that list

# Final status of one product
OK = "ok"
NOT_FOUND = "not_found"
NO_STORE_URL = "no_store_url"
BLOCKED = "blocked"
RATE_LIMITED = "rate_limited"
SERVER_ERROR = "server_error"
NETWORK_ERROR = "network_error"
REDIRECT = "redirect"
TOO_LARGE = "too_large"
PARSE_ERROR = "parse_error"
HTTP_ERROR = "http_error"
ROBOTS_DISALLOWED = "robots_disallowed"
INVALID_ID = "invalid_product_id"
DONE_STATUSES = frozenset({OK, NOT_FOUND, NO_STORE_URL, INVALID_ID})  # not asked again on resume
RETRY_KINDS = frozenset({RATE_LIMITED, SERVER_ERROR, NETWORK_ERROR})

# reactdata key -> output column. Nothing else from the response is kept.
FIELD_MAP = (
    ("name", "product_name"),
    ("sku", "sku"),
    ("product_type", "product_type"),
    ("type_id", "type_id"),
    ("category_name", "category_name"),
    ("collection", "collection"),
    ("gender", "gender"),
    ("store_code", "store_code"),
)
PRODUCT_FIELDS = tuple(col for _, col in FIELD_MAP)
CSV_COLUMNS = (
    "product_id", *PRODUCT_FIELDS,
    "crawl_status", "http_status", "store_host", "stores_tried", "attempts", "source", "crawled_at_utc",
)
MAX_TEXT = 500
CHALLENGE_MARKERS = (b"bm-verify", b"/_sec/", b"akam-logo")


# =========================
# Hosts and plan
# =========================

def is_allowed_host(host: Any) -> bool:
    return isinstance(host, str) and classify_host(host) == HOST_STORE and host not in EXCLUDED_HOSTS


def endpoint_url(host: str, pid: str) -> str:
    if not is_allowed_host(host):
        raise ValueError(f"host not allowed: {host!r}")
    if not pid.isdigit():
        raise ValueError(f"product id is not numeric: {pid!r}")
    return f"https://{host}{ENDPOINT_PATH.format(pid=pid)}"


@dataclass(frozen=True)
class Target:
    product_id: str
    hosts: Tuple[str, ...]         # stores to ask, in order
    source: str                    # events / cart
    event_hosts: Tuple[str, ...] = ()  # store hosts seen in the events (step 1.9)


def crawl_hosts(event_hosts: Iterable[str]) -> Tuple[str, ...]:
    """English stores first, then the product's own store hosts in event order."""
    out: List[str] = []
    for host in (*PREFERRED_HOSTS, *event_hosts):
        host = host.strip().lower() if isinstance(host, str) else host
        if is_allowed_host(host) and host not in out:
            out.append(host)
    return tuple(out)


def read_product_urls(path: Path) -> List[Tuple[str, List[str]]]:
    """(product_id, store hosts by events) from product_urls_full.csv of step 1.9."""
    rows = []
    with Path(path).open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            pid = (row.get("product_id") or "").strip()
            if not pid:
                continue
            hosts = [h for h in (row.get("hosts") or "").split(HOSTS_SEPARATOR) if h]
            rows.append((pid, hosts))
    return rows


def read_extra_ids(path: Path) -> List[str]:
    """product_id column of cart_missing_product_ids.csv (step 1.10b)."""
    with Path(path).open(newline="", encoding="utf-8") as f:
        return [pid for pid in ((r.get("product_id") or "").strip() for r in csv.DictReader(f)) if pid]


def build_plan(products: Sequence[Tuple[str, Sequence[str]]], extra_ids: Sequence[str] = ()) -> List[Target]:
    """One target per product id; a product without a store URL gets no hosts (no request)."""
    targets: Dict[str, Target] = {}
    for pid, event_hosts in products:
        event_hosts = tuple(h for h in event_hosts if classify_host(h) == HOST_STORE)
        hosts = crawl_hosts(event_hosts) if event_hosts else ()
        targets.setdefault(pid, Target(pid, hosts, SOURCE_EVENTS, event_hosts))
    for pid in extra_ids:
        if pid not in targets:
            targets[pid] = Target(pid, crawl_hosts(()), SOURCE_CART)
    return sorted(targets.values(), key=lambda t: _pid_key(t.product_id))


def _pid_key(pid: str) -> Tuple[int, int, str]:
    return (0, int(pid), pid) if pid.isdigit() else (1, 0, pid)


def sample_group(t: Target) -> str:
    if t.source == SOURCE_CART:
        return "cart"
    if not t.hosts:
        return "no_store_url"
    return "english_store" if set(t.event_hosts) & set(PREFERRED_HOSTS) else "other_store"


def select_sample(targets: Sequence[Target], n: int, seed: int = 20261205) -> List[Target]:
    """Up to n targets spread over the 4 groups (english / other store / cart / no URL)."""
    groups: Dict[str, List[Target]] = {}
    for t in targets:
        groups.setdefault(sample_group(t), []).append(t)
    rng = random.Random(seed)
    names = sorted(groups)
    picked: List[Target] = []
    left = n
    for i, name in enumerate(names):
        share = left // (len(names) - i)
        take = min(share, len(groups[name]))
        picked += rng.sample(groups[name], take)
        left -= take
    return sorted(picked, key=lambda t: _pid_key(t.product_id))


# =========================
# Reading one response
# =========================

@dataclass
class Response:
    kind: str
    http_status: Optional[int] = None
    fields: Optional[Dict[str, Optional[str]]] = None
    retry_after: Optional[float] = None
    size: int = 0


def _text(value: Any) -> Optional[str]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        value = str(value)
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value[:MAX_TEXT] or None


def extract_fields(data: Any, pid: str) -> Optional[Dict[str, Optional[str]]]:
    """Whitelisted fields, or None if this is not the product asked for or has no name."""
    if not isinstance(data, dict) or _text(data.get("product_id")) != pid:
        return None
    fields = {col: _text(data.get(key)) for key, col in FIELD_MAP}
    return fields if fields["product_name"] else None


def parse_retry_after(value: Optional[str], now: Optional[datetime] = None) -> Optional[float]:
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max(0.0, (when - (now or datetime.now(timezone.utc))).total_seconds())


def _is_json(content_type: str) -> bool:
    return content_type.split(";")[0].strip().lower() == "application/json"


def classify_response(status: int, content_type: str, body: bytes, pid: str,
                      retry_after: Optional[str] = None) -> Response:
    size = len(body)
    if any(m in body for m in CHALLENGE_MARKERS) or status == 403:
        return Response(BLOCKED, status, size=size)
    if status == 429:
        return Response(RATE_LIMITED, status, retry_after=parse_retry_after(retry_after), size=size)
    if 300 <= status < 400:
        return Response(REDIRECT, status, size=size)
    if status >= 500:
        return Response(SERVER_ERROR, status, size=size)
    if status == 404:
        if _is_json(content_type):
            try:
                data = json.loads(body)
            except ValueError:
                data = None
            if isinstance(data, dict) and str(data.get("error", "")).strip().lower() == "product not found":
                return Response(NOT_FOUND, status, size=size)
        return Response(HTTP_ERROR, status, size=size)
    if status != 200:
        return Response(HTTP_ERROR, status, size=size)
    if not _is_json(content_type):
        return Response(BLOCKED, status, size=size)  # a page instead of data: a challenge we do not know yet
    try:
        data = json.loads(body)
    except ValueError:
        return Response(PARSE_ERROR, status, size=size)
    fields = extract_fields(data, pid)
    if fields is None:
        return Response(PARSE_ERROR, status, size=size)
    return Response(OK, status, fields=fields, size=size)


# =========================
# Politeness
# =========================

class RateLimiter:
    """One shared pace for all requests: start times at least 1/rate apart.
    A waiter checks again after every sleep, so a pause (429) also holds back
    requests that were already waiting."""

    def __init__(self, rate: float, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep):
        if rate <= 0:
            raise ValueError("rate must be > 0")
        self.interval = 1.0 / rate
        self._clock = clock
        self._sleep = sleep
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = self._clock()
                if now >= self._next:
                    self._next = now + self.interval
                    return
                delay = self._next - now
            await self._sleep(delay)

    def pause(self, seconds: float) -> None:
        """Nobody starts a request for `seconds` (after a 429)."""
        self._next = max(self._next, self._clock() + seconds)


class CircuitBreaker:
    """Trips when more than max_bad of the last `window` answers were blocks or 429s."""

    def __init__(self, window: int = 100, max_bad: int = 10):
        self.window: Deque[bool] = deque(maxlen=window)
        self.max_bad = max_bad
        self.tripped = False

    def record(self, kind: str) -> None:
        self.window.append(kind in (BLOCKED, RATE_LIMITED))
        if sum(self.window) > self.max_bad:
            self.tripped = True


class CrawlAborted(Exception):
    pass


ALLOW_ALL = "allow_all"
DENY_ALL = "deny_all"


def robots_policy(status: Optional[int], content_type: str, body: bytes) -> Any:
    """RFC 9309: 4xx = no rules; 5xx, network errors, challenges = assume everything is disallowed."""
    if status is None or any(m in body for m in CHALLENGE_MARKERS):
        return DENY_ALL
    if status == 200 and content_type.split(";")[0].strip().lower() == "text/plain":
        parser = RobotFileParser()
        parser.parse(body.decode("utf-8", errors="replace").lstrip("﻿").splitlines())
        return parser
    if 400 <= status < 500 and status != 429:
        return ALLOW_ALL
    return DENY_ALL


def robots_allows(policy: Any, url: str, user_agent: str = USER_AGENT) -> bool:
    if policy == ALLOW_ALL:
        return True
    if policy == DENY_ALL or policy is None:
        return False
    return policy.can_fetch(user_agent, url)


# =========================
# Crawler
# =========================

UrlMap = Callable[[str], str]


@dataclass
class Raw:
    status: Optional[int]          # None: network error or timeout
    content_type: str = ""
    body: bytes = b""
    retry_after: Optional[str] = None
    too_large: bool = False


@dataclass
class CrawlStats:
    requests: Counter = field(default_factory=Counter)          # kind -> count
    http_status: Counter = field(default_factory=Counter)
    bytes: int = 0
    robots: Dict[str, str] = field(default_factory=dict)        # host -> allowed / disallowed / ...
    hosts_skipped_by_robots: Counter = field(default_factory=Counter)


def new_session(concurrency: int) -> aiohttp.ClientSession:
    """No cookies kept (bot-manager cookies are not sent back), no proxy settings from the environment."""
    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=max(1, concurrency), ttl_dns_cache=300),
        cookie_jar=aiohttp.DummyCookieJar(),
        trust_env=False,
    )


class Crawler:
    def __init__(self, session: Any, limiter: RateLimiter, breaker: CircuitBreaker, *,
                 max_attempts: int = 3, timeout_s: float = 20.0, max_bytes: int = 2_000_000,
                 backoff_s: float = 2.0, max_retry_after_s: float = 300.0, default_retry_after_s: float = 60.0,
                 currency: Optional[str] = None, url_map: UrlMap = lambda u: u,
                 sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
                 now: Callable[[], datetime] = lambda: datetime.now(timezone.utc).replace(microsecond=0)):
        self.session = session
        self.limiter = limiter
        self.breaker = breaker
        self.max_attempts = max_attempts
        self.timeout_s = timeout_s
        self.max_bytes = max_bytes
        self.backoff_s = backoff_s
        self.max_retry_after_s = max_retry_after_s
        self.default_retry_after_s = default_retry_after_s
        self.currency = currency
        self.url_map = url_map    # tests point the real URL at a local server
        self._sleep = sleep
        self._now = now
        self.robots: Dict[str, Any] = {}
        self.stats = CrawlStats()

    # ---- one HTTP request ----
    async def _get(self, url: str, accept: str) -> Raw:
        parts = urlsplit(url)
        if (parts.scheme != "https" or not is_allowed_host(parts.hostname) or parts.port is not None
                or parts.username is not None or parts.netloc != parts.hostname):
            raise ValueError(f"refusing to fetch {url!r}")  # the plan never gets here
        if self.breaker.tripped:
            raise CrawlAborted("circuit breaker tripped")
        await self.limiter.acquire()
        if self.breaker.tripped:  # tripped while this request was waiting
            raise CrawlAborted("circuit breaker tripped")
        try:
            async with self.session.get(
                self.url_map(url),
                allow_redirects=False,
                timeout=aiohttp.ClientTimeout(total=self.timeout_s),
                headers={"User-Agent": USER_AGENT, "Accept": accept},
            ) as resp:
                chunks: List[bytes] = []
                size = 0
                async for chunk in resp.content.iter_chunked(64 * 1024):
                    size += len(chunk)
                    self.stats.bytes += len(chunk)
                    if size > self.max_bytes:
                        return Raw(resp.status, too_large=True)
                    chunks.append(chunk)
                return Raw(resp.status, resp.headers.get("Content-Type", ""), b"".join(chunks),
                           resp.headers.get("Retry-After"))
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return Raw(None)

    # ---- robots.txt ----
    async def load_robots(self, hosts: Iterable[str]) -> None:
        for host in sorted(set(hosts)):
            if host in self.robots or not is_allowed_host(host):
                continue
            raw = await self._get(f"https://{host}/robots.txt", "text/plain")
            self.stats.requests["robots"] += 1
            policy = robots_policy(None if raw.too_large else raw.status, raw.content_type, raw.body)
            self.robots[host] = policy
            if robots_allows(policy, endpoint_url(host, "1")):
                self.stats.robots[host] = "allowed"
            elif isinstance(policy, RobotFileParser):
                self.stats.robots[host] = "disallowed"
            else:
                self.stats.robots[host] = f"unavailable_{raw.status}"
            challenged = any(m in raw.body for m in CHALLENGE_MARKERS)
            self.breaker.record(BLOCKED if challenged or raw.status in (403, 429) else OK)

    # ---- one product on one store, with retries ----
    async def fetch(self, host: str, pid: str) -> Tuple[Response, int]:
        url = endpoint_url(host, pid)
        if self.currency:
            url += f"?currency={self.currency}"
        attempts = 0
        while True:
            attempts += 1
            raw = await self._get(url, "application/json")
            if raw.too_large:
                res = Response(TOO_LARGE, raw.status)
            elif raw.status is None:
                res = Response(NETWORK_ERROR)
            else:
                res = classify_response(raw.status, raw.content_type, raw.body, pid, retry_after=raw.retry_after)
            if raw.status is not None:
                self.stats.http_status[raw.status] += 1
            self.stats.requests[res.kind] += 1
            self.breaker.record(res.kind)
            if res.kind not in RETRY_KINDS or attempts >= self.max_attempts:
                return res, attempts
            if res.kind == RATE_LIMITED:
                wait = res.retry_after if res.retry_after is not None else self.default_retry_after_s
                if wait > self.max_retry_after_s:
                    return res, attempts
                logger.warning("429 from %s: pausing every request for %.0f s", host, wait)
                self.limiter.pause(wait)
            else:
                await self._sleep(self.backoff_s * 2 ** (attempts - 1))

    # ---- one product ----
    async def crawl_product(self, target: Target) -> Dict[str, Any]:
        record: Dict[str, Any] = {"product_id": target.product_id, **{c: None for c in PRODUCT_FIELDS},
                                  "http_status": None, "store_host": None, "stores_tried": 0, "attempts": 0,
                                  "source": target.source}
        if not target.product_id.isdigit() or not target.hosts:
            record["crawl_status"] = INVALID_ID if not target.product_id.isdigit() else NO_STORE_URL
            record["crawled_at_utc"] = self._now().isoformat()
            return record
        status = ROBOTS_DISALLOWED
        for host in target.hosts:
            if not robots_allows(self.robots.get(host), endpoint_url(host, target.product_id)):
                self.stats.hosts_skipped_by_robots[host] += 1
                continue
            res, attempts = await self.fetch(host, target.product_id)
            record["stores_tried"] += 1
            record["attempts"] += attempts
            record["http_status"] = res.http_status
            record["store_host"] = host
            status = res.kind
            if res.kind == NOT_FOUND:
                continue
            if res.kind == OK:
                record.update(res.fields or {})
            break
        if status == NOT_FOUND:
            record["store_host"] = None
        record["crawl_status"] = status
        record["crawled_at_utc"] = self._now().isoformat()
        return record


# =========================
# Checkpoint and output
# =========================

def load_checkpoint(path: Path) -> Dict[str, Dict[str, Any]]:
    """Last record per product. A half-written last line (crash) is ignored."""
    records: Dict[str, Dict[str, Any]] = {}
    path = Path(path)
    if not path.exists():
        return records
    with path.open(encoding="utf-8") as f:
        for line in f:
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if isinstance(rec, dict) and rec.get("product_id"):
                records[rec["product_id"]] = rec
    return records


class CheckpointWriter:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._f = self.path.open("a", encoding="utf-8")

    def write(self, record: Dict[str, Any]) -> None:
        self._f.write(json.dumps({k: record.get(k) for k in CSV_COLUMNS}, ensure_ascii=False) + "\n")
        self._f.flush()
        os.fsync(self._f.fileno())

    def close(self) -> None:
        self._f.close()


def write_csv(records: Iterable[Dict[str, Any]], path: Path) -> int:
    """Whitelisted columns only; written to a temp file and renamed."""
    path = Path(path)
    tmp = path.with_suffix(path.suffix + ".tmp")
    n = 0
    with tmp.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(CSV_COLUMNS)
        for rec in records:
            writer.writerow(["" if rec.get(c) is None else rec.get(c) for c in CSV_COLUMNS])
            n += 1
    tmp.replace(path)
    return n


async def run_crawl(targets: Sequence[Target], crawler: Crawler, writer: CheckpointWriter, concurrency: int = 4,
                    progress_every: int = 500) -> Dict[str, Any]:
    """Crawl targets with `concurrency` workers. Returns counts; aborted=True if the breaker tripped."""
    queue: asyncio.Queue = asyncio.Queue()
    for t in targets:
        queue.put_nowait(t)
    done: Counter = Counter()
    start = time.monotonic()
    aborted = False

    async def worker() -> None:
        nonlocal aborted
        while not crawler.breaker.tripped:
            try:
                target = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                record = await crawler.crawl_product(target)
            except CrawlAborted:
                aborted = True
                return
            writer.write(record)
            done[record["crawl_status"]] += 1
            n = sum(done.values())
            if progress_every and n % progress_every == 0:
                elapsed = time.monotonic() - start
                logger.info("%d / %d products in %.0f s (%s)", n, len(targets), elapsed, dict(done))

    await asyncio.gather(*(worker() for _ in range(max(1, concurrency))))
    aborted = aborted or crawler.breaker.tripped
    if aborted:
        logger.error("Stopped: more than %d of the last %d answers were blocks or 429s",
                     crawler.breaker.max_bad, crawler.breaker.window.maxlen)
    return {"products_done": dict(done), "aborted": aborted, "crawl_s": round(time.monotonic() - start, 2)}
