"""
Tests for the product name crawler (decision log [1.10]).

No request leaves the machine: integration tests run a fake site on
127.0.0.1 and map https://www.glamira.<tld>/... onto it after the host check.
Product data are made up.
    python -m unittest discover -s tests -v
"""

import asyncio
import csv
import importlib.util
import json
import sys
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock
from urllib.parse import urlsplit

from aiohttp import web

from gcp_data_collection import product_names as pn
from gcp_data_collection.product_names import (
    BLOCKED, CSV_COLUMNS, HTTP_ERROR, INVALID_ID, NETWORK_ERROR, NO_STORE_URL, NOT_FOUND, OK, PARSE_ERROR,
    RATE_LIMITED, REDIRECT, SERVER_ERROR, SOURCE_CART, SOURCE_EVENTS, TOO_LARGE,
    CheckpointWriter, CircuitBreaker, Crawler, RateLimiter, Target,
    build_plan, classify_response, crawl_hosts, endpoint_url, extract_fields, is_allowed_host,
    load_checkpoint, new_session, parse_retry_after, robots_allows, robots_policy, run_crawl,
    sample_group, select_sample, write_csv,
)

UK, IE, DE, AT, COM = "www.glamira.co.uk", "www.glamira.ie", "www.glamira.de", "www.glamira.at", "www.glamira.com"
JSON = "application/json"
CHALLENGE = (b'<html><head><meta http-equiv="refresh" content="5; URL=\'/x?bm-verify=AAQ\'"></head>'
             b'<img id="akam-logo" src="/_sec/akamai-logo.svg"></html>')
ROBOTS_OK = b"User-agent: *\nDisallow: /checkout/\n\nUser-agent: *\nAllow: /productcustomizer/reactdata/\n"
ROBOTS_DENY = b"User-agent: *\nDisallow: /productcustomizer/\n"


def product(pid, name="Ring Alpha", **extra):
    data = {"product_id": int(pid), "name": name, "sku": f"SKU-{pid}", "product_type": "ring",
            "type_id": "simple", "category_name": "Rings", "collection": "alpha", "gender": False,
            "store_code": "glgb", "price": "100.000000", "gpt_description": "LONG TEXT NOT KEPT",
            "media_image": [{"url": "https://cdn.example/x.jpg"}]}
    data.update(extra)
    return json.dumps(data).encode()


NOT_FOUND_BODY = b'{"error":"Product not found"}'


def path(pid):
    return f"/productcustomizer/reactdata/index/id/{pid}/"


# =========================
# Pure functions
# =========================

class HostTests(unittest.TestCase):
    def test_allowed_hosts(self):
        for h in [UK, IE, DE, AT, "www.glamira.com.tr"]:
            self.assertTrue(is_allowed_host(h), h)
        for h in [COM, "stage.glamira.de", "test.glamira.de", "www.ring-paare.de", "evil.example",
                  "www.glamira.de.evil.example", None, ""]:
            self.assertFalse(is_allowed_host(h), repr(h))

    def test_endpoint_url(self):
        self.assertEqual(endpoint_url(UK, "101"), f"https://{UK}{path(101)}")
        for host, pid in [(COM, "1"), ("www.ring-paare.de", "1"), (UK, "1/../../admin"), (UK, "abc")]:
            with self.assertRaises(ValueError):
                endpoint_url(host, pid)

    def test_crawl_hosts_order(self):
        self.assertEqual(crawl_hosts([DE, UK, COM, AT, DE, "stage.glamira.de"]), (UK, IE, DE, AT))
        self.assertEqual(crawl_hosts([]), (UK, IE))


def _read_csv(path):
    with Path(path).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


class PlanTests(unittest.TestCase):
    def test_plan(self):
        plan = {t.product_id: t for t in build_plan(
            [("101", [DE, UK]), ("202", []), ("303", [COM]), ("404", [AT])], extra_ids=["909", "101"])}
        self.assertEqual(plan["101"], Target("101", (UK, IE, DE), SOURCE_EVENTS, (DE, UK)))
        self.assertEqual(plan["202"].hosts, ())                       # no store URL: no request
        self.assertEqual(plan["303"].hosts, (UK, IE))                 # .com only: English stores
        self.assertEqual(plan["909"], Target("909", (UK, IE), SOURCE_CART))
        self.assertEqual(list(plan), ["101", "202", "303", "404", "909"])

    def test_sample_groups_and_seed(self):
        plan = build_plan([(str(100 + i), [UK] if i % 3 == 0 else ([AT] if i % 3 == 1 else []))
                           for i in range(60)], extra_ids=[str(900 + i) for i in range(10)])
        self.assertEqual({sample_group(t) for t in plan}, {"english_store", "other_store", "no_store_url", "cart"})
        sample = select_sample(plan, 20, seed=1)
        self.assertEqual(len(sample), 20)
        self.assertEqual({sample_group(t) for t in sample}, {"english_store", "other_store", "no_store_url", "cart"})
        self.assertEqual(sample, select_sample(plan, 20, seed=1))
        self.assertNotEqual(sample, select_sample(plan, 20, seed=2))


class ClassifyTests(unittest.TestCase):
    def test_ok_keeps_only_whitelisted_fields(self):
        res = classify_response(200, "application/json; charset=utf-8", product("101"), "101")
        self.assertEqual(res.kind, OK)
        self.assertEqual(set(res.fields), set(pn.PRODUCT_FIELDS))
        self.assertEqual(res.fields["product_name"], "Ring Alpha")
        self.assertIsNone(res.fields["gender"])
        self.assertNotIn("LONG TEXT", json.dumps(res.fields))

    def test_kinds(self):
        cases = [
            ((404, JSON, NOT_FOUND_BODY), NOT_FOUND),
            ((404, "text/html", b"<html>404</html>"), HTTP_ERROR),
            ((404, JSON, b'{"error":"Something else"}'), HTTP_ERROR),
            ((200, "text/html", CHALLENGE), BLOCKED),
            ((200, "text/html", b"<html>a page</html>"), BLOCKED),
            ((200, JSON, CHALLENGE), BLOCKED),
            ((403, "text/html", b"denied"), BLOCKED),
            ((429, "text/html", b""), RATE_LIMITED),
            ((301, "text/html", b""), REDIRECT),
            ((503, "text/html", b""), SERVER_ERROR),
            ((400, JSON, b"{}"), HTTP_ERROR),
            ((200, JSON, b"{not json"), PARSE_ERROR),
            ((200, JSON, product("999")), PARSE_ERROR),          # another product than asked
            ((200, JSON, product("101", name="  ")), PARSE_ERROR),
            ((200, JSON, b"[1, 2]"), PARSE_ERROR),
        ]
        for (status, ctype, body), kind in cases:
            self.assertEqual(classify_response(status, ctype, body, "101").kind, kind, (status, ctype, body[:30]))

    def test_extract_fields(self):
        f = extract_fields(json.loads(product("101", name="N" * 900, gender="women", sku=12)), "101")
        self.assertEqual(len(f["product_name"]), pn.MAX_TEXT)
        self.assertEqual(f["gender"], "women")
        self.assertEqual(f["sku"], "12")

    def test_retry_after(self):
        now = datetime(2026, 12, 5, 12, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(parse_retry_after("120"), 120.0)
        self.assertEqual(parse_retry_after("Sat, 05 Dec 2026 12:01:30 GMT", now=now), 90.0)
        self.assertEqual(parse_retry_after("Sat, 05 Dec 2026 11:00:00 GMT", now=now), 0.0)
        for v in [None, "", "soon"]:
            self.assertIsNone(parse_retry_after(v))
        self.assertEqual(classify_response(429, "", b"", "1", retry_after="30").retry_after, 30.0)


class RobotsTests(unittest.TestCase):
    URL = endpoint_url(UK, "101")

    def test_policies(self):
        self.assertTrue(robots_allows(robots_policy(200, "text/plain", ROBOTS_OK), self.URL))
        self.assertTrue(robots_allows(robots_policy(200, "text/plain", b"\xef\xbb\xbf" + ROBOTS_OK), self.URL))
        self.assertFalse(robots_allows(robots_policy(200, "text/plain", ROBOTS_DENY), self.URL))
        self.assertTrue(robots_allows(robots_policy(404, "text/html", b""), self.URL))
        for status, ctype, body in [(503, "text/html", b""), (429, "", b""), (None, "", b""),
                                    (200, "text/html", CHALLENGE), (200, "text/html", b"<html>")]:
            self.assertFalse(robots_allows(robots_policy(status, ctype, body), self.URL), status)
        self.assertFalse(robots_allows(None, self.URL))


class RateLimiterTests(unittest.IsolatedAsyncioTestCase):
    async def test_pace_and_pause(self):
        sleeps, now = [], [10.0]

        async def fake_sleep(d):   # time moves only when someone sleeps
            sleeps.append(d)
            now[0] += d

        limiter = RateLimiter(2.0, clock=lambda: now[0], sleep=fake_sleep)
        for _ in range(5):
            await limiter.acquire()
        self.assertEqual(sleeps, [0.5] * 4)
        self.assertEqual(now[0], 12.0)
        limiter.pause(120)
        await limiter.acquire()
        self.assertEqual(sleeps[-1], 120.0)

    async def test_pause_holds_back_requests_already_waiting(self):
        now = [0.0]
        started = []

        async def fake_sleep(d):
            await asyncio.sleep(0)
            now[0] += d

        limiter = RateLimiter(1.0, clock=lambda: now[0], sleep=fake_sleep)
        await limiter.acquire()                       # t = 0

        async def request(name):
            await limiter.acquire()
            started.append((name, now[0]))

        waiting = [asyncio.create_task(request(i)) for i in range(3)]
        await asyncio.sleep(0)                        # all three are now waiting
        limiter.pause(100)                            # a 429 arrives
        await asyncio.gather(*waiting)
        self.assertTrue(all(t >= 100 for _, t in started), started)

    def test_rate_must_be_positive(self):
        with self.assertRaises(ValueError):
            RateLimiter(0)


class SessionTests(unittest.IsolatedAsyncioTestCase):
    async def test_session_keeps_no_cookies_and_ignores_proxy_env(self):
        # (the fake site runs on an IP address, where aiohttp's normal jar ignores cookies anyway)
        import aiohttp

        async with new_session(3) as session:
            self.assertIsInstance(session.cookie_jar, aiohttp.DummyCookieJar)
            self.assertFalse(session.trust_env)
            self.assertEqual(session.connector.limit, 3)


class BreakerTests(unittest.TestCase):
    def test_trips_above_threshold(self):
        b = CircuitBreaker(window=100, max_bad=10)
        for kind in [BLOCKED] * 5 + [RATE_LIMITED] * 5 + [OK] * 50 + [NOT_FOUND, SERVER_ERROR]:
            b.record(kind)
        self.assertFalse(b.tripped)
        b.record(BLOCKED)
        self.assertTrue(b.tripped)

    def test_old_answers_leave_the_window(self):
        b = CircuitBreaker(window=20, max_bad=3)
        for kind in [BLOCKED] * 3 + [OK] * 20 + [BLOCKED] * 3:
            b.record(kind)
        self.assertFalse(b.tripped)


class CheckpointTests(unittest.TestCase):
    def test_last_record_wins_and_broken_line_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "c.jsonl"
            w = CheckpointWriter(p)
            w.write({"product_id": "1", "crawl_status": BLOCKED, "secret": "x"})
            w.write({"product_id": "1", "crawl_status": OK})
            w.close()
            with p.open("a", encoding="utf-8") as f:
                f.write('{"product_id": "2", "crawl_st')
            records = load_checkpoint(p)
            self.assertEqual(list(records), ["1"])
            self.assertEqual(records["1"]["crawl_status"], OK)
            self.assertNotIn("secret", p.read_text(encoding="utf-8"))

    def test_csv_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "n.csv"
            write_csv([{"product_id": "1", "product_name": "=HYPERLINK(1)", "extra": "x", "crawl_status": OK}], p)
            rows = _read_csv(p)
        self.assertEqual(tuple(rows[0]), CSV_COLUMNS)
        self.assertEqual(rows[0]["product_name"], "=HYPERLINK(1)")  # kept as is, see Data Dictionary


# =========================
# Fake site on 127.0.0.1
# =========================

class FakeSite:
    """Answers /<host>/<path>; responses per (host, path) are used in order, the last one repeats."""

    def __init__(self):
        self.routes = {}
        self.requests = []   # (host, path_qs, headers)

    def set(self, host, path_, *responses):
        self.routes[(host, path_)] = list(responses)

    async def handle(self, request):
        host = request.match_info["host"]
        path_ = "/" + request.match_info["tail"]
        self.requests.append((host, request.path_qs[len(host) + 1:], dict(request.headers)))
        spec = self.routes.get((host, path_))
        if spec is None:
            if path_ == "/robots.txt":
                spec = [(200, "text/plain", ROBOTS_OK, {})]
            else:
                spec = [(404, JSON, NOT_FOUND_BODY, {})]
        status, ctype, body, headers = spec.pop(0) if len(spec) > 1 else spec[0]
        return web.Response(status=status, body=body, headers={"Content-Type": ctype, **headers})

    def start(self):
        ready = threading.Event()
        self.loop = asyncio.new_event_loop()

        def serve():
            asyncio.set_event_loop(self.loop)
            app = web.Application()
            app.router.add_route("GET", "/{host}/{tail:.*}", self.handle)
            self.runner = web.AppRunner(app, access_log=None)
            self.loop.run_until_complete(self.runner.setup())
            site = web.TCPSite(self.runner, "127.0.0.1", 0)
            self.loop.run_until_complete(site.start())
            self.port = self.runner.addresses[0][1]
            ready.set()
            self.loop.run_forever()

        self.thread = threading.Thread(target=serve, daemon=True)
        self.thread.start()
        ready.wait(5)

    def stop(self):
        asyncio.run_coroutine_threadsafe(self.runner.cleanup(), self.loop).result(5)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(5)
        self.loop.close()

    def url_map(self, url):
        p = urlsplit(url)
        return f"http://127.0.0.1:{self.port}/{p.hostname}{p.path}" + (f"?{p.query}" if p.query else "")

    def product_requests(self):
        return [(h, p) for h, p, _ in self.requests if p != "/robots.txt"]


class SiteTestCase(unittest.TestCase):
    def setUp(self):
        self.site = FakeSite()
        self.site.start()
        self.sleeps = []
        self.now = [0.0]
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.site.stop()
        self.tmp.cleanup()

    def crawl(self, targets, max_bad=10, **crawler_kw):
        """Run run_crawl against the fake site; returns (records by id, crawler, result)."""
        checkpoint = Path(self.tmp.name) / "c.jsonl"
        crawler_kw.setdefault("url_map", self.site.url_map)

        async def fake_sleep(d):   # no real waiting: the fake clock moves instead
            self.sleeps.append(d)
            self.now[0] += d
            await asyncio.sleep(0)

        async def go():
            async with new_session(4) as session:
                crawler = Crawler(session, RateLimiter(1000, clock=lambda: self.now[0], sleep=fake_sleep),
                                  CircuitBreaker(window=100, max_bad=max_bad), sleep=fake_sleep, **crawler_kw)
                await crawler.load_robots(h for t in targets for h in t.hosts)
                writer = CheckpointWriter(checkpoint)
                try:
                    result = await run_crawl(targets, crawler, writer, concurrency=4)
                finally:
                    writer.close()
                return crawler, result

        crawler, result = asyncio.run(go())
        return load_checkpoint(checkpoint), crawler, result


class CrawlTests(SiteTestCase):
    def test_ok_on_first_english_store(self):
        self.site.set(UK, path(101), (200, JSON, product("101"), {"Set-Cookie": "bm_sz=abc; Path=/"}))
        self.site.set(UK, path(102), (200, JSON, product("102", name="Ring Beta"), {}))
        records, crawler, _ = self.crawl(build_plan([("101", [DE]), ("102", [DE])]))
        r = records["101"]
        self.assertEqual((r["crawl_status"], r["store_host"], r["stores_tried"], r["attempts"]), (OK, UK, 1, 1))
        self.assertEqual(r["product_name"], "Ring Alpha")
        self.assertEqual(r["http_status"], 200)
        self.assertEqual(sorted(self.site.product_requests()), [(UK, path(101)), (UK, path(102))])
        for _, _, headers in self.site.requests:
            self.assertEqual(headers["User-Agent"], pn.USER_AGENT)
            self.assertNotIn("Cookie", headers)                 # bot-manager cookie not sent back
        self.assertEqual(crawler.stats.robots, {UK: "allowed", IE: "allowed", DE: "allowed"})

    def test_not_found_moves_to_next_store(self):
        self.site.set(DE, path(101), (200, JSON, product("101", name="Ring Alpha DE"), {}))
        records, _, _ = self.crawl(build_plan([("101", [DE])]))
        r = records["101"]
        self.assertEqual((r["crawl_status"], r["store_host"], r["stores_tried"]), (OK, DE, 3))
        self.assertEqual(self.site.product_requests(), [(UK, path(101)), (IE, path(101)), (DE, path(101))])

    def test_not_found_everywhere(self):
        records, _, _ = self.crawl(build_plan([], extra_ids=["909"]))
        r = records["909"]
        self.assertEqual((r["crawl_status"], r["store_host"], r["stores_tried"], r["source"]),
                         (NOT_FOUND, None, 2, SOURCE_CART))

    def test_blocked_does_not_move_to_next_store(self):
        self.site.set(UK, path(101), (200, "text/html", CHALLENGE, {}))
        records, _, _ = self.crawl(build_plan([("101", [DE])]))
        self.assertEqual(records["101"]["crawl_status"], BLOCKED)
        self.assertEqual(self.site.product_requests(), [(UK, path(101))])

    def test_429_waits_retry_after_then_retries(self):
        self.site.set(UK, path(101), (429, "text/html", b"", {"Retry-After": "120"}), (200, JSON, product("101"), {}))
        records, _, _ = self.crawl(build_plan([("101", [UK])]))
        r = records["101"]
        self.assertEqual((r["crawl_status"], r["attempts"]), (OK, 2))
        self.assertGreaterEqual(max(self.sleeps), 120)

    def test_429_with_too_long_retry_after_gives_up(self):
        self.site.set(UK, path(101), (429, "text/html", b"", {"Retry-After": "3600"}))
        records, _, _ = self.crawl(build_plan([("101", [UK])]))
        self.assertEqual((records["101"]["crawl_status"], records["101"]["attempts"]), (RATE_LIMITED, 1))
        self.assertLess(max(self.sleeps, default=0), 3600)

    def test_server_errors_back_off_then_stop(self):
        self.site.set(UK, path(101), (503, "text/html", b"busy", {}))
        records, _, _ = self.crawl(build_plan([("101", [DE])]))
        r = records["101"]
        self.assertEqual((r["crawl_status"], r["attempts"], r["http_status"]), (SERVER_ERROR, 3, 503))
        self.assertIn(2.0, self.sleeps)
        self.assertIn(4.0, self.sleeps)
        self.assertEqual(self.site.product_requests(), [(UK, path(101))] * 3)   # no other store

    def test_redirect_is_not_followed(self):
        self.site.set(UK, path(101), (302, "text/html", b"", {"Location": "http://127.0.0.1:9/steal"}))
        records, _, _ = self.crawl(build_plan([("101", [UK])]))
        self.assertEqual(records["101"]["crawl_status"], REDIRECT)
        self.assertEqual([h for h, _, _ in self.site.requests if h not in (UK, IE)], [])
        self.assertEqual(self.site.product_requests(), [(UK, path(101))])

    def test_too_large_response(self):
        self.site.set(UK, path(101), (200, JSON, b"[" + b"1," * 1_500_000 + b"1]", {}))
        records, _, _ = self.crawl(build_plan([("101", [UK])]), max_bytes=2_000_000)
        self.assertEqual(records["101"]["crawl_status"], TOO_LARGE)

    def test_network_error(self):
        def url_map(url):  # robots.txt from the fake site, the product endpoint unreachable
            return self.site.url_map(url) if url.endswith("/robots.txt") else "http://127.0.0.1:9/unreachable"

        records, _, _ = self.crawl(build_plan([("101", [UK])]), url_map=url_map, max_attempts=2)
        self.assertEqual((records["101"]["crawl_status"], records["101"]["attempts"]), (NETWORK_ERROR, 2))

    def test_robots_disallow_skips_host(self):
        self.site.set(UK, "/robots.txt", (200, "text/plain", ROBOTS_DENY, {}))
        self.site.set(IE, path(101), (200, JSON, product("101"), {}))
        records, crawler, _ = self.crawl(build_plan([("101", [UK])]))
        self.assertEqual((records["101"]["crawl_status"], records["101"]["store_host"]), (OK, IE))
        self.assertEqual(self.site.product_requests(), [(IE, path(101))])
        self.assertEqual(crawler.stats.robots[UK], "disallowed")

    def test_no_store_url_and_invalid_id_make_no_request(self):
        targets = build_plan([("202", [])]) + [Target("abc", (UK,), SOURCE_EVENTS, (UK,))]
        records, _, _ = self.crawl(targets)
        self.assertEqual(records["202"]["crawl_status"], NO_STORE_URL)
        self.assertEqual(records["abc"]["crawl_status"], INVALID_ID)
        self.assertEqual(self.site.product_requests(), [])

    def test_refuses_hosts_outside_the_allowlist(self):
        async def go():
            async with new_session(1) as session:
                crawler = Crawler(session, RateLimiter(1000), CircuitBreaker(), url_map=self.site.url_map)
                for host in ["www.ring-paare.de", "evil.example", COM]:
                    with self.assertRaises(ValueError):
                        await crawler.fetch(host, "101")
                for url in ["http://www.glamira.co.uk/robots.txt", "https://www.glamira.co.uk:8443/robots.txt",
                            "https://user@www.glamira.co.uk/robots.txt"]:
                    with self.assertRaises(ValueError):
                        await crawler._get(url, "text/plain")

        asyncio.run(go())
        self.assertEqual(self.site.requests, [])

    def test_breaker_stops_the_run(self):
        targets = build_plan([(str(100 + i), [UK]) for i in range(40)])
        for t in targets:
            self.site.set(UK, path(t.product_id), (200, "text/html", CHALLENGE, {}))
        records, crawler, result = self.crawl(targets, max_bad=5)
        self.assertTrue(result["aborted"])
        self.assertTrue(crawler.breaker.tripped)
        self.assertLessEqual(len(self.site.product_requests()), 6 + 4)   # threshold + requests already in flight
        self.assertLess(len(records), 40)

    def test_no_request_after_breaker_trips_during_wait(self):
        breaker = CircuitBreaker(window=10, max_bad=0)
        now = [0.0]

        async def sleep_then_trip(d):   # another worker is blocked while this one waits for its turn
            now[0] += d
            breaker.record(BLOCKED)

        async def go():
            async with new_session(1) as session:
                limiter = RateLimiter(1.0, clock=lambda: now[0], sleep=sleep_then_trip)
                limiter.pause(1)
                crawler = Crawler(session, limiter, breaker, url_map=self.site.url_map)
                with self.assertRaises(pn.CrawlAborted):
                    await crawler._get(endpoint_url(UK, "101"), JSON)

        asyncio.run(go())
        self.assertEqual(self.site.requests, [])

    def test_resume_skips_done_and_retries_the_rest(self):
        self.site.set(UK, path(101), (200, JSON, product("101"), {}))
        self.site.set(UK, path(102), (200, "text/html", CHALLENGE, {}), (200, JSON, product("102"), {}))
        plan = build_plan([("101", [UK]), ("102", [UK])])
        records, _, _ = self.crawl(plan)
        self.assertEqual({k: r["crawl_status"] for k, r in records.items()}, {"101": OK, "102": BLOCKED})
        todo = [t for t in plan if records[t.product_id]["crawl_status"] not in pn.DONE_STATUSES]
        self.assertEqual([t.product_id for t in todo], ["102"])
        records, _, _ = self.crawl(todo)
        self.assertEqual({k: r["crawl_status"] for k, r in records.items()}, {"101": OK, "102": OK})
        self.assertEqual(self.site.product_requests().count((UK, path(101))), 1)


class CliTests(SiteTestCase):
    """scripts/10_crawl_product_names.py end to end, pointed at the fake site."""

    def load_script(self):
        script = Path(__file__).resolve().parent.parent / "scripts" / "10_crawl_product_names.py"
        spec = importlib.util.spec_from_file_location("crawl_script_under_test", script)
        module = importlib.util.module_from_spec(spec)
        with mock.patch("logging.basicConfig"):   # keep test runs out of logs/
            spec.loader.exec_module(module)
        return module

    def test_cli_outputs(self):
        tmp = Path(self.tmp.name)
        (tmp / "urls.csv").write_text(
            "product_id,url,url_events,events,hosts\n"
            f"101,https://{DE}/a.html,5,5,{DE}\n"
            "202,,0,3,\n"
            f"303,https://{AT}/c.html,1,1,{AT}|{COM}\n", encoding="utf-8")
        (tmp / "cart.csv").write_text("product_id,lines\n909,12\n", encoding="utf-8")
        self.site.set(UK, path(101), (200, JSON, product("101"), {}))
        self.site.set(AT, path(303), (200, JSON, product("303", name="Ring Gamma"), {}))
        self.site.set(UK, path(909), (200, JSON, product("909", name="Free Pendant"), {}))

        module = self.load_script()
        site = self.site

        class LocalCrawler(module.Crawler):
            def __init__(self, *a, **kw):
                super().__init__(*a, url_map=site.url_map, **kw)

        argv = ["10_crawl_product_names.py", "--input", str(tmp / "urls.csv"), "--extra-ids", str(tmp / "cart.csv"),
                "--rate", "200", "--output-dir", str(tmp / "out")]
        with mock.patch.object(module, "Crawler", LocalCrawler), mock.patch.object(sys, "argv", argv):
            self.assertEqual(module.run(), 0)

        rows = _read_csv(tmp / "out" / "product_names_full.csv")
        run = json.loads((tmp / "out" / "product_names_full_run.json").read_text(encoding="utf-8"))
        self.assertEqual(tuple(rows[0]), CSV_COLUMNS)
        by_id = {r["product_id"]: r for r in rows}
        self.assertEqual(sorted(by_id), ["101", "202", "303", "909"])
        self.assertEqual((by_id["303"]["crawl_status"], by_id["303"]["store_host"]), (OK, AT))
        self.assertEqual((by_id["909"]["product_name"], by_id["909"]["source"]), ("Free Pendant", SOURCE_CART))
        self.assertEqual(by_id["202"]["crawl_status"], NO_STORE_URL)
        self.assertEqual(run["products_by_status"], {OK: 3, NO_STORE_URL: 1})
        self.assertEqual(run["products_by_group"], {"other_store": 2, "no_store_url": 1, "cart": 1})
        self.assertFalse(run["aborted"])
        self.assertNotIn(COM, {h for h, _, _ in self.site.requests})
        text = (tmp / "out" / "product_names_full.csv").read_text(encoding="utf-8") + json.dumps(run)
        for not_kept in ["LONG TEXT NOT KEPT", "100.000000", "cdn.example"]:
            self.assertNotIn(not_kept, text)

        # second run: everything done, nothing asked again
        before = len(self.site.requests)
        with mock.patch.object(module, "Crawler", LocalCrawler), mock.patch.object(sys, "argv", argv):
            self.assertEqual(module.run(), 0)
        self.assertEqual(len(self.site.product_requests()), len([r for r in self.site.requests[:before]
                                                                  if r[1] != "/robots.txt"]))


if __name__ == "__main__":
    unittest.main()
