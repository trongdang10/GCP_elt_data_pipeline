"""
Tests for the product id -> URL list (decision log [1.9]).

Unit tests use made-up product ids, paths and click ids only:
    python -m unittest discover -s tests -v

Optional: GLAMIRA_TEST_MONGO_URI=<throwaway MongoDB> runs the aggregation
pipeline itself on fake events (the URL cutting happens inside MongoDB).
"""

import csv
import json
import os
import tempfile
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path

from gcp_data_collection.product_urls import (
    CSV_COLUMNS,
    HOST_INTERNAL,
    HOST_OTHER,
    HOST_STORE,
    PRODUCT_EVENTS,
    RECO_EVENT,
    SOURCE_PRODUCT,
    SOURCE_RECO,
    ProductUrlBuilder,
    UrlGroup,
    check_cart_coverage,
    classify_host,
    clean_product_id,
    normalize_url,
    url_groups_pipeline,
    write_cart_missing_ids,
    write_results,
)

BUILT_AT = datetime(2026, 12, 4, tzinfo=timezone.utc)
CLICK = "TESTCLICKID123"
DE = "https://www.glamira.de"
UK = "https://www.glamira.co.uk"


def _read_csv(path):
    with Path(path).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


class NormalizeUrlTests(unittest.TestCase):
    def test_query_fragment_user_info_and_port_are_removed(self):
        self.assertEqual(
            normalize_url(f" https://user:pw@WWW.Glamira.DE:8443/ring-a.html?alloy=red&fbclid={CLICK}#top "),
            "https://www.glamira.de/ring-a.html",
        )

    def test_empty_path_becomes_slash(self):
        self.assertEqual(normalize_url("https://www.glamira.de"), "https://www.glamira.de/")
        self.assertEqual(normalize_url("https://www.glamira.de?x=1"), "https://www.glamira.de/")

    def test_rejects_non_urls(self):
        for value in [None, "", "   ", 123, True, "glamira.de/ring.html", "javascript:alert(1)",
                      "mailto:someone@example.com", "ftp://www.glamira.de/x", "https://", "https://[::1"]:
            self.assertIsNone(normalize_url(value), repr(value))


class ClassifyHostTests(unittest.TestCase):
    def test_store_hosts(self):
        for host in ["www.glamira.de", "www.glamira.co.uk", "www.glamira.com.tr", "www.glamira.com", "www.glamira.africa"]:
            self.assertEqual(classify_host(host), HOST_STORE, host)

    def test_internal_hosts(self):
        for host in ["stage.glamira.de", "test.glamira.de", "glamira.de", "m.glamira.co.uk"]:
            self.assertEqual(classify_host(host), HOST_INTERNAL, host)

    def test_other_hosts(self):
        for host in [None, "", "www.ring-paare.de", "www.paypal.com", "www.glamira.de.example.com",
                     "glamira.evil.example", "notglamira.de"]:
            self.assertEqual(classify_host(host), HOST_OTHER, repr(host))


class ProductIdTests(unittest.TestCase):
    def test_clean_product_id(self):
        self.assertEqual(clean_product_id(" 101 "), "101")
        self.assertEqual(clean_product_id(101), "101")
        for value in [None, "", "  ", True]:
            self.assertIsNone(clean_product_id(value), repr(value))


class PipelineTests(unittest.TestCase):
    def test_shape(self):
        pipeline = url_groups_pipeline()
        self.assertEqual(pipeline[0]["$match"]["collection"]["$in"], [*PRODUCT_EVENTS, RECO_EVENT])
        self.assertEqual(len(PRODUCT_EVENTS), 6)
        self.assertIn("$group", pipeline[-1])
        self.assertEqual(url_groups_pipeline(500)[0], {"$sample": {"size": 500}})


class BuilderTests(unittest.TestCase):
    GROUPS = [
        UrlGroup(SOURCE_PRODUCT, "101", f"{DE}/ring-a.html", 5, with_query=5, with_click_id=2),
        UrlGroup(SOURCE_PRODUCT, "101", f"{UK}/ring-a.html", 7, with_query=1),
        UrlGroup(SOURCE_PRODUCT, "101", "https://stage.glamira.de/ring-a.html", 3),
        UrlGroup(SOURCE_RECO, "101", f"{UK}/ring-a.html", 2),
        UrlGroup(SOURCE_PRODUCT, "202", "https://www.ring-paare.de/ring-b.html", 4),
        UrlGroup(SOURCE_RECO, "303", f"{DE}/ring-c.html", 1),
        UrlGroup(SOURCE_PRODUCT, "303", None, 2),
        UrlGroup(SOURCE_PRODUCT, None, f"{DE}/ring-x.html", 6),
        UrlGroup(SOURCE_PRODUCT, "", f"{DE}/ring-x.html", 1),
        UrlGroup(SOURCE_PRODUCT, "abc", f"{DE}/ring-d.html", 1),
        # tie: same number of events on two store URLs
        UrlGroup(SOURCE_PRODUCT, "404", f"{UK}/z.html", 3),
        UrlGroup(SOURCE_PRODUCT, "404", f"{DE}/a.html", 3),
    ]

    def build(self, groups=None):
        builder = ProductUrlBuilder()
        for g in groups or self.GROUPS:
            builder.add(g)
        return builder, {d["_id"]: d for d in builder.documents(BUILT_AT)}

    def test_representative_url_and_host_order(self):
        _, docs = self.build()
        p = docs["101"]
        self.assertEqual(p["url"], f"{UK}/ring-a.html")
        self.assertEqual(p["url_events"], 9)
        self.assertEqual(p["hosts"], [{"host": "www.glamira.co.uk", "events": 9}, {"host": "www.glamira.de", "events": 5}])
        self.assertEqual(p["events"], 17)
        self.assertEqual(p["events_by_source"], {SOURCE_PRODUCT: 15, SOURCE_RECO: 2})
        self.assertEqual(p["events_by_host_class"], {HOST_STORE: 14, HOST_INTERNAL: 3, HOST_OTHER: 0})
        self.assertEqual(p["distinct_store_urls"], 2)

    def test_tie_is_deterministic(self):
        _, docs = self.build()
        self.assertEqual(docs["404"]["url"], f"{UK}/z.html")  # alphabetical on the whole URL
        _, reversed_docs = self.build(list(reversed(self.GROUPS)))
        self.assertEqual(reversed_docs, docs)

    def test_products_without_store_url_are_kept(self):
        _, docs = self.build()
        self.assertIsNone(docs["202"]["url"])
        self.assertEqual(docs["202"]["hosts"], [])
        self.assertEqual(docs["303"]["url"], f"{DE}/ring-c.html")

    def test_order_numeric_first(self):
        builder, _ = self.build()
        self.assertEqual([d["_id"] for d in builder.documents(BUILT_AT)], ["101", "202", "303", "404", "abc"])

    def test_stats(self):
        builder, _ = self.build()
        s = builder.stats()
        self.assertEqual(s["events"], {SOURCE_PRODUCT: 35, SOURCE_RECO: 3})
        self.assertEqual(s["events_with_query_string"][SOURCE_PRODUCT], 6)
        self.assertEqual(s["events_with_click_id"][SOURCE_PRODUCT], 2)
        self.assertEqual(s["events_without_product_id"][SOURCE_PRODUCT], 7)
        self.assertEqual(s["events_without_url"][SOURCE_PRODUCT], 2)
        self.assertEqual(s["events_by_host_class"], {HOST_STORE: 22, HOST_INTERNAL: 3, HOST_OTHER: 4})
        self.assertEqual(s["products"], 5)
        self.assertEqual(s["products_with_store_url"], 4)
        self.assertEqual(s["products_without_store_url"], 1)
        self.assertEqual(s["products_with_internal_host_events"], 1)
        self.assertEqual(s["products_non_numeric_id"], 1)
        self.assertEqual(s["products_from_view_all_reco_only"], 0)
        self.assertEqual(s["top_non_store_hosts"],
                         [{"host": "www.ring-paare.de", "events": 4}, {"host": "stage.glamira.de", "events": 3}])

    def test_no_query_string_or_click_id_in_outputs(self):
        builder = ProductUrlBuilder()
        builder.add(UrlGroup(SOURCE_PRODUCT, "101", f"{DE}/ring-a.html?fbclid={CLICK}#x", 1, 1, 1))
        text = json.dumps([builder.documents(BUILT_AT), builder.stats()], default=str)
        self.assertNotIn(CLICK, text)
        self.assertNotIn("?", text)

    def test_csv_and_batches(self):
        builder, _ = self.build()
        docs = builder.documents(BUILT_AT)

        class FakeColl:
            def __init__(self):
                self.batches = []

            def insert_many(self, batch, ordered=True):
                self.batches.append(list(batch))

        coll = FakeColl()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "out" / "p.csv"
            written = write_results(iter(docs), coll, path, batch_size=2)
            with path.open(encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
        self.assertEqual(written, 5)
        self.assertEqual([len(b) for b in coll.batches], [2, 2, 1])
        self.assertEqual(tuple(rows[0].keys()), CSV_COLUMNS)
        self.assertEqual(rows[0]["hosts"], "www.glamira.co.uk|www.glamira.de")
        self.assertEqual(rows[1]["url"], "")
        self.assertEqual(rows[1]["product_id"], "202")


class CartCoverageTests(unittest.TestCase):
    def test_counts(self):
        events = [
            {"cart_products": [{"product_id": 101}, {"product_id": 101}]},
            {"cart_products": [{"product_id": 101}, {"product_id": 999}]},
            {"cart_products": [{"product_id": None}, "not a dict"]},
            {"cart_products": []},
            {},
        ]
        out = check_cart_coverage(iter(events), {"101", "202"})
        self.assertEqual(out["events"], 5)
        self.assertEqual(out["events_without_cart"], 2)
        self.assertEqual(out["lines"], 6)
        self.assertEqual(out["lines_without_product_id"], 2)
        self.assertEqual(out["lines_not_in_product_list"], 1)
        self.assertEqual(out["events_with_unmatched_line"], 2)
        self.assertEqual(out["distinct_cart_products"], 2)
        self.assertEqual(out["distinct_cart_products_not_in_list"], 1)
        self.assertEqual(out["missing_product_ids_top"], ["999"])
        self.assertEqual(out["missing_products"], [{"product_id": "999", "lines": 1}])

    def test_every_missing_id_is_written(self):
        events = [{"cart_products": [{"product_id": 1000 + i}] * (i % 3 + 1)} for i in range(60)]
        out = check_cart_coverage(iter(events), {"1000"}, max_missing_listed=50)
        self.assertEqual(len(out["missing_product_ids_top"]), 50)
        self.assertEqual(len(out["missing_products"]), 59)
        self.assertEqual(out["missing_products"][0]["lines"], 3)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "x" / "cart_missing_product_ids.csv"
            n = write_cart_missing_ids(out["missing_products"], path)
            rows = _read_csv(path)
        self.assertEqual(n, 59)
        self.assertEqual(tuple(rows[0]), ("product_id", "lines"))
        self.assertEqual(sorted(int(r["product_id"]) for r in rows), list(range(1001, 1060)))
        self.assertEqual(sum(int(r["lines"]) for r in rows), out["lines_not_in_product_list"])


@unittest.skipUnless(os.environ.get("GLAMIRA_TEST_MONGO_URI"), "set GLAMIRA_TEST_MONGO_URI to run")
class MongoPipelineTests(unittest.TestCase):
    def setUp(self):
        from pymongo import MongoClient

        self.client = MongoClient(os.environ["GLAMIRA_TEST_MONGO_URI"], serverSelectionTimeoutMS=3000)
        self.db = self.client[os.environ.get("GLAMIRA_TEST_MONGO_DB", f"glamira_test_{uuid.uuid4().hex[:8]}")]

    def tearDown(self):
        for name in self.db.list_collection_names():
            if name.startswith("t_"):
                self.db[name].drop()
        self.client.close()

    def test_pipeline_on_fake_events(self):
        from gcp_data_collection.ip_location import publish_collection
        from gcp_data_collection.product_urls import iter_url_groups

        src = self.db["t_summary"]
        src.insert_many([
            {"collection": "view_product_detail", "product_id": "101",
             "current_url": f"{DE}/ring-a.html?alloy=red&fbclid={CLICK}#top"},
            {"collection": "select_product_option", "product_id": "101", "current_url": f"{DE}/ring-a.html"},
            {"collection": "product_detail_recommendation_visible", "viewing_product_id": "202",
             "current_url": f"{UK}/ring-b.html?gclid={CLICK}"},
            {"collection": "add_to_cart_action", "product_id": "", "viewing_product_id": "303",
             "current_url": f"{UK}/ring-c.html"},
            {"collection": "select_product_option_quality", "product_id": None, "current_url": f"{UK}/x.html"},
            {"collection": RECO_EVENT, "product_id": "999", "viewing_product_id": "101",
             "referrer_url": f"{UK}/ring-a.html?itm_source=reco", "current_url": f"{UK}/other.html"},
            {"collection": "view_product_detail", "product_id": "404", "current_url": 12345},
            {"collection": "view_product_detail", "product_id": "505"},
            {"collection": "view_listing_page", "product_id": "606", "current_url": f"{DE}/list.html"},
        ])
        groups = list(iter_url_groups(src))
        builder = ProductUrlBuilder()
        for g in groups:
            builder.add(g)
        docs = {d["_id"]: d for d in builder.documents(BUILT_AT)}

        self.assertEqual(sorted(docs), ["101", "202", "303", "404", "505"])  # not 606, not 999
        self.assertEqual(docs["101"]["url"], f"{DE}/ring-a.html")
        self.assertEqual(docs["101"]["events_by_source"], {SOURCE_PRODUCT: 2, SOURCE_RECO: 1})
        self.assertEqual(docs["303"]["url"], f"{UK}/ring-c.html")  # empty product_id -> viewing_product_id
        self.assertIsNone(docs["404"]["url"])
        s = builder.stats()
        self.assertEqual(s["events"], {SOURCE_PRODUCT: 7, SOURCE_RECO: 1})
        self.assertEqual(s["events_with_query_string"], {SOURCE_PRODUCT: 2, SOURCE_RECO: 1})
        self.assertEqual(s["events_with_click_id"], {SOURCE_PRODUCT: 2, SOURCE_RECO: 0})
        self.assertEqual(s["events_without_product_id"][SOURCE_PRODUCT], 1)
        self.assertEqual(s["events_without_url"][SOURCE_PRODUCT], 2)
        self.assertNotIn(CLICK, json.dumps([g.__dict__ for g in groups], default=str))

        with tempfile.TemporaryDirectory() as tmp:
            written = write_results(builder.documents(BUILT_AT), self.db["t_build"], Path(tmp) / "p.csv")
        publish_collection(self.db, "t_build", "t_product_urls", expected=5)
        self.assertEqual(written, 5)
        self.assertEqual(self.db["t_product_urls"].find_one({"_id": "202"})["url"], f"{UK}/ring-b.html")


if __name__ == "__main__":
    unittest.main()
