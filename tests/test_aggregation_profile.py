"""
Tests for the aggregation profiling queries (decision log [1.7d], 1.7d-2).

Unit tests check the pipelines and summaries without MongoDB:
    python -m unittest discover -s tests -v

MongoTests run every query on a real MongoDB with synthetic documents. They
are skipped unless GLAMIRA_TEST_MONGO_URI points to a throwaway server, e.g. a
local mongod started only for the test:
    GLAMIRA_TEST_MONGO_URI=mongodb://127.0.0.1:27099 python -m unittest discover -s tests -v
"""

import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path

from pymongo.errors import OperationFailure

from gcp_data_collection.aggregation_profile import (
    DEFAULT_TYPE_FIELDS,
    MISSING_GROUP,
    PRODUCT_EVENTS,
    RECOMMEND_CLICKED_EVENT,
    Query,
    build_queries,
    distinct_count_pipeline,
    epoch_readings,
    nested_types_pipeline,
    run_query,
    select_queries,
    summarize_distinct,
    summarize_events,
    summarize_types,
    type_fields_from_run_summary,
    write_report,
)

EMAIL = "jane.doe@example.com"
IP_A = "203.0.113.42"
IP_B = "198.51.100.7"
DEVICE = "device-secret-123"
USER = "user-secret-9"


class FakeCollection:
    """Returns canned rows and records the pipelines it was given."""

    def __init__(self, rows=None, error=None):
        self.rows = rows or []
        self.error = error
        self.pipelines = []

    def aggregate(self, pipeline, allowDiskUse=False):
        self.pipelines.append((pipeline, allowDiskUse))
        if self.error:
            raise self.error
        return iter(self.rows)


class PipelineTests(unittest.TestCase):
    def test_product_events_match_project_task(self):
        self.assertEqual(len(PRODUCT_EVENTS), 6)
        self.assertNotIn(RECOMMEND_CLICKED_EVENT, PRODUCT_EVENTS)
        queries = {q.name: q for q in build_queries()}
        match6 = queries["distinct_product_id_6_events"].pipeline[0]["$match"]
        self.assertEqual(match6["collection"]["$in"], list(PRODUCT_EVENTS))
        match7 = queries["distinct_product_key_7_events"].pipeline[0]["$match"]
        self.assertEqual(set(match7["collection"]["$in"]), {*PRODUCT_EVENTS, RECOMMEND_CLICKED_EVENT})

    def test_distinct_pipeline_returns_no_values(self):
        pipeline = distinct_count_pipeline("$ip")
        self.assertEqual(pipeline[-1], {"$project": {"_id": 0}})
        self.assertIsNone(pipeline[-2]["$group"]["_id"])

    def test_nested_types_unwinds_every_parent(self):
        unwinds = [s["$unwind"] for s in nested_types_pipeline("cart_products.option.option_id") if "$unwind" in s]
        self.assertEqual(unwinds, ["$cart_products", "$cart_products.option"])
        unwinds = [s["$unwind"] for s in nested_types_pipeline("tags[]") if "$unwind" in s]
        self.assertEqual(unwinds, ["$tags"])

    def test_top_level_fields_share_one_query(self):
        names = [q.name for q in build_queries(DEFAULT_TYPE_FIELDS)]
        self.assertEqual(names.count("types_top_level"), 1)
        self.assertIn("types_cart_products.option", names)
        self.assertEqual(len(names), 8 + 2)

    def test_select_queries_rejects_unknown_names(self):
        queries = build_queries()
        self.assertEqual([q.name for q in select_queries(queries, ["distinct_ip"])], ["distinct_ip"])
        with self.assertRaises(ValueError):
            select_queries(queries, ["distinct_email"])

    def test_type_fields_from_run_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "run.json"
            path.write_text(json.dumps({"mixed_type_fields": ["order_id", "price"]}))
            self.assertEqual(type_fields_from_run_summary(path), ["order_id", "price"])


class SummaryTests(unittest.TestCase):
    def test_epoch_readings_show_both_units(self):
        readings = epoch_readings(1_591_000_000)
        self.assertEqual(readings["as_utc_if_seconds"], "2020-06-01T08:26:40+00:00")
        self.assertTrue(readings["as_utc_if_milliseconds"].startswith("1970-01-19"))
        self.assertIsNone(epoch_readings(10**20)["as_utc_if_seconds"])
        self.assertEqual(epoch_readings("1591000000"), {})
        self.assertEqual(epoch_readings(True), {})

    def test_summarize_events(self):
        rows = [
            {"_id": None, "docs": 1, "time_stamp_min": 5, "time_stamp_max": 5, "time_stamp_not_number": 0},
            {"_id": "a", "docs": 3, "time_stamp_min": 1, "time_stamp_max": 9, "time_stamp_not_number": 1},
        ]
        out = summarize_events(rows)
        self.assertEqual(out["total_docs"], 4)
        self.assertEqual((out["time_stamp_min"], out["time_stamp_max"]), (1, 9))
        self.assertEqual(out["time_stamp_not_number"], 1)
        self.assertEqual(out["by_collection"][0]["collection"], MISSING_GROUP)

    def test_summarize_distinct_without_rows_gives_zeros(self):
        out = summarize_distinct([])
        self.assertEqual(out["distinct_values"], 0)
        self.assertIsNone(out["max_docs_per_value"])

    def test_summarize_distinct_drops_unknown_keys(self):
        out = summarize_distinct([{"distinct_values": 2, "_id": IP_A, "value": IP_A}])
        self.assertNotIn(IP_A, json.dumps(out))

    def test_summarize_types_flags_mixed_fields(self):
        rows = [
            {"_id": {"collection": "a", "field": "order_id", "type": "int"}, "count": 2},
            {"_id": {"collection": "b", "field": "order_id", "type": "string"}, "count": 1},
            {"_id": {"collection": "b", "field": "utm_source", "type": "missing"}, "count": 5},
            {"_id": {"collection": "b", "field": "utm_source", "type": "bool"}, "count": 1},
            {"_id": {"field": "utm_source", "type": "null"}, "count": 1},
        ]
        out = summarize_types(rows)
        self.assertEqual(out["mixed_fields"], ["order_id"])
        self.assertEqual(out["overall"]["utm_source"], {"missing": 5, "bool": 1, "null": 1})
        self.assertEqual(out["rows"][-1]["collection"], MISSING_GROUP)


class RunTests(unittest.TestCase):
    def test_sample_stage_comes_first_and_disk_use_is_allowed(self):
        coll = FakeCollection(rows=[{"distinct_values": 1}])
        query = Query("q", "d", distinct_count_pipeline("$ip"), summarize_distinct)
        entry = run_query(coll, query, sample=1000)
        pipeline, allow_disk = coll.pipelines[0]
        self.assertEqual(pipeline[0], {"$sample": {"size": 1000}})
        self.assertTrue(allow_disk)
        self.assertEqual(entry["status"], "ok")
        self.assertEqual(entry["result"]["distinct_values"], 1)

    def test_failed_query_is_recorded_not_raised(self):
        coll = FakeCollection(error=OperationFailure("exceeded memory limit"))
        query = Query("q", "d", distinct_count_pipeline("$ip"), summarize_distinct)
        entry = run_query(coll, query)
        self.assertEqual(entry["status"], "error")
        self.assertIn("OperationFailure", entry["error"])
        self.assertNotIn("result", entry)


DOCS = [
    {"collection": "view_product_detail", "ip": IP_A, "device_id": DEVICE, "user_id_db": "",
     "email_address": EMAIL, "product_id": "100", "time_stamp": 1_591_000_000,
     "option": [{"option_id": "1"}], "utm_source": False, "order_id": 1},
    {"collection": "view_product_detail", "ip": IP_A, "device_id": DEVICE, "user_id_db": USER,
     "product_id": "100", "time_stamp": 1_591_000_100, "option": {"alloy": "gold"},
     "utm_source": "google", "order_id": "A-1"},
    {"collection": "select_product_option", "ip": IP_B, "device_id": "d2", "user_id_db": "",
     "viewing_product_id": "200", "time_stamp": 1_591_000_200},
    {"collection": RECOMMEND_CLICKED_EVENT, "ip": IP_B, "product_id": "999",
     "viewing_product_id": "300", "time_stamp": 1_591_000_300},
    {"collection": "checkout_success", "ip": None, "time_stamp": "1591000400", "order_id": 2.0,
     "cart_products": [{"product_id": 7, "option": [{"option_id": 1}]}, {"product_id": 8, "option": ""}]},
    {"ip": IP_A, "time_stamp": 1_591_000_500},
]


@unittest.skipUnless(os.environ.get("GLAMIRA_TEST_MONGO_URI"), "set GLAMIRA_TEST_MONGO_URI to run")
class MongoTests(unittest.TestCase):
    """Runs the real pipelines on a throwaway MongoDB. The test database is dropped afterwards."""

    @classmethod
    def setUpClass(cls):
        from pymongo import MongoClient

        cls.client = MongoClient(os.environ["GLAMIRA_TEST_MONGO_URI"], serverSelectionTimeoutMS=3000)
        cls.db_name = f"glamira_test_{uuid.uuid4().hex[:8]}"
        cls.coll = cls.client[cls.db_name]["summary"]
        cls.coll.insert_many([dict(d) for d in DOCS])
        cls.entries = {q.name: run_query(cls.coll, q) for q in build_queries(DEFAULT_TYPE_FIELDS)}

    @classmethod
    def tearDownClass(cls):
        cls.client.drop_database(cls.db_name)
        cls.client.close()

    def result(self, name):
        entry = self.entries[name]
        self.assertEqual(entry["status"], "ok", entry.get("error"))
        return entry["result"]

    def test_events_and_time_stamp(self):
        out = self.result("events_by_collection")
        self.assertEqual(out["total_docs"], len(DOCS))
        self.assertEqual(out["event_types"], 5)
        docs = {r["collection"]: r["docs"] for r in out["by_collection"]}
        self.assertEqual(docs["view_product_detail"], 2)
        self.assertEqual(docs[MISSING_GROUP], 1)
        self.assertEqual((out["time_stamp_min"], out["time_stamp_max"]), (1_591_000_000, 1_591_000_500))
        self.assertEqual(out["time_stamp_not_number"], 1)

    def test_distinct_ip_counts_null_and_frequency(self):
        out = self.result("distinct_ip")
        self.assertEqual(out["distinct_values"], 2)
        self.assertEqual(out["docs_with_value"], 5)
        self.assertEqual(out["docs_null_or_missing"], 1)
        self.assertEqual(out["max_docs_per_value"], 3)

    def test_distinct_user_id_db_counts_empty_strings(self):
        out = self.result("distinct_user_id_db")
        self.assertEqual(out["distinct_values"], 2)
        self.assertEqual(out["docs_empty_string"], 2)
        self.assertEqual(out["docs_null_or_missing"], 3)

    def test_product_ids_follow_step_6_rules(self):
        self.assertEqual(self.result("distinct_product_id_6_events")["distinct_values"], 1)
        self.assertEqual(self.result("distinct_product_key_6_events")["distinct_values"], 2)
        self.assertEqual(self.result("distinct_viewing_product_id_recommend_clicked")["distinct_values"], 1)
        self.assertEqual(self.result("distinct_product_key_7_events")["distinct_values"], 3)

    def test_top_level_types(self):
        out = self.result("types_top_level")
        self.assertEqual(out["overall"]["order_id"], {"int": 1, "string": 1, "double": 1, "missing": 3})
        self.assertEqual(out["overall"]["option"], {"array": 1, "object": 1, "missing": 4})
        self.assertIn("utm_source", out["mixed_fields"])
        self.assertNotIn("recommendation_product_position", out["mixed_fields"])

    def test_nested_types_count_values(self):
        out = self.result("types_cart_products.option")
        self.assertEqual(out["overall"]["cart_products.option"], {"array": 1, "string": 1})
        self.assertEqual(out["rows"][0]["collection"], "checkout_success")

    def test_report_contains_no_personal_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write_report({"queries": list(self.entries.values())}, Path(tmp) / "r.json")
            text = path.read_text(encoding="utf-8")
        for secret in [EMAIL, IP_A, IP_B, DEVICE, USER, "A-1", "google", "gold"]:
            self.assertNotIn(secret, text)


if __name__ == "__main__":
    unittest.main()
