"""
Unit tests for the schema profiler helpers (decision log [1.7d]).

They use plain dicts instead of MongoDB, so they run anywhere:
    python -m unittest discover -s tests -v
"""

import csv
import json
import tempfile
import unittest
from pathlib import Path

from bson import SON, ObjectId
from bson.int64 import Int64

from gcp_data_collection.schema_profiler_helpers import (
    ALL_GROUP,
    MAX_EXAMPLE_ATTEMPTS,
    MISSING_GROUP,
    CSV_COLUMNS,
    SENSITIVE_FIELDS,
    get_type_name,
    iter_field_paths,
    profile_documents,
    sanitize_example,
    write_run_summary,
    write_schema_fields,
    write_schema_profile_csv,
)

EMAIL = "jane.doe@example.com"
IP = "203.0.113.42"
DEVICE = "device-secret-123"
SEARCH = "ring for Jane Doe"

DOCS = [
    {
        "_id": ObjectId(),
        "collection": "view_product_detail",
        "product_id": "100",
        "email_address": EMAIL,
        "ip": IP,
        "device_id": DEVICE,
        "current_url": f"https://www.glamira.de/ring-100.html?email={EMAIL}#top",
        "order_id": 1,
        "option": [{"option_id": "1", "alloy": "gold"}, {"option_id": "2"}],
    },
    {
        "_id": ObjectId(),
        "collection": "view_product_detail",
        "product_id": "101",
        "email_address": None,
        "ip": IP,
        "key_search": SEARCH,
        "order_id": "A-1",
        "new_unreviewed_field": "secret-value",
    },
    {
        "_id": ObjectId(),
        "collection": "checkout_success",
        "cart_products": [
            {"product_id": 7, "option": [{"option_id": 1}, {"option_id": 2}]},
            {"product_id": 8},
        ],
        "order_id": None,
        "tags": ["a", "b"],
    },
    {"_id": ObjectId(), "ip": IP},
]


def by_key(profiler):
    return {(p.collection, p.field): p for p in profiler.profiles()}


class TypeAndPathTests(unittest.TestCase):
    def test_type_names(self):
        self.assertEqual(get_type_name(None), "null")
        self.assertEqual(get_type_name(True), "bool")
        self.assertEqual(get_type_name(3), "int")
        self.assertEqual(get_type_name(3.5), "float")
        self.assertEqual(get_type_name("x"), "string")
        self.assertEqual(get_type_name(ObjectId()), "ObjectId")
        self.assertEqual(get_type_name({}), "object")
        self.assertEqual(get_type_name([]), "array")

    def test_type_names_of_bson_subclasses(self):
        self.assertEqual(get_type_name(Int64(5)), "int")
        self.assertEqual(get_type_name(SON([("a", 1)])), "object")

    def test_scalar_array_items_use_brackets(self):
        paths = list(iter_field_paths({"tags": ["a", "b"]}))
        self.assertEqual(paths, [("tags", ["a", "b"]), ("tags[]", "a"), ("tags[]", "b")])


class CountingTests(unittest.TestCase):
    def setUp(self):
        self.profiler = profile_documents(DOCS)
        self.p = by_key(self.profiler)

    def test_total_docs_has_no_off_by_one(self):
        self.assertEqual(self.profiler.total_docs, 4)
        row = self.p[(ALL_GROUP, "_id")]
        self.assertEqual(row.docs_in_group, 4)
        self.assertEqual(row.docs_with_field, 4)
        self.assertEqual(row.present_pct, 100.0)

    def test_groups_by_event_type(self):
        self.assertEqual(self.profiler.group_docs["view_product_detail"], 2)
        self.assertEqual(self.profiler.group_docs["checkout_success"], 1)
        self.assertEqual(self.profiler.group_docs[MISSING_GROUP], 1)
        self.assertEqual(self.p[("view_product_detail", "product_id")].present_pct, 100.0)
        self.assertEqual(self.p[(ALL_GROUP, "product_id")].present_pct, 50.0)
        self.assertNotIn(("checkout_success", "product_id"), self.p)

    def test_all_group_is_sum_of_groups(self):
        all_ip = self.p[(ALL_GROUP, "ip")]
        self.assertEqual(all_ip.docs_with_field, 3)
        self.assertEqual(
            all_ip.docs_with_field,
            self.p[("view_product_detail", "ip")].docs_with_field
            + self.p[(MISSING_GROUP, "ip")].docs_with_field,
        )

    def test_array_fields_count_documents_and_occurrences_separately(self):
        row = self.p[("checkout_success", "cart_products.option.option_id")]
        self.assertEqual(row.docs_with_field, 1)
        self.assertEqual(row.docs_non_null, 1)
        self.assertEqual(row.occurrences, 2)
        self.assertLessEqual(row.docs_non_null, row.docs_with_field)
        products = self.p[("checkout_success", "cart_products.product_id")]
        self.assertEqual((products.docs_with_field, products.occurrences), (1, 2))

    def test_null_is_present_but_not_non_null(self):
        row = self.p[("view_product_detail", "email_address")]
        self.assertEqual(row.docs_with_field, 2)
        self.assertEqual(row.docs_non_null, 1)
        self.assertEqual(row.type_counts, {"string": 1, "null": 1})
        self.assertFalse(row.mixed_type)

    def test_mixed_type_ignores_null(self):
        self.assertTrue(self.p[(ALL_GROUP, "order_id")].mixed_type)
        self.assertEqual(self.p[(ALL_GROUP, "order_id")].type_counts, {"int": 1, "string": 1, "null": 1})
        self.assertFalse(self.p[("checkout_success", "order_id")].mixed_type)

    def test_scalar_array_items_are_profiled(self):
        row = self.p[("checkout_success", "tags[]")]
        self.assertEqual((row.docs_with_field, row.occurrences), (1, 2))
        self.assertEqual(row.type_counts, {"string": 2})

    def test_present_never_exceeds_group_size(self):
        for row in self.profiler.profiles():
            self.assertLessEqual(row.docs_non_null, row.docs_with_field)
            self.assertLessEqual(row.docs_with_field, row.docs_in_group)


class ExamplePolicyTests(unittest.TestCase):
    def setUp(self):
        self.p = by_key(profile_documents(DOCS))

    def test_sensitive_and_unreviewed_fields_have_no_examples(self):
        for field in ["email_address", "ip", "device_id", "key_search", "new_unreviewed_field"]:
            row = self.p[(ALL_GROUP, field)]
            self.assertEqual(row.examples, [], field)
        self.assertTrue(self.p[(ALL_GROUP, "ip")].example_policy.startswith("sensitive"))
        self.assertEqual(self.p[(ALL_GROUP, "new_unreviewed_field")].example_policy, "not_reviewed")

    def test_sensitive_list_is_the_agreed_five_fields(self):
        self.assertEqual(
            set(SENSITIVE_FIELDS),
            {"email_address", "ip", "device_id", "user_id_db", "key_search"},
        )

    def test_order_id_and_record_ids_are_allowed(self):
        self.assertEqual(self.p[(ALL_GROUP, "order_id")].examples, ["1", "A-1"])
        self.assertEqual(self.p[(ALL_GROUP, "order_id")].example_policy, "allowed")
        self.assertEqual(len(self.p[(ALL_GROUP, "_id")].examples), 3)
        self.assertEqual(sanitize_example("user_agent", "Mozilla/5.0"), "Mozilla/5.0")

    def test_url_examples_drop_query_and_fragment(self):
        row = self.p[(ALL_GROUP, "current_url")]
        self.assertEqual(row.examples, ["https://www.glamira.de/ring-100.html"])
        self.assertEqual(row.example_policy, "url_without_query")

    def test_allowed_fields_keep_up_to_three_distinct_examples(self):
        self.assertEqual(self.p[(ALL_GROUP, "product_id")].examples, ["100", "101"])
        docs = [{"collection": c} for c in ["a", "b", "a", "c", "d"]]
        self.assertEqual(by_key(profile_documents(docs))[(ALL_GROUP, "collection")].examples, ["a", "b", "c"])

    def test_example_search_stops_after_max_attempts(self):
        docs = [{"collection": "a", "api_version": "1.0"} for _ in range(MAX_EXAMPLE_ATTEMPTS)]
        docs.append({"collection": "a", "api_version": "2.0"})
        row = by_key(profile_documents(docs))[(ALL_GROUP, "api_version")]
        self.assertEqual(row.examples, ["1.0"])
        self.assertEqual(row.occurrences, MAX_EXAMPLE_ATTEMPTS + 1)

    def test_sanitize_rejects_objects_and_long_values_are_cut(self):
        self.assertIsNone(sanitize_example("product_id", {"a": 1}))
        self.assertIsNone(sanitize_example("product_id", None))
        for field, value in [("ip", IP), ("email_address", EMAIL), ("key_search", SEARCH), ("new_unreviewed_field", "x")]:
            self.assertIsNone(sanitize_example(field, value), field)
        self.assertEqual(len(sanitize_example("product_id", "x" * 500)), 100)


class OutputTests(unittest.TestCase):
    def test_files_contain_no_personal_data(self):
        profiler = profile_documents(DOCS)
        profiles = profiler.profiles()
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            csv_path = write_schema_profile_csv(profiles, out / "p.csv")
            fields_path = write_schema_fields(profiles, out / "f.txt")
            json_path = write_run_summary({"docs_per_event_type": dict(profiler.group_docs)}, out / "r.json")

            text = csv_path.read_text(encoding="utf-8") + fields_path.read_text(encoding="utf-8")
            text += json_path.read_text(encoding="utf-8")
            for secret in [EMAIL, IP, DEVICE, SEARCH, "secret-value", "email="]:
                self.assertNotIn(secret, text)

            with csv_path.open(encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(list(rows[0].keys()), CSV_COLUMNS)
            self.assertEqual(rows[0]["collection"], ALL_GROUP)
            self.assertEqual(len(rows), len(profiles))
            self.assertIn("ip", fields_path.read_text(encoding="utf-8").split())
            self.assertEqual(json.loads(json_path.read_text())["docs_per_event_type"]["view_product_detail"], 2)


if __name__ == "__main__":
    unittest.main()
