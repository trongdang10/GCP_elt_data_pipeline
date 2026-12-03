"""
Tests for IP location (decision log [1.8]).

Unit tests use a fake IP2Location object and documentation / private IPs only:
    python -m unittest discover -s tests -v

Optional:
- GLAMIRA_TEST_IP2LOCATION_BIN=<path to BIN> checks the real library and file
  with a public DNS resolver address (no personal data).
- GLAMIRA_TEST_MONGO_URI=<throwaway MongoDB> runs the build + rename steps.
"""

import csv
import json
import os
import tempfile
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from gcp_data_collection.ip_location import (
    CSV_COLUMNS,
    STATUS_ERROR,
    STATUS_INVALID,
    STATUS_IPV6_NOT_SUPPORTED,
    STATUS_NOT_FOUND,
    STATUS_NOT_PUBLIC,
    STATUS_OK,
    BinInfo,
    LookupStats,
    build_documents,
    clean_value,
    distinct_ips_pipeline,
    lookup,
    publish_collection,
    write_results,
    write_run_summary,
)

UNAVAILABLE = "This parameter is unavailable for selected data file. Please upgrade the data file."
IPV6_MISSING = "IPV6 ADDRESS MISSING IN IPV4 BIN"
# Public addresses used only inside the fake database below
PUBLIC_KNOWN = "8.8.8.8"
PUBLIC_UNKNOWN = "1.2.3.4"
INFO = BinInfo(path="x.BIN", db_type=3, db_date="2016-11-29", ipv4_ranges=10, ipv6_ranges=0)
LOOKUP_AT = datetime(2026, 12, 3, tzinfo=timezone.utc)


def record(country_short, country_long="", region="", city=""):
    return SimpleNamespace(country_short=country_short, country_long=country_long, region=region, city=city,
                           latitude=UNAVAILABLE, longitude=UNAVAILABLE)


class FakeBin:
    """Answers like IP2Location: a known address, "-" for the rest."""

    def __init__(self, fail=False):
        self.fail = fail
        self.calls = []

    def get_all(self, ip):
        self.calls.append(ip)
        if self.fail:
            raise IOError("bad file")
        if ip == PUBLIC_KNOWN:
            return record("US", "United States", "California", "Mountain View")
        return record("-", "-", "-", "-")


class CleanValueTests(unittest.TestCase):
    def test_placeholders_become_none(self):
        for value in [None, "", " ", "-", UNAVAILABLE, IPV6_MISSING, "INVALID IP ADDRESS"]:
            self.assertIsNone(clean_value(value), repr(value))
        self.assertEqual(clean_value(" Berlin "), "Berlin")


class LookupTests(unittest.TestCase):
    def setUp(self):
        self.db = FakeBin()

    def test_known_public_ip(self):
        out = lookup(self.db, PUBLIC_KNOWN, supports_ipv6=False)
        self.assertEqual(out, {"country_code": "US", "country_name": "United States", "region": "California",
                               "city": "Mountain View", "lookup_status": STATUS_OK})

    def test_public_ip_not_in_bin(self):
        out = lookup(self.db, PUBLIC_UNKNOWN, supports_ipv6=False)
        self.assertEqual(out["lookup_status"], STATUS_NOT_FOUND)
        self.assertIsNone(out["country_code"])

    def test_private_and_documentation_ranges_are_not_looked_up(self):
        for ip in ["10.0.0.1", "192.168.1.1", "127.0.0.1", "203.0.113.42", "0.0.0.0", "100.64.0.1"]:
            self.assertEqual(lookup(self.db, ip, False)["lookup_status"], STATUS_NOT_PUBLIC, ip)
        self.assertEqual(self.db.calls, [])

    def test_ipv6_without_ipv6_ranges(self):
        out = lookup(self.db, "2606:4700:4700::1111", supports_ipv6=False)
        self.assertEqual(out["lookup_status"], STATUS_IPV6_NOT_SUPPORTED)
        self.assertEqual(self.db.calls, [])

    def test_ipv6_is_looked_up_when_supported(self):
        lookup(self.db, "2606:4700:4700::1111", supports_ipv6=True)
        self.assertEqual(self.db.calls, ["2606:4700:4700::1111"])

    def test_invalid_values(self):
        for ip in ["", "not-an-ip", "999.1.1.1", None, "1.2.3"]:
            self.assertEqual(lookup(self.db, ip, False)["lookup_status"], STATUS_INVALID, repr(ip))

    def test_library_error_is_counted_not_raised(self):
        out = lookup(FakeBin(fail=True), PUBLIC_KNOWN, False)
        self.assertEqual(out["lookup_status"], STATUS_ERROR)

    def test_whitespace_is_stripped(self):
        self.assertEqual(lookup(self.db, f" {PUBLIC_KNOWN} ", False)["lookup_status"], STATUS_OK)


class BuildTests(unittest.TestCase):
    ROWS = [(PUBLIC_KNOWN, 5), (PUBLIC_UNKNOWN, 2), ("10.0.0.1", 1), ("2606:4700:4700::1111", 3), ("", 4)]

    def build(self):
        stats = LookupStats()
        docs = list(build_documents(self.ROWS, FakeBin(), INFO, LOOKUP_AT, stats))
        return docs, stats

    def test_documents_and_stats(self):
        docs, stats = self.build()
        self.assertEqual([d["_id"] for d in docs], [r[0] for r in self.ROWS])
        self.assertEqual(docs[0]["source"], "IP2Location DB3 2016-11-29")
        self.assertEqual(stats.total_ips, 5)
        self.assertEqual(stats.total_events, 15)
        self.assertEqual(stats.events[STATUS_IPV6_NOT_SUPPORTED], 3)
        summary = stats.as_dict()
        self.assertEqual(summary["ips_by_status"][STATUS_OK], {"count": 1, "pct": 20.0})
        self.assertEqual(sum(v["count"] for v in summary["events_by_status"].values()), 15)

    def test_no_placeholder_text_survives(self):
        docs, _ = self.build()
        text = json.dumps(docs, default=str)
        for placeholder in ["unavailable", "MISSING", "INVALID", '"-"']:
            self.assertNotIn(placeholder, text)

    def test_pipeline_counts_events_and_spills(self):
        self.assertEqual(distinct_ips_pipeline()[-1], {"$group": {"_id": "$ip", "events": {"$sum": 1}}})
        self.assertEqual(distinct_ips_pipeline(500)[0], {"$sample": {"size": 500}})

    def test_csv_and_batches(self):
        docs, _ = self.build()

        class FakeColl:
            def __init__(self):
                self.batches = []

            def insert_many(self, batch, ordered=True):
                self.batches.append(list(batch))

        coll = FakeColl()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "out" / "ip.csv"
            written = write_results(iter(docs), coll, path, batch_size=2)
            with path.open(encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
        self.assertEqual(written, 5)
        self.assertEqual([len(b) for b in coll.batches], [2, 2, 1])
        self.assertEqual(tuple(rows[0].keys()), CSV_COLUMNS)
        self.assertEqual(rows[0]["country_code"], "US")
        self.assertEqual(rows[1]["country_code"], "")

    def test_run_summary_holds_no_ip(self):
        _, stats = self.build()
        with tempfile.TemporaryDirectory() as tmp:
            text = write_run_summary(stats.as_dict(), Path(tmp) / "r.json").read_text()
        for ip, _ in self.ROWS:
            if ip:
                self.assertNotIn(ip, text)


@unittest.skipUnless(os.environ.get("GLAMIRA_TEST_IP2LOCATION_BIN"), "set GLAMIRA_TEST_IP2LOCATION_BIN to run")
class RealBinTests(unittest.TestCase):
    def test_real_bin(self):
        import IP2Location
        from gcp_data_collection.ip_location import bin_info

        path = Path(os.environ["GLAMIRA_TEST_IP2LOCATION_BIN"])
        db = IP2Location.IP2Location(str(path))
        self.addCleanup(db.close)
        info = bin_info(db, path)
        self.assertRegex(info.db_date, r"^20\d\d-\d\d-\d\d$")
        out = lookup(db, PUBLIC_KNOWN, info.supports_ipv6)
        self.assertEqual((out["lookup_status"], out["country_code"]), (STATUS_OK, "US"))
        if not info.supports_ipv6:
            # The library itself answers IPv6 with a placeholder string on an IPv4-only file
            self.assertIsNone(clean_value(db.get_all("2606:4700:4700::1111").country_short))


@unittest.skipUnless(os.environ.get("GLAMIRA_TEST_MONGO_URI"), "set GLAMIRA_TEST_MONGO_URI to run")
class MongoPublishTests(unittest.TestCase):
    def setUp(self):
        from pymongo import MongoClient

        self.client = MongoClient(os.environ["GLAMIRA_TEST_MONGO_URI"], serverSelectionTimeoutMS=3000)
        self.db = self.client[os.environ.get("GLAMIRA_TEST_MONGO_DB", f"glamira_test_{uuid.uuid4().hex[:8]}")]

    def tearDown(self):
        for name in self.db.list_collection_names():
            if name.startswith("t_"):
                self.db[name].drop()
        self.client.close()

    def test_rename_replaces_target(self):
        self.db["t_target"].insert_one({"_id": "old"})
        self.db["t_build"].insert_many([{"_id": "a"}, {"_id": "b"}])
        publish_collection(self.db, "t_build", "t_target", expected=2)
        self.assertEqual(sorted(d["_id"] for d in self.db["t_target"].find()), ["a", "b"])
        self.assertNotIn("t_build", self.db.list_collection_names())

    def test_wrong_count_keeps_target(self):
        self.db["t_target"].insert_one({"_id": "old"})
        self.db["t_build"].insert_one({"_id": "a"})
        with self.assertRaises(RuntimeError):
            publish_collection(self.db, "t_build", "t_target", expected=2)
        self.assertEqual([d["_id"] for d in self.db["t_target"].find()], ["old"])

    def test_end_to_end_with_events(self):
        from gcp_data_collection.ip_location import iter_distinct_ips

        src = self.db["t_summary"]
        src.insert_many([{"ip": PUBLIC_KNOWN}, {"ip": PUBLIC_KNOWN}, {"ip": "10.0.0.1"}, {"collection": "x"}])
        stats = LookupStats()
        docs = build_documents(iter_distinct_ips(src), FakeBin(), INFO, LOOKUP_AT, stats)
        with tempfile.TemporaryDirectory() as tmp:
            written = write_results(docs, self.db["t_build"], Path(tmp) / "ip.csv")
        publish_collection(self.db, "t_build", "t_ip_locations", expected=stats.total_ips)
        self.assertEqual(written, 2)
        self.assertEqual(stats.events[STATUS_OK], 2)
        doc = self.db["t_ip_locations"].find_one({"_id": PUBLIC_KNOWN})
        self.assertEqual(doc["country_code"], "US")
        self.assertEqual(doc["lookup_at"].year, 2026)


if __name__ == "__main__":
    unittest.main()
