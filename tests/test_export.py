"""
Tests for the GCS export (decision log [2.1], step 2.2).

Offline only: MongoDB and GCS are replaced by small fakes that keep the
behaviour the export relies on (_id order, skip / limit, create-only uploads
with if_generation_match=0, CRC32C). Made-up values only (192.0.2.0/24 and
example.com are reserved for documentation).

    python -m unittest discover -s tests -v
"""

import base64
import copy
import gzip
import hashlib
import hmac
import json
import tempfile
import unittest
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import google_crc32c
from bson import Decimal128, ObjectId
from google.api_core.exceptions import PreconditionFailed

from gcp_data_collection.export import (
    KEY_BYTES,
    SOURCE_IP_LOCATIONS,
    SOURCE_SUMMARY,
    ExportError,
    GcsUploader,
    GzipPartWriter,
    Manifest,
    MongoExport,
    Pseudonymizer,
    UnsupportedBsonType,
    build_header,
    check_run_id,
    count_csv_records,
    file_checksums,
    manifest_object_name,
    normalize,
    part_object_name,
    scan_text,
    strip_query,
    to_json_line,
    transform_ip_locations,
    transform_summary,
    upload_file_source,
)

KEY = bytes(range(KEY_BYTES))
# Computed with the standard library only: hmac.new(KEY, b"ip\x00192.0.2.1", hashlib.sha256)
HMAC_IP = "269d60a183d7c9b4ad7a12cfafe2ee3437f20db8cdec03b2ad9bc18d74db0c53"
HMAC_EMAIL = "a5318b892af3f6547ffe3f3a5602a2eb4c8744c3add1d0eb02b26d92e8d03e3e"

EMAIL = "Someone@Example.com"
IP = "192.0.2.1"
IP_OTHER = "192.0.2.77"
IPV6 = "2001:DB8:0:0:0:0:0:0001"
DEVICE = "device-test-1"
USER = "user-test-42"
SEARCH_EMAIL = "searcher@example.org"
RAW_PERSONAL = (EMAIL, EMAIL.lower(), IP, IP_OTHER, "2001:db8::1", DEVICE, USER)


def crc_b64(data: bytes) -> str:
    return base64.b64encode(google_crc32c.Checksum(data).digest()).decode("ascii")


def oid(n: int) -> ObjectId:
    return ObjectId(f"{n:024x}")


def summary_doc(n: int, **extra):
    doc = {
        "_id": oid(n),
        "time_stamp": 1585699201 + n,
        "ip": IP if n % 2 else IP_OTHER,
        "user_agent": "Mozilla/5.0 (test)",
        "device_id": DEVICE,
        "email_address": f" {EMAIL} ",
        "user_id_db": USER if n == 1 else "",
        "collection": "view_product_detail",
        "current_url": "https://www.glamira.de/ring-test.html?email=someone%40example.com&fbclid=TESTCLICK#top",
        "referrer_url": "",
        "option": [{"option_id": "1", "value_label": "red-750"}],
        "order_id": 1.0,
        "is_paypal": False,
    }
    doc.update(extra)
    return doc


def ip_doc(ip, country="DE"):
    return {"_id": ip, "country_code": country, "country_name": "Germany", "region": "Berlin", "city": "Berlin",
            "lookup_status": "ok", "lookup_at": datetime(2026, 12, 4, 11, 40, 0, 123000), "source": "TEST.BIN"}


def read_part(data: bytes):
    return [json.loads(line) for line in gzip.decompress(data).decode("utf-8").splitlines()]


# =========================
# Fakes
# =========================

class FakeCursor:
    def __init__(self, docs):
        self.docs = docs
        self._skip = 0
        self._limit = None
        self.closed = False

    def sort(self, key, direction):
        assert (key, direction) == ("_id", 1)
        self.docs = sorted(self.docs, key=lambda d: d["_id"])
        return self

    def skip(self, n):
        self._skip = n
        return self

    def limit(self, n):
        self._limit = n
        return self

    def __iter__(self):
        docs = self.docs[self._skip:]
        if self._limit is not None:
            docs = docs[:self._limit]
        for d in docs:
            yield copy.deepcopy(d)

    def close(self):
        self.closed = True


class FakeCollection:
    def __init__(self, docs):
        self.docs = docs
        self.queries = []
        self.cursors = []

    def find(self, query, batch_size=None):
        self.queries.append(query)
        docs = self.docs
        if query:
            docs = [d for d in docs if d["_id"] > query["_id"]["$gt"]]
        cursor = FakeCursor(list(docs))
        self.cursors.append(cursor)
        return cursor


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket = bucket
        self.name = name
        self.crc32c = None

    def upload_from_filename(self, filename, content_type=None, if_generation_match=None, checksum=None,
                             crc32c_checksum_value=None):
        self.bucket.calls.append({"name": self.name, "if_generation_match": if_generation_match,
                                  "checksum": checksum, "content_type": content_type})
        if self.bucket.fail_on and self.bucket.fail_on in self.name:
            raise ConnectionError("network down (test)")
        data = Path(filename).read_bytes()
        if crc32c_checksum_value is not None and crc_b64(data) != crc32c_checksum_value:
            raise ValueError("CRC32C mismatch (test)")
        if if_generation_match == 0 and self.name in self.bucket.objects:
            raise PreconditionFailed("object exists (test)")
        self.bucket.objects[self.name] = data

    def reload(self):
        data = self.bucket.objects[self.name]
        if self.bucket.corrupt_on_reload:
            data = data + b"x"
        self.crc32c = crc_b64(data)


class FakeBucket:
    name = "test-bucket"

    def __init__(self, fail_on=None):
        self.objects = {}
        self.calls = []
        self.fail_on = fail_on
        self.corrupt_on_reload = False

    def blob(self, name):
        return FakeBlob(self, name)

    def get_blob(self, name):
        if name not in self.objects:
            return None
        blob = FakeBlob(self, name)
        blob.crc32c = crc_b64(self.objects[name])
        return blob


# =========================
# Pseudonymization
# =========================

class PseudonymizerTests(unittest.TestCase):
    def setUp(self):
        self.p = Pseudonymizer(KEY)
        self.stats = Counter()

    def test_known_values(self):
        self.assertEqual(self.p.digest("ip", IP), HMAC_IP)
        self.assertEqual(self.p.digest("email", "someone@example.com"), HMAC_EMAIL)
        self.assertEqual(HMAC_IP, hmac.new(KEY, b"ip\x00" + IP.encode(), hashlib.sha256).hexdigest())

    def test_key_must_be_32_bytes(self):
        for bad in (KEY[:31], KEY + b"\x00", b"", "x" * 32, None):
            with self.assertRaises(ValueError):
                Pseudonymizer(bad)

    def test_key_not_in_repr(self):
        self.assertNotIn(KEY.hex(), repr(self.p))
        self.assertNotIn(str(KEY), repr(self.p))

    def test_labels_separate_fields(self):
        self.assertNotEqual(self.p.digest("email", "x"), self.p.digest("device_id", "x"))

    def test_other_key_other_pseudonym(self):
        self.assertNotEqual(Pseudonymizer(bytes(32)).digest("ip", IP), HMAC_IP)

    def test_email_trimmed_and_lower_case(self):
        self.assertEqual(self.p.pseudonymize("email_address", "email", " Someone@EXAMPLE.com ", self.stats),
                         HMAC_EMAIL)

    def test_ip_canonical_form(self):
        self.assertEqual(self.p.pseudonymize("ip", "ip", f" {IP} ", self.stats), HMAC_IP)
        self.assertEqual(self.p.pseudonymize("ip", "ip", IPV6, self.stats),
                         self.p.pseudonymize("ip", "ip", "2001:db8::1", self.stats))

    def test_text_that_is_not_an_ip_is_hashed_and_counted(self):
        value = self.p.pseudonymize("ip", "ip", "not-an-ip", self.stats)
        self.assertEqual(value, self.p.digest("ip", "not-an-ip"))
        self.assertEqual(self.stats["pseudonym.ip.not_an_ip"], 1)

    def test_missing_values_become_null_not_a_shared_pseudonym(self):
        for field, label in (("email_address", "email"), ("ip", "ip"), ("device_id", "device_id"),
                             ("user_id_db", "user_id_db")):
            for value in (None, "", "   ", "unknown", "UNKNOWN", " Unknown "):
                with self.subTest(field=field, value=value):
                    self.assertIsNone(self.p.pseudonymize(field, label, value, self.stats))
        self.assertEqual(self.stats["pseudonym.user_id_db.null"], 6)
        self.assertEqual(self.stats["pseudonym.user_id_db.hashed"], 0)

    def test_device_id_kept_as_it_is(self):
        self.assertNotEqual(self.p.pseudonymize("device_id", "device_id", " dev ", self.stats),
                            self.p.pseudonymize("device_id", "device_id", "dev", self.stats))

    def test_user_id_trimmed(self):
        self.assertEqual(self.p.pseudonymize("user_id_db", "user_id_db", " 42 ", self.stats),
                         self.p.digest("user_id_db", "42"))

    def test_non_string_hashed_as_text_and_counted(self):
        self.assertEqual(self.p.pseudonymize("user_id_db", "user_id_db", 42, self.stats),
                         self.p.digest("user_id_db", "42"))
        self.assertEqual(self.stats["pseudonym.user_id_db.non_string"], 1)

    def test_normalize_returns_text_for_hmac(self):
        self.assertEqual(normalize("email_address", "email", " A@B.De ", Counter()), "a@b.de")


# =========================
# URLs, leak scan, transforms
# =========================

class StripQueryTests(unittest.TestCase):
    def test_query_and_fragment_removed(self):
        self.assertEqual(strip_query("https://x.test/a.html?b=1&c=2#top"), "https://x.test/a.html")
        self.assertEqual(strip_query("https://x.test/a.html#top?b=1"), "https://x.test/a.html")

    def test_other_values_unchanged(self):
        self.assertEqual(strip_query("https://x.test/a.html"), "https://x.test/a.html")
        self.assertEqual(strip_query(""), "")
        self.assertIsNone(strip_query(None))
        self.assertEqual(strip_query(5), 5)


class ScanTextTests(unittest.TestCase):
    def test_email_like(self):
        self.assertEqual(scan_text(f"mail {SEARCH_EMAIL} please"), (True, False))
        self.assertEqual(scan_text("searcher%40example.org"), (True, False))
        self.assertEqual(scan_text("ring @ home"), (False, False))

    def test_ipv4_like(self):
        self.assertEqual(scan_text(f"from {IP}."), (False, True))
        self.assertEqual(scan_text("https://x.test/p/192.0.2.15/a"), (False, True))
        for text in ("version 1.2.3", "999.1.1.1", "1.2.3.4.5", "price 1.299.00"):
            with self.subTest(text=text):
                self.assertEqual(scan_text(text), (False, False))


class TransformTests(unittest.TestCase):
    def setUp(self):
        self.p = Pseudonymizer(KEY)

    def test_summary_fields(self):
        stats = Counter()
        doc = transform_summary(summary_doc(1, key_search=f"mail {SEARCH_EMAIL}"), self.p, stats)
        self.assertEqual(doc["ip"], HMAC_IP)
        self.assertEqual(doc["email_address"], HMAC_EMAIL)
        self.assertEqual(doc["device_id"], self.p.digest("device_id", DEVICE))
        self.assertEqual(doc["user_id_db"], self.p.digest("user_id_db", USER))
        self.assertEqual(doc["current_url"], "https://www.glamira.de/ring-test.html")
        self.assertEqual(doc["referrer_url"], "")
        self.assertEqual(doc["key_search"], f"mail {SEARCH_EMAIL}")  # kept (S2), only counted
        self.assertEqual(stats["url.current_url.query_removed"], 1)
        self.assertEqual(stats["url.referrer_url.query_removed"], 0)
        self.assertEqual(stats["leak_scan.key_search.email_like"], 1)
        self.assertEqual(stats["leak_scan.current_url.email_like"], 0)
        # everything else untouched
        for field in ("time_stamp", "user_agent", "collection", "option", "order_id", "is_paypal", "_id"):
            self.assertEqual(doc[field], summary_doc(1)[field])

    def test_absent_field_not_added(self):
        doc = summary_doc(1)
        del doc["user_id_db"]
        self.assertNotIn("user_id_db", transform_summary(doc, self.p, Counter()))

    def test_same_ip_joins_across_sources(self):
        event = transform_summary(summary_doc(1), self.p, Counter())
        location = transform_ip_locations(ip_doc(IP), self.p, Counter())
        self.assertEqual(event["ip"], location["_id"])
        self.assertEqual(location["country_code"], "DE")

    def test_ip_locations_unknown_becomes_null(self):
        stats = Counter()
        self.assertIsNone(transform_ip_locations(ip_doc("unknown"), self.p, stats)["_id"])
        self.assertEqual(stats["pseudonym._id.null"], 1)


# =========================
# JSON Lines and files
# =========================

class JsonLineTests(unittest.TestCase):
    def test_bson_types(self):
        stats = Counter()
        doc = {"_id": oid(255), "n": 1, "x": 1.5, "b": False, "z": None, "s": "Weißgold 585",
               "nested": [{"a": [1, "2"]}], "at": datetime(2026, 12, 4, 11, 40, 0, 123000)}
        line = to_json_line(doc, stats)
        self.assertTrue(line.endswith(b"\n"))
        self.assertEqual(line.count(b"\n"), 1)
        self.assertIn("Weißgold".encode("utf-8"), line)
        back = json.loads(line)
        self.assertEqual(back["_id"], "0000000000000000000000ff")
        self.assertEqual(back["at"], "2026-12-04T11:40:00.123+00:00")
        self.assertEqual(list(back), list(doc))  # field order kept
        self.assertEqual(back["nested"], [{"a": [1, "2"]}])
        self.assertIs(back["b"], False)

    def test_aware_datetime_converted_to_utc(self):
        from datetime import timedelta
        at = datetime(2026, 12, 4, 12, 40, tzinfo=timezone(timedelta(hours=1)))
        self.assertEqual(json.loads(to_json_line({"at": at}, Counter()))["at"], "2026-12-04T11:40:00.000+00:00")

    def test_unknown_bson_type_stops(self):
        for value in (Decimal128("1.5"), b"\x00\x01", {1, 2}):
            with self.subTest(value=type(value).__name__):
                with self.assertRaises(UnsupportedBsonType):
                    to_json_line({"v": value}, Counter())

    def test_non_finite_numbers_become_null(self):
        stats = Counter()
        back = json.loads(to_json_line({"a": float("nan"), "b": [float("inf")], "c": 2.0}, stats))
        self.assertEqual(back, {"a": None, "b": [None], "c": 2.0})
        self.assertEqual(stats["json.non_finite_number_to_null"], 2)


class FileTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _write(self, name, lines):
        w = GzipPartWriter(self.dir / name)
        for line in lines:
            w.write(line)
        return w.close()

    def test_same_lines_same_bytes(self):
        lines = [b'{"n":%d}\n' % i for i in range(500)]
        a = self._write("a.jsonl.gz", lines)
        b = self._write("b.jsonl.gz", lines)
        self.assertEqual((self.dir / "a.jsonl.gz").read_bytes(), (self.dir / "b.jsonl.gz").read_bytes())
        self.assertEqual(a, b)
        header = (self.dir / "a.jsonl.gz").read_bytes()[:10]
        self.assertEqual(header[3], 0)  # no file name in the gzip header
        self.assertEqual(header[4:8], b"\x00\x00\x00\x00")  # mtime 0
        self.assertEqual(gzip.decompress((self.dir / "a.jsonl.gz").read_bytes()), b"".join(lines))

    def test_checksums_match_gcs_format(self):
        info = self._write("a.jsonl.gz", [b"x\n"])
        data = (self.dir / "a.jsonl.gz").read_bytes()
        self.assertEqual(info["bytes"], len(data))
        self.assertEqual(info["crc32c"], crc_b64(data))
        self.assertEqual(info["md5"], base64.b64encode(hashlib.md5(data).digest()).decode())

    def test_abort_leaves_no_file(self):
        w = GzipPartWriter(self.dir / "a.jsonl.gz")
        w.write(b"x\n")
        w.abort()
        self.assertEqual(list(self.dir.iterdir()), [])

    def test_count_csv_records_with_quoted_line_break(self):
        path = self.dir / "p.csv"
        path.write_text('product_id,product_name\n1,"Ring\nA"\n2,B\n', encoding="utf-8")
        self.assertEqual(count_csv_records(path), (["product_id", "product_name"], 2))


class RunIdTests(unittest.TestCase):
    def test_valid(self):
        for run_id in ("20261207", "sample-01", "a_b"):
            self.assertEqual(check_run_id(run_id), run_id)

    def test_invalid(self):
        for run_id in ("", "../x", "a/b", "-x", "a b", "x" * 65, None):
            with self.subTest(run_id=run_id):
                with self.assertRaises(ValueError):
                    check_run_id(run_id)


# =========================
# Uploader
# =========================

class GcsUploaderTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "f.jsonl.gz"
        self.path.write_bytes(b"content")
        self.bucket = FakeBucket()
        self.up = GcsUploader(self.bucket)

    def tearDown(self):
        self.tmp.cleanup()

    def test_create_only_with_checksum(self):
        self.assertEqual(self.up.upload(self.path, "o.jsonl.gz", crc_b64(b"content")), "uploaded")
        call = self.bucket.calls[0]
        self.assertEqual(call["if_generation_match"], 0)
        self.assertEqual(call["checksum"], "crc32c")
        self.assertEqual(call["content_type"], "application/gzip")

    def test_same_object_again_is_already_present(self):
        self.up.upload(self.path, "o.jsonl.gz", crc_b64(b"content"))
        self.assertEqual(self.up.upload(self.path, "o.jsonl.gz", crc_b64(b"content")), "already_present")

    def test_existing_object_with_other_content_is_not_overwritten(self):
        self.bucket.objects["o.jsonl.gz"] = b"older"
        with self.assertRaises(ExportError):
            self.up.upload(self.path, "o.jsonl.gz", crc_b64(b"content"))
        self.assertEqual(self.bucket.objects["o.jsonl.gz"], b"older")

    def test_checksum_after_upload_is_checked(self):
        self.bucket.corrupt_on_reload = True
        with self.assertRaises(ExportError):
            self.up.upload(self.path, "o.jsonl.gz", crc_b64(b"content"))


# =========================
# Export
# =========================

class MongoExportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = Path(self.tmp.name)
        self.p = Pseudonymizer(KEY)
        self.docs = [summary_doc(n) for n in (5, 1, 4, 2, 3)]  # not in _id order

    def tearDown(self):
        self.tmp.cleanup()

    def _export(self, coll, bucket=None, source=SOURCE_SUMMARY, out=None, **kw):
        kw.setdefault("rows_per_file", 2)
        uploader = None if bucket is None else GcsUploader(bucket)
        return MongoExport(coll, source, "run-1", self.p, out or self.out, uploader, "test-secret", "1", **kw)

    def _rows(self, bucket, source=SOURCE_SUMMARY):
        names = sorted(n for n in bucket.objects if n.startswith(f"export/run-1/{source}/"))
        return [row for n in names for row in read_part(bucket.objects[n])]

    def test_full_export(self):
        bucket = FakeBucket()
        with self.assertLogs("gcp_data_collection.export", level="INFO") as logs:
            manifest = self._export(FakeCollection(self.docs), bucket).run()
        self.assertEqual(sorted(bucket.objects), [
            "export/run-1/_manifests/summary.json",
            "export/run-1/summary/part-00000.jsonl.gz",
            "export/run-1/summary/part-00001.jsonl.gz",
            "export/run-1/summary/part-00002.jsonl.gz",
        ])
        rows = self._rows(bucket)
        self.assertEqual([r["_id"] for r in rows], [str(oid(n)) for n in (1, 2, 3, 4, 5)])
        self.assertEqual([p["rows"] for p in manifest.parts], [2, 2, 1])
        self.assertTrue(manifest.complete)
        self.assertTrue(all(p["uploaded"] for p in manifest.parts))
        self.assertEqual(manifest.parts[0]["first_id"], str(oid(1)))
        self.assertEqual(manifest.parts[2]["last_id"], str(oid(5)))
        self.assertEqual(rows[0]["ip"], HMAC_IP)
        totals = manifest.totals()
        self.assertEqual(totals["rows"], 5)
        self.assertEqual(totals["stats"]["pseudonym.user_id_db.null"], 4)
        self.assertEqual(totals["stats"]["url.current_url.query_removed"], 5)
        # local parts deleted after upload, manifest kept
        self.assertEqual(list((self.out / "run-1" / "summary").iterdir()), [])
        uploaded = json.loads(bucket.objects["export/run-1/_manifests/summary.json"])
        self.assertEqual(uploaded["header"]["pseudonymization"]["key_version"], "1")
        # no personal value anywhere: parts, manifest, logs
        text = "\n".join([*(json.dumps(r) for r in rows), bucket.objects["export/run-1/_manifests/summary.json"]
                          .decode(), *logs.output])
        for value in RAW_PERSONAL:
            self.assertNotIn(value, text)
        self.assertNotIn(KEY.hex(), text)

    def test_limit(self):
        bucket = FakeBucket()
        manifest = self._export(FakeCollection(self.docs), bucket, limit=3).run()
        self.assertEqual(manifest.totals()["rows"], 3)
        self.assertEqual([r["_id"] for r in self._rows(bucket)], [str(oid(n)) for n in (1, 2, 3)])

    def test_resume_after_failed_upload(self):
        coll = FakeCollection(self.docs)
        with self.assertRaises(ConnectionError):
            self._export(coll, FakeBucket(fail_on="part-00001")).run()
        saved = json.loads((self.out / "run-1" / "_manifests" / "summary.json").read_text())
        self.assertEqual(len(saved["parts"]), 1)
        self.assertFalse(saved["complete"])
        self.assertEqual(list((self.out / "run-1" / "summary").glob("*.tmp")), [])
        self.assertTrue(coll.cursors[0].closed)

        bucket = FakeBucket()
        bucket.objects["export/run-1/summary/part-00000.jsonl.gz"] = b"placeholder"  # not touched again
        manifest = self._export(coll, bucket).run()
        self.assertEqual(coll.queries[-1], {"_id": {"$gt": oid(2)}})
        self.assertEqual([p["part"] for p in manifest.parts], [0, 1, 2])
        self.assertEqual(manifest.totals()["rows"], 5)
        self.assertEqual(bucket.objects["export/run-1/summary/part-00000.jsonl.gz"], b"placeholder")
        rows = [r for n in ("part-00001", "part-00002")
                for r in read_part(bucket.objects[f"export/run-1/summary/{n}.jsonl.gz"])]
        self.assertEqual([r["_id"] for r in rows], [str(oid(n)) for n in (3, 4, 5)])

    def test_rerun_after_crash_between_upload_and_manifest(self):
        bucket = FakeBucket()
        self._export(FakeCollection(self.docs), bucket).run()
        (self.out / "run-1" / "_manifests" / "summary.json").unlink()  # as if the manifest was never saved
        manifest = self._export(FakeCollection(self.docs), bucket).run()  # parts already on GCS, same bytes
        self.assertEqual(manifest.totals()["rows"], 5)

    def test_same_export_gives_same_manifest_bytes(self):
        a, b = FakeBucket(), FakeBucket()
        self._export(FakeCollection(self.docs), a, out=self.out / "a").run()
        self._export(FakeCollection(self.docs), b, out=self.out / "b").run()
        self.assertEqual(a.objects, b.objects)

    def test_no_upload_then_upload(self):
        coll = FakeCollection(self.docs)
        manifest = self._export(coll).run()
        self.assertEqual(len(list((self.out / "run-1" / "summary").glob("part-*.jsonl.gz"))), 3)
        self.assertFalse(any(p["uploaded"] for p in manifest.parts))

        bucket = FakeBucket()
        manifest = self._export(coll, bucket).run()
        self.assertEqual(len(coll.queries), 1)  # nothing read again
        self.assertTrue(all(p["uploaded"] for p in manifest.parts))
        self.assertEqual(len(self._rows(bucket)), 5)

    def test_changed_local_part_is_not_uploaded(self):
        self._export(FakeCollection(self.docs)).run()
        (self.out / "run-1" / "summary" / "part-00001.jsonl.gz").write_bytes(b"changed")
        bucket = FakeBucket()
        with self.assertRaises(ExportError):
            self._export(FakeCollection(self.docs), bucket).run()
        self.assertNotIn("export/run-1/summary/part-00001.jsonl.gz", bucket.objects)

    def test_other_settings_cannot_resume(self):
        self._export(FakeCollection(self.docs)).run()
        with self.assertRaises(ExportError):
            self._export(FakeCollection(self.docs), rows_per_file=3).run()

    def test_unsupported_type_stops_without_partial_part(self):
        docs = self.docs + [summary_doc(6, price=Decimal128("1.5"))]
        with self.assertRaises(UnsupportedBsonType):
            self._export(FakeCollection(docs), FakeBucket(), rows_per_file=4).run()
        saved = json.loads((self.out / "run-1" / "_manifests" / "summary.json").read_text())
        self.assertEqual([p["rows"] for p in saved["parts"]], [4])
        self.assertEqual(sorted(p.name for p in (self.out / "run-1" / "summary").iterdir()), [])

    def test_ip_locations_resume_by_position_without_ip_in_manifest(self):
        docs = [ip_doc(ip) for ip in (IP_OTHER, IP, "unknown", "2001:db8::1")]
        coll = FakeCollection(docs)
        with self.assertRaises(ConnectionError):
            self._export(coll, FakeBucket(fail_on="part-00001"), source=SOURCE_IP_LOCATIONS).run()
        bucket = FakeBucket()
        manifest = self._export(coll, bucket, source=SOURCE_IP_LOCATIONS).run()
        self.assertEqual(coll.queries, [{}, {}])
        self.assertEqual(coll.cursors[-1]._skip, 2)
        rows = self._rows(bucket, SOURCE_IP_LOCATIONS)
        self.assertEqual(len(rows) + manifest.parts[0]["rows"], 4)
        text = manifest.to_bytes().decode() + json.dumps(rows)
        for value in RAW_PERSONAL:
            self.assertNotIn(value, text)
        self.assertIsNone(manifest.parts[0]["first_id"])
        self.assertIn(self.p.digest("ip", "2001:db8::1"), [r["_id"] for r in rows])

    def test_invalid_arguments(self):
        with self.assertRaises(ValueError):
            self._export(FakeCollection([]), rows_per_file=0)
        with self.assertRaises(ValueError):
            self._export(FakeCollection([]), source="product_names")
        with self.assertRaises(ValueError):
            MongoExport(FakeCollection([]), SOURCE_SUMMARY, "../x", self.p, self.out, None, "s", "1")


class FileSourceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.csv = self.dir / "product_names_full.csv"
        self.csv.write_text("product_id,product_name,crawl_status\n1,Ring A,ok\n2,,not_found\n", encoding="utf-8")

    def tearDown(self):
        self.tmp.cleanup()

    def test_upload_with_manifest(self):
        bucket = FakeBucket()
        manifest = upload_file_source(self.csv, "product_names", "run-1", self.dir / "out", GcsUploader(bucket))
        self.assertEqual(sorted(bucket.objects), ["export/run-1/_manifests/product_names.json",
                                                  "export/run-1/product_names/product_names.csv"])
        self.assertEqual(bucket.objects["export/run-1/product_names/product_names.csv"], self.csv.read_bytes())
        self.assertEqual(manifest.parts[0]["rows"], 2)
        self.assertEqual(bucket.calls[0]["content_type"], "text/csv")
        # rerun: nothing changes
        upload_file_source(self.csv, "product_names", "run-1", self.dir / "out", GcsUploader(bucket))

    def test_changed_file_same_run_stops(self):
        bucket = FakeBucket()
        upload_file_source(self.csv, "product_names", "run-1", self.dir / "out", GcsUploader(bucket))
        self.csv.write_text("product_id,product_name\n9,Other\n", encoding="utf-8")
        with self.assertRaises(ExportError):
            upload_file_source(self.csv, "product_names", "run-1", self.dir / "out", GcsUploader(bucket))

    def test_requires_product_id_column(self):
        self.csv.write_text("id,name\n1,A\n", encoding="utf-8")
        with self.assertRaises(ExportError):
            upload_file_source(self.csv, "product_names", "run-1", self.dir / "out", GcsUploader(FakeBucket()))


class NamingTests(unittest.TestCase):
    def test_object_names(self):
        self.assertEqual(part_object_name("export", "r", "summary", 7), "export/r/summary/part-00007.jsonl.gz")
        self.assertEqual(manifest_object_name("export", "r", "summary"), "export/r/_manifests/summary.json")

    def test_header_round_trip(self):
        header = build_header(SOURCE_SUMMARY, "r", "export", 10, None, "s", "1")
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "m.json"
            Manifest(header).save(path)
            self.assertEqual(Manifest.load_or_new(path, header).header, header)


if __name__ == "__main__":
    unittest.main()
