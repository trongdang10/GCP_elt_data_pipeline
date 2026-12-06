"""
Tests for the BigQuery raw-layer load (decision log [2.4], step 2.4b).

Offline only: GCS and BigQuery are replaced by small fakes that keep the
behaviour the load relies on (manifest object, object size and CRC32C,
NotFound for missing datasets / tables, WRITE_EMPTY refusing a table with
rows, job result and counts).

    python -m unittest discover -s tests -v
"""

import base64
import copy
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import google_crc32c
from google.api_core.exceptions import BadRequest, Conflict, NotFound
from google.cloud import bigquery

from gcp_data_collection import bq_load
from gcp_data_collection.bq_load import (
    SOURCE_SPECS,
    LoadError,
    build_job_config,
    ensure_dataset,
    extra_objects,
    label_value,
    load_schema,
    read_manifest,
    run_load,
    verify_objects,
)
from gcp_data_collection.export import manifest_object_name

REPO = Path(__file__).resolve().parent.parent
SCHEMA_DIR = REPO / "schemas" / "bigquery"
PROJECT = "test-project"
DATASET = "glamira_raw"
LOCATION = "europe-west1"
RUN = "20261206"
PN_COLUMNS = [f["name"] for f in json.loads((SCHEMA_DIR / "product_names.json").read_text())]


def crc_b64(data: bytes) -> str:
    return base64.b64encode(google_crc32c.Checksum(data).digest()).decode("ascii")


# =========================
# Fakes
# =========================

class FakeBlob:
    def __init__(self, name, data):
        self.name = name
        self._data = data
        self.size = len(data)
        self.crc32c = crc_b64(data)

    def download_as_bytes(self):
        return self._data


class FakeBucket:
    name = "test-bucket"

    def __init__(self):
        self.objects = {}

    def put(self, name, data):
        self.objects[name] = data

    def get_blob(self, name):
        return FakeBlob(name, self.objects[name]) if name in self.objects else None

    def list_blobs(self, prefix=""):
        return [FakeBlob(n, d) for n, d in sorted(self.objects.items()) if n.startswith(prefix)]


def make_export(bucket, source, run_id=RUN, rows=(3, 2), complete=True, prefix="export", columns=None):
    """Put parts and a manifest shaped like the ones gcp_data_collection.export writes."""
    spec = SOURCE_SPECS[source]
    parts = []
    for i, n in enumerate(rows):
        if spec.source_format == "CSV":
            obj = f"{prefix}/{run_id}/{source}/{source}.csv"
        else:
            obj = f"{prefix}/{run_id}/{source}/part-{i:05d}.jsonl.gz"
        data = f"{source}-{i}-{n}".encode()
        bucket.put(obj, data)
        part = {"part": i, "object": obj, "rows": n, "bytes": len(data), "crc32c": crc_b64(data), "uploaded": True}
        if spec.source_format == "CSV":
            part["columns"] = list(columns if columns is not None else PN_COLUMNS)
        parts.append(part)
    manifest = {
        "header": {"manifest_format": 1, "source": source, "run_id": run_id, "prefix": prefix,
                   "format": spec.manifest_format},
        "complete": complete,
        "parts": parts,
        "totals": {"parts": len(parts), "rows": sum(rows), "bytes": sum(p["bytes"] for p in parts)},
    }
    write_manifest(bucket, manifest)
    return manifest


def write_manifest(bucket, manifest):
    h = manifest["header"]
    bucket.put(manifest_object_name(h["prefix"], h["run_id"], h["source"]), json.dumps(manifest).encode())


class FakeDataset:
    def __init__(self, ref, location):
        self.ref = ref
        self.location = location


class FakeTable:
    def __init__(self, num_rows=0, num_bytes=0, labels=None, description=None):
        self.num_rows = num_rows
        self.num_bytes = num_bytes
        self.labels = labels
        self.description = description


class FakeJob:
    def __init__(self, client, uris, table_ref, config, write_rows, fail):
        self.job_id = "load_test_1"
        self._client = client
        self._uris = uris
        self._table_ref = table_ref
        self._config = config
        self._write_rows = write_rows
        self._fail = fail
        self.errors = None
        self.output_rows = None
        self.input_files = len(uris)
        self.input_file_bytes = 100
        self.started = datetime(2026, 12, 6, 20, 0, 0, tzinfo=timezone.utc)
        self.ended = self.started + timedelta(seconds=7.5)

    def result(self):
        if self._fail:
            self.errors = [{"reason": "invalid", "message": "test failure"}]
            raise BadRequest("load failed (test)")
        table = self._client.tables.get(self._table_ref)
        if (self._config.write_disposition == bigquery.WriteDisposition.WRITE_EMPTY
                and table is not None and table.num_rows):
            raise Conflict("table not empty (test)")
        # BigQuery: a load job may set a description only when it creates the table; for an existing table a
        # different description fails the job ("does not match existing description", step 2.5d T4).
        desc = self._config.destination_table_description
        if table is not None and desc is not None and desc != table.description:
            raise BadRequest("Description provided for destination table does not match existing description")
        self.output_rows = self._write_rows
        # A load keeps an existing table's labels and description; a new table starts without labels.
        self._client.tables[self._table_ref] = FakeTable(
            self._client.table_rows_after or self._write_rows, 999,
            labels=table.labels if table is not None else None,
            description=table.description if table is not None else desc)
        return self


class FakeBQ:
    def __init__(self, datasets=None, tables=None, write_rows=5, fail=False, table_rows_after=None):
        self.datasets = dict(datasets or {})
        self.tables = dict(tables or {})
        self.write_rows = write_rows
        self.fail = fail
        self.table_rows_after = table_rows_after
        self.created = []
        self.loads = []
        self.updates = []

    def get_dataset(self, ref):
        if ref not in self.datasets:
            raise NotFound("dataset (test)")
        return self.datasets[ref]

    def create_dataset(self, ds):
        self.created.append(ds)
        self.datasets[f"{ds.project}.{ds.dataset_id}"] = FakeDataset(ds, ds.location)
        return ds

    def get_table(self, ref):
        if ref not in self.tables:
            raise NotFound("table (test)")
        return self.tables[ref]

    def load_table_from_uri(self, uris, table_ref, job_config=None, location=None, job_id_prefix=None):
        self.loads.append({"uris": list(uris), "table": table_ref, "config": job_config, "location": location,
                           "job_id_prefix": job_id_prefix})
        return FakeJob(self, uris, table_ref, job_config, self.write_rows, self.fail)

    def update_table(self, table, fields):
        self.updates.append((table, list(fields)))
        return table


DS_REF = f"{PROJECT}.{DATASET}"


def load(client, bucket, source="summary", **kw):
    args = dict(client=client, bucket=bucket, project=PROJECT, dataset=DATASET, location=LOCATION, source=source,
                run_id=RUN, prefix="export", schema_path=SCHEMA_DIR / f"{source}.json")
    args.update(kw)
    return run_load(**args)


# =========================
# Schema files
# =========================

class SchemaFileTests(unittest.TestCase):
    def test_repo_schemas_parse_and_convert(self):
        counts = {}
        for source in SOURCE_SPECS:
            fields = load_schema(SCHEMA_DIR / f"{source}.json")
            sf = bq_load.to_schema_fields(fields)
            counts[source] = len(sf)
            self.assertEqual([f.to_api_repr()["name"] for f in sf], [f["name"] for f in fields])
        self.assertEqual(counts, {"summary": 32, "ip_locations": 8, "product_names": 16})

    def test_summary_schema_decisions(self):
        fields = {f["name"]: f for f in load_schema(SCHEMA_DIR / "summary.json")}
        self.assertEqual(fields["option"]["type"], "JSON")
        cart = fields["cart_products"]
        self.assertEqual((cart["type"], cart["mode"]), ("RECORD", "REPEATED"))
        sub = {f["name"]: f["type"] for f in cart["fields"]}
        self.assertEqual(sub, {"product_id": "INT64", "amount": "INT64", "price": "STRING", "currency": "STRING",
                               "option": "JSON"})
        for name in ("order_id", "utm_source", "utm_medium", "recommendation_product_position",
                     "email_address", "ip", "device_id", "user_id_db"):
            self.assertEqual(fields[name]["type"], "STRING", name)
        self.assertEqual(fields["time_stamp"]["type"], "INT64")
        self.assertEqual(fields["is_paypal"]["type"], "BOOL")
        self.assertIn("collection", fields)  # clustering field must exist

    def test_bad_schemas_rejected(self):
        bad = {
            "not_list": {"name": "a", "type": "STRING"},
            "empty": [],
            "unknown_type": [{"name": "a", "type": "TEXT"}],
            "bad_mode": [{"name": "a", "type": "STRING", "mode": "OPTIONAL"}],
            "no_name": [{"type": "STRING"}],
            "duplicate_case": [{"name": "a", "type": "STRING"}, {"name": "A", "type": "STRING"}],
            "record_without_fields": [{"name": "r", "type": "RECORD", "mode": "REPEATED"}],
            "fields_on_scalar": [{"name": "s", "type": "STRING", "fields": [{"name": "x", "type": "STRING"}]}],
            "nested_unknown": [{"name": "r", "type": "RECORD", "fields": [{"name": "x", "type": "TEXT"}]}],
        }
        with tempfile.TemporaryDirectory() as tmp:
            for case, content in bad.items():
                path = Path(tmp) / f"{case}.json"
                path.write_text(json.dumps(content))
                with self.subTest(case=case), self.assertRaises(LoadError):
                    load_schema(path)
            broken = Path(tmp) / "broken.json"
            broken.write_text("[{")
            with self.assertRaises(LoadError):
                load_schema(broken)
            with self.assertRaises(LoadError):
                load_schema(Path(tmp) / "missing.json")


# =========================
# Manifest and objects
# =========================

class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.bucket = FakeBucket()

    def test_good_manifest(self):
        make_export(self.bucket, "summary")
        m = read_manifest(self.bucket, "export", RUN, "summary")
        self.assertEqual(bq_load.manifest_rows(m), 5)
        self.assertEqual(verify_objects(self.bucket, m), [
            "gs://test-bucket/export/20261206/summary/part-00000.jsonl.gz",
            "gs://test-bucket/export/20261206/summary/part-00001.jsonl.gz",
        ])

    def test_missing_manifest(self):
        with self.assertRaisesRegex(LoadError, "not found"):
            read_manifest(self.bucket, "export", RUN, "summary")

    def test_manifest_not_json(self):
        self.bucket.put(manifest_object_name("export", RUN, "summary"), b"{")
        with self.assertRaisesRegex(LoadError, "not JSON"):
            read_manifest(self.bucket, "export", RUN, "summary")

    def test_incomplete(self):
        make_export(self.bucket, "summary", complete=False)
        with self.assertRaisesRegex(LoadError, "not complete"):
            read_manifest(self.bucket, "export", RUN, "summary")

    def test_header_mismatch(self):
        for key, value in (("source", "ip_locations"), ("run_id", "other"), ("prefix", "x"), ("format", "csv")):
            m = make_export(self.bucket, "summary")
            m["header"][key] = value
            self.bucket.put(manifest_object_name("export", RUN, "summary"), json.dumps(m).encode())
            with self.subTest(key=key), self.assertRaisesRegex(LoadError, key):
                read_manifest(self.bucket, "export", RUN, "summary")

    def test_part_not_uploaded(self):
        m = make_export(self.bucket, "summary")
        m["parts"][1]["uploaded"] = False
        write_manifest(self.bucket, m)
        with self.assertRaisesRegex(LoadError, "not uploaded"):
            read_manifest(self.bucket, "export", RUN, "summary")

    def test_part_outside_run_folder(self):
        m = make_export(self.bucket, "summary")
        m["parts"][0]["object"] = "export/other/summary/part-00000.jsonl.gz"
        write_manifest(self.bucket, m)
        with self.assertRaisesRegex(LoadError, "outside"):
            read_manifest(self.bucket, "export", RUN, "summary")

    def test_no_parts(self):
        m = make_export(self.bucket, "summary")
        m["parts"] = []
        m["totals"]["rows"] = 0
        write_manifest(self.bucket, m)
        with self.assertRaisesRegex(LoadError, "no parts"):
            read_manifest(self.bucket, "export", RUN, "summary")

    def test_totals_mismatch(self):
        m = make_export(self.bucket, "summary")
        m["totals"]["rows"] = 6
        write_manifest(self.bucket, m)
        with self.assertRaisesRegex(LoadError, "totals.rows"):
            read_manifest(self.bucket, "export", RUN, "summary")

    def test_object_missing_size_crc(self):
        m = make_export(self.bucket, "summary")
        name = m["parts"][1]["object"]
        data = self.bucket.objects[name]

        del self.bucket.objects[name]
        with self.assertRaisesRegex(LoadError, "missing"):
            verify_objects(self.bucket, m)

        self.bucket.put(name, data + b"x")
        with self.assertRaisesRegex(LoadError, "bytes"):
            verify_objects(self.bucket, m)

        self.bucket.put(name, bytes(reversed(data)))  # same size, other content
        with self.assertRaisesRegex(LoadError, "CRC32C"):
            verify_objects(self.bucket, m)

    def test_extra_objects_listed_not_loaded(self):
        m = make_export(self.bucket, "summary")
        self.bucket.put("export/20261206/summary/stray.jsonl.gz", b"stray")
        self.bucket.put("export/20261206/summary_old/part-00000.jsonl.gz", b"other folder")
        self.assertEqual(extra_objects(self.bucket, m), ["export/20261206/summary/stray.jsonl.gz"])
        client = FakeBQ()
        result = load(client, self.bucket)
        self.assertEqual(result["objects_not_in_manifest"], 1)
        self.assertNotIn("gs://test-bucket/export/20261206/summary/stray.jsonl.gz", client.loads[0]["uris"])

    def test_csv_columns_must_match_schema(self):
        make_export(self.bucket, "product_names", rows=(4,),
                    columns=PN_COLUMNS[1:2] + PN_COLUMNS[:1] + PN_COLUMNS[2:])
        with self.assertRaisesRegex(LoadError, "CSV header"):
            load(FakeBQ(write_rows=4), self.bucket, source="product_names")

    def test_manifest_path_matches_export(self):
        self.assertEqual(manifest_object_name("export", RUN, "summary"), "export/20261206/_manifests/summary.json")


# =========================
# Dataset and job config
# =========================

class DatasetTests(unittest.TestCase):
    def test_created_when_missing(self):
        client = FakeBQ()
        self.assertEqual(ensure_dataset(client, DS_REF, LOCATION, create=True), "created")
        ds = client.created[0]
        self.assertEqual((ds.project, ds.dataset_id, ds.location), (PROJECT, DATASET, LOCATION))
        self.assertTrue(ds.description)
        self.assertEqual(ds.access_entries, [])  # ACL left to BigQuery defaults, not set by the script

    def test_not_created_when_check_only(self):
        client = FakeBQ()
        self.assertEqual(ensure_dataset(client, DS_REF, LOCATION, create=False), "missing")
        self.assertEqual(client.created, [])

    def test_location(self):
        self.assertEqual(ensure_dataset(FakeBQ({DS_REF: FakeDataset(DS_REF, "EUROPE-WEST1")}), DS_REF, LOCATION,
                                        create=True), "exists")
        with self.assertRaisesRegex(LoadError, "expected europe-west1"):
            ensure_dataset(FakeBQ({DS_REF: FakeDataset(DS_REF, "EU")}), DS_REF, LOCATION, create=True)


class JobConfigTests(unittest.TestCase):
    def config(self, source, replace=False):
        fields = load_schema(SCHEMA_DIR / f"{source}.json")
        return build_job_config(SOURCE_SPECS[source], fields, replace, {"source": source})

    def test_defaults(self):
        c = self.config("summary")
        self.assertEqual(c.write_disposition, bigquery.WriteDisposition.WRITE_EMPTY)
        self.assertEqual(c.create_disposition, bigquery.CreateDisposition.CREATE_IF_NEEDED)
        self.assertEqual(c.max_bad_records, 0)
        self.assertIs(c.ignore_unknown_values, False)
        self.assertIs(c.autodetect, False)
        self.assertEqual(c.source_format, "NEWLINE_DELIMITED_JSON")
        self.assertEqual(c.clustering_fields, ["collection"])
        self.assertIsNone(c.skip_leading_rows)
        self.assertEqual(len(c.schema), 32)
        self.assertIsNone(c.destination_table_description)  # set by tables.update after the job (2.5d T4)
        self.assertEqual(c.labels, {"source": "summary"})

    def test_replace(self):
        self.assertEqual(self.config("summary", replace=True).write_disposition,
                         bigquery.WriteDisposition.WRITE_TRUNCATE)

    def test_other_sources(self):
        ip = self.config("ip_locations")
        self.assertIsNone(ip.clustering_fields)
        self.assertEqual(ip.source_format, "NEWLINE_DELIMITED_JSON")
        pn = self.config("product_names")
        self.assertEqual(pn.source_format, "CSV")
        self.assertEqual(pn.skip_leading_rows, 1)
        self.assertIsNone(pn.clustering_fields)

    def test_label_value(self):
        self.assertEqual(label_value("Sample.01"), "sample_01")
        self.assertEqual(len(label_value("a" * 80)), 63)


# =========================
# run_load
# =========================

class RunLoadTests(unittest.TestCase):
    def setUp(self):
        self.bucket = FakeBucket()
        make_export(self.bucket, "summary")

    def test_success(self):
        client = FakeBQ()
        r = load(client, self.bucket)
        self.assertEqual(r["status"], "ok")
        self.assertEqual(r["dataset"], "created")
        self.assertEqual((r["manifest_rows"], r["output_rows"], r["table_rows"]), (5, 5, 5))
        self.assertEqual(r["job_duration_s"], 7.5)
        call = client.loads[0]
        self.assertEqual(call["table"], f"{DS_REF}.summary")
        self.assertEqual(call["location"], LOCATION)
        self.assertEqual(len(call["uris"]), 2)
        self.assertEqual(call["config"].write_disposition, bigquery.WriteDisposition.WRITE_EMPTY)
        table, fields = client.updates[0]
        self.assertEqual(fields, ["labels", "description"])
        self.assertEqual(table.labels, {"export_run": "20261206", "source": "summary"})
        self.assertIn("20261206", table.description)
        self.assertIn("scripts/12_load_to_bigquery.py", table.description)
        self.assertIs(client.tables[f"{DS_REF}.summary"], table)

    def test_table_with_rows_needs_replace(self):
        old = FakeTable(7, labels={"export_run": "20261205", "source": "summary"},
                        description="Raw summary from export run 20261205 (...)")
        client = FakeBQ({DS_REF: FakeDataset(DS_REF, LOCATION)}, {f"{DS_REF}.summary": old})
        with self.assertRaisesRegex(LoadError, "already holds 7 rows"):
            load(client, self.bucket)
        self.assertEqual(client.loads, [])
        r = load(client, self.bucket, replace=True)
        self.assertEqual(r["status"], "ok")
        self.assertEqual(r["table_rows_before"], 7)
        self.assertEqual(client.loads[0]["config"].write_disposition, bigquery.WriteDisposition.WRITE_TRUNCATE)
        table = client.tables[f"{DS_REF}.summary"]
        self.assertEqual(table.labels["export_run"], "20261206")
        self.assertIn("export run 20261206", table.description)

    def test_fake_rejects_a_new_description_on_an_existing_table(self):
        """Guards the fake itself: it must fail like BigQuery did in step 2.5d T4."""
        client = FakeBQ({DS_REF: FakeDataset(DS_REF, LOCATION)}, {f"{DS_REF}.summary": FakeTable(7, description="a")})
        config = bigquery.LoadJobConfig(write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
        config.destination_table_description = "b"
        with self.assertRaises(BadRequest):
            client.load_table_from_uri(["gs://x/y"], f"{DS_REF}.summary", job_config=config).result()

    def test_empty_existing_table_loads_without_replace(self):
        client = FakeBQ({DS_REF: FakeDataset(DS_REF, LOCATION)}, {f"{DS_REF}.summary": FakeTable(0)})
        self.assertEqual(load(client, self.bucket)["status"], "ok")

    def test_row_mismatch(self):
        r = load(FakeBQ(write_rows=4), self.bucket)
        self.assertEqual(r["status"], "row_mismatch")
        r = load(FakeBQ(table_rows_after=6), self.bucket)
        self.assertEqual(r["status"], "row_mismatch")
        r = load(FakeBQ(write_rows=4, table_rows_after=5), self.bucket)  # table right, job count wrong
        self.assertEqual(r["status"], "row_mismatch")

    def test_job_failure(self):
        client = FakeBQ(fail=True)
        with self.assertRaisesRegex(LoadError, "load_test_1"):
            load(client, self.bucket)
        self.assertEqual(client.updates, [])

    def test_check_only_writes_nothing(self):
        client = FakeBQ()
        r = load(client, self.bucket, check_only=True)
        self.assertEqual((r["status"], r["dataset"]), ("checked", "missing"))
        self.assertEqual((client.created, client.loads, client.updates), ([], [], []))

    def test_check_only_reports_table_with_rows(self):
        client = FakeBQ({DS_REF: FakeDataset(DS_REF, LOCATION)}, {f"{DS_REF}.summary": FakeTable(7)})
        with self.assertRaisesRegex(LoadError, "already holds"):
            load(client, self.bucket, check_only=True)
        self.assertEqual(load(client, self.bucket, check_only=True, replace=True)["status"], "checked")

    def test_bad_run_id_and_source(self):
        with self.assertRaises(ValueError):
            load(FakeBQ(), self.bucket, run_id="../x")
        with self.assertRaisesRegex(LoadError, "unknown source"):
            load(FakeBQ(), self.bucket, source="orders")

    def test_failing_check_stops_before_bigquery(self):
        m = json.loads(self.bucket.objects[manifest_object_name("export", RUN, "summary")])
        m["complete"] = False
        write_manifest(self.bucket, m)
        client = FakeBQ()
        with self.assertRaises(LoadError):
            load(client, self.bucket)
        self.assertEqual((client.created, client.loads), ([], []))

    def test_product_names_csv(self):
        make_export(self.bucket, "product_names", rows=(4,))
        client = FakeBQ(write_rows=4)
        r = load(client, self.bucket, source="product_names")
        self.assertEqual(r["status"], "ok")
        self.assertEqual(client.loads[0]["uris"], ["gs://test-bucket/export/20261206/product_names/product_names.csv"])
        self.assertEqual(client.loads[0]["config"].skip_leading_rows, 1)

    def test_summary_is_reproducible_input(self):
        r1 = load(FakeBQ(), self.bucket, check_only=True)
        r2 = load(FakeBQ(), copy.deepcopy(self.bucket), check_only=True)
        self.assertEqual(r1["schema_sha256"], r2["schema_sha256"])
        self.assertEqual(r1["manifest_bytes"], r2["manifest_bytes"])


# =========================
# Cloud Function: manifest events
# =========================

SANDBOX = "glamira_sandbox"
SB_REF = f"{PROJECT}.{SANDBOX}"


def event(client, bucket, name, event_bucket=None):
    return bq_load.handle_manifest_event(client, bucket, event_bucket or bucket.name, name, project=PROJECT,
                                         location=LOCATION, raw_dataset=DATASET, sandbox_dataset=SANDBOX,
                                         prefix="export", schema_dir=SCHEMA_DIR)


class RoutingTests(unittest.TestCase):
    def test_parse_manifest_object(self):
        p = bq_load.parse_manifest_object
        self.assertEqual(p("export/20261206/_manifests/summary.json", "export"), ("20261206", "summary"))
        self.assertEqual(p("export/sample-02/_manifests/product_names.json", "export"), ("sample-02", "product_names"))
        for name in ("export/20261206/summary/part-00000.jsonl.gz",       # data part
                     "export/20261206/_manifests/orders.json",            # unknown source
                     "export/20261206/_manifests/summary.json.tmp",
                     "other/20261206/_manifests/summary.json",            # other prefix
                     "export/a/b/_manifests/summary.json",                # nested
                     "export/-bad/_manifests/summary.json",               # invalid run id
                     "xexport/20261206/_manifests/summary.json", ""):
            self.assertIsNone(p(name, "export"), name)

    def test_target_dataset(self):
        t = lambda r: bq_load.target_dataset(r, DATASET, SANDBOX)  # noqa: E731
        for run in ("20261206", "20261206-r2", "20261206-r2-b"):
            self.assertEqual(t(run), DATASET, run)
        for run in ("sample-01", "sample-02-x"):
            self.assertEqual(t(run), SANDBOX, run)
        for run in ("2026120", "202612060", "20261206_r2", "20261206-R2", "Sample-01", "sample", "test-01", "x"):
            self.assertIsNone(t(run), run)

    def test_decide(self):
        d = bq_load.decide
        self.assertEqual(d(None, None, "20261206", False), "load")
        self.assertEqual(d(0, "20261205", "20261206", False), "load")
        self.assertEqual(d(5, "20261206", "20261206", False), "skip")
        self.assertEqual(d(5, "20261206", "20261207", False), "replace")
        self.assertEqual(d(5, "20261206", "20261206-r2", False), "replace")
        self.assertEqual(d(5, "20261206-r2", "20261207", False), "replace")
        self.assertEqual(d(5, "20261207", "20261206", False), "refuse")
        self.assertEqual(d(5, "20261206-r2", "20261206", False), "refuse")
        self.assertEqual(d(5, None, "20261206", False), "refuse")       # rows of unknown origin
        self.assertEqual(d(5, "sample-03", "sample-02", True), "replace")  # sandbox: newest event wins
        self.assertEqual(d(5, "sample-02", "sample-02", True), "skip")
        self.assertEqual(d(None, None, "sample-02", True), "load")


class ManifestEventTests(unittest.TestCase):
    def setUp(self):
        self.bucket = FakeBucket()
        self.ds = {DS_REF: FakeDataset(DS_REF, LOCATION), SB_REF: FakeDataset(SB_REF, LOCATION)}

    def test_ignores_non_manifest_and_other_bucket(self):
        make_export(self.bucket, "summary")
        client = FakeBQ(self.ds)
        r = event(client, self.bucket, "export/20261206/summary/part-00000.jsonl.gz")
        self.assertEqual((r["action"], r["reason"]), ("ignored", "not a manifest"))
        r = event(client, self.bucket, "export/20261206/_manifests/summary.json", event_bucket="other-bucket")
        self.assertEqual((r["action"], r["reason"]), ("ignored", "other bucket"))
        self.assertEqual(client.loads, [])

    def test_ignores_unknown_run_pattern(self):
        make_export(self.bucket, "summary", run_id="test-01")
        client = FakeBQ(self.ds)
        r = event(client, self.bucket, "export/test-01/_manifests/summary.json")
        self.assertEqual(r["action"], "ignored")
        self.assertEqual(client.loads, [])

    def test_first_load_into_raw(self):
        make_export(self.bucket, "summary")
        client = FakeBQ(self.ds)
        r = event(client, self.bucket, "export/20261206/_manifests/summary.json")
        self.assertEqual(r["action"], "load")
        self.assertEqual(r["load"]["status"], "ok")
        self.assertEqual(client.loads[0]["table"], f"{DS_REF}.summary")
        self.assertEqual(client.loads[0]["config"].write_disposition, bigquery.WriteDisposition.WRITE_EMPTY)
        self.assertEqual(client.created, [])

    def test_same_run_skipped(self):
        make_export(self.bucket, "summary")
        client = FakeBQ(self.ds, {f"{DS_REF}.summary": FakeTable(5, labels={"export_run": "20261206"})})
        r = event(client, self.bucket, "export/20261206/_manifests/summary.json")
        self.assertEqual(r["action"], "skip")
        self.assertEqual(client.loads, [])

    def test_newer_run_replaces(self):
        make_export(self.bucket, "summary", run_id="20261207")
        client = FakeBQ(self.ds, {f"{DS_REF}.summary": FakeTable(9, labels={"export_run": "20261206"},
                                                                  description="Raw summary from export run 20261206")})
        r = event(client, self.bucket, "export/20261207/_manifests/summary.json")
        self.assertEqual(r["action"], "replace")
        self.assertEqual(client.loads[0]["config"].write_disposition, bigquery.WriteDisposition.WRITE_TRUNCATE)
        self.assertEqual(r["load"]["status"], "ok")
        table = client.tables[f"{DS_REF}.summary"]
        self.assertEqual(table.labels["export_run"], "20261207")
        self.assertIn("export run 20261207", table.description)
        self.assertIn("Cloud Function bq-gcs-loader", table.description)
        # the same manifest again is now a skip
        self.assertEqual(event(client, self.bucket, "export/20261207/_manifests/summary.json")["action"], "skip")

    def test_older_run_and_unlabeled_rows_refused(self):
        make_export(self.bucket, "summary", run_id="20261205")
        client = FakeBQ(self.ds, {f"{DS_REF}.summary": FakeTable(9, labels={"export_run": "20261206"})})
        self.assertEqual(event(client, self.bucket, "export/20261205/_manifests/summary.json")["action"], "refuse")
        client = FakeBQ(self.ds, {f"{DS_REF}.summary": FakeTable(9, labels=None)})
        self.assertEqual(event(client, self.bucket, "export/20261205/_manifests/summary.json")["action"], "refuse")
        self.assertEqual(client.loads, [])

    def test_sample_goes_to_sandbox(self):
        make_export(self.bucket, "product_names", run_id="sample-02", rows=(4,))
        client = FakeBQ(self.ds, {f"{SB_REF}.product_names": FakeTable(3, labels={"export_run": "sample-03"},
                                                                       description="from sample-03")},
                        write_rows=4)
        r = event(client, self.bucket, "export/sample-02/_manifests/product_names.json")
        self.assertEqual(r["action"], "replace")
        self.assertEqual(client.loads[0]["table"], f"{SB_REF}.product_names")
        self.assertEqual(r["load"]["status"], "ok")

    def test_missing_dataset_not_created(self):
        make_export(self.bucket, "summary")
        client = FakeBQ({})
        with self.assertRaisesRegex(LoadError, "does not exist"):
            event(client, self.bucket, "export/20261206/_manifests/summary.json")
        self.assertEqual((client.created, client.loads), ([], []))

    def test_incomplete_export_not_loaded(self):
        m = make_export(self.bucket, "summary")
        m["complete"] = False
        write_manifest(self.bucket, m)
        client = FakeBQ(self.ds)
        with self.assertRaisesRegex(LoadError, "not complete"):
            event(client, self.bucket, "export/20261206/_manifests/summary.json")
        self.assertEqual(client.loads, [])


if __name__ == "__main__":
    unittest.main()
