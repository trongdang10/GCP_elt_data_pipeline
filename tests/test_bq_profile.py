"""
Tests for the raw-layer column profile (decision log [2.6], step 2.6b).

Offline only: BigQuery is replaced by a small fake that keeps what the
profile relies on (table schema / labels / rows, dry-run bytes, query
results keyed by the aliases m0, m1, ..., NotFound for a missing dataset or
table, load job output rows). The SQL itself is checked against BigQuery
with dry runs, outside these tests.

    python -m unittest discover -s tests -v
"""

import json
import re
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from gcp_data_collection import bq_profile as bp
from gcp_data_collection.bq_profile import (
    ALL_GROUP,
    CLASSIFICATION,
    GENERAL,
    SENSITIVE,
    Column,
    ProfileError,
    build_queries,
    classify,
    column_measures,
    dry_run_plans,
    ensure_audit_table,
    flatten_fields,
    load_profile_schema,
    plan_table,
    profile_tables,
    rows_from_result,
    schema_differences,
    tables_in_run,
    unclassified_columns,
    write_rows,
)

REPO = Path(__file__).resolve().parent.parent
SCHEMA_DIR = REPO / "schemas" / "bigquery"
PROFILE_SCHEMA_PATH = SCHEMA_DIR / "glamira_audit" / "column_profile.json"
PROJECT = "test-project"
DATASET = "glamira_raw"
LOCATION = "europe-west1"
VALUE_MEASURES = {"top_values", "min_value", "max_value"}


def schema(table):
    return json.loads((SCHEMA_DIR / f"{table}.json").read_text())


def columns(table):
    return flatten_fields(schema(table))


# =========================
# Fakes
# =========================

class FakeTable:
    def __init__(self, fields, labels=None, num_rows=0):
        self.schema = [bigquery.SchemaField.from_api_repr(f) for f in fields]
        self.labels = labels
        self.num_rows = num_rows


class FakeJob:
    def __init__(self, rows=None, bytes_processed=0, output_rows=None, job_id="job_1"):
        self._rows = rows or []
        self.job_id = job_id
        self.total_bytes_processed = bytes_processed
        self.total_bytes_billed = bytes_processed
        self.slot_millis = 100
        self.output_rows = output_rows
        self.started = datetime(2026, 12, 6, 22, 0, 0, tzinfo=timezone.utc)
        self.ended = self.started + timedelta(seconds=2)

    def result(self):
        return list(self._rows)


def fake_result(sql, groups=(ALL_GROUP,)):
    """One result row per group: every measure 1, top values as a list, group_rows 10."""
    tops = set(re.findall(r"APPROX_TOP_COUNT\(.*\) AS (m\d+)", sql))
    rows = []
    for g in groups:
        row = {"collection_group": g, "group_rows": 10}
        for alias in re.findall(r" AS (m\d+)", sql):
            row[alias] = [{"value": 7, "count": 3}, {"value": None, "count": 2}] if alias in tops else 1
        rows.append(row)
    return rows


class FakeBQ:
    def __init__(self, tables=None, datasets=None, dry_bytes=100, groups=(ALL_GROUP,), runs=None,
                 output_rows=None):
        self.tables = dict(tables or {})
        self.datasets = dict(datasets or {})
        self.dry_bytes = dry_bytes
        self.groups = groups
        self.runs = runs            # rows of tables_in_run; None = audit table missing
        self.output_rows = output_rows
        self.dry_runs = []
        self.queries = []
        self.loads = []
        self.created_datasets = []
        self.created_tables = []

    def get_table(self, ref):
        if ref not in self.tables:
            raise NotFound("table (test)")
        return self.tables[ref]

    def get_dataset(self, ref):
        if ref not in self.datasets:
            raise NotFound("dataset (test)")
        return self.datasets[ref]

    def create_dataset(self, ds):
        self.created_datasets.append(ds)
        self.datasets[f"{ds.project}.{ds.dataset_id}"] = ds
        return ds

    def create_table(self, table):
        self.created_tables.append(table)
        self.tables[f"{table.project}.{table.dataset_id}.{table.table_id}"] = table
        return table

    def query(self, sql, job_config=None):
        if job_config is not None and job_config.dry_run:
            self.dry_runs.append(sql)
            return FakeJob(bytes_processed=self.dry_bytes)
        self.queries.append((sql, job_config))
        if "@run_id" in sql:
            if self.runs is None:
                raise NotFound("audit table (test)")
            return FakeJob(rows=[{"t": t} for t in self.runs])
        return FakeJob(rows=fake_result(sql, self.groups), bytes_processed=self.dry_bytes,
                       job_id=f"job_{len(self.queries)}")

    def load_table_from_json(self, rows, ref, job_config=None):
        self.loads.append({"rows": list(rows), "ref": ref, "config": job_config})
        return FakeJob(output_rows=len(rows) if self.output_rows is None else self.output_rows, job_id="load_1")


# =========================
# Classification
# =========================

class ClassificationTest(unittest.TestCase):
    def test_every_schema_column_is_classified(self):
        for table in ("summary", "ip_locations", "product_names"):
            with self.subTest(table=table):
                self.assertEqual(unclassified_columns(table, columns(table)), [])

    def test_classification_has_no_stale_columns(self):
        for table in ("summary", "ip_locations", "product_names"):
            with self.subTest(table=table):
                paths = {c.path for c in columns(table)}
                self.assertEqual(sorted(set(CLASSIFICATION[table]) - paths), [])

    def test_unknown_column_and_table_are_sensitive(self):
        self.assertEqual(classify("summary", "new_column"), SENSITIVE)
        self.assertEqual(classify("other_table", "x"), SENSITIVE)
        for t in ("STRING", "INT64", "FLOAT64", "TIMESTAMP"):
            col = Column("new_column", "new_column", t, "NULLABLE")
            names = {m for m, _ in column_measures("summary", col, "t.`new_column`")}
            self.assertIn("non_null_count", names)
            self.assertFalse(VALUE_MEASURES & names, t)

    def test_sensitive_columns_from_data_dictionary(self):
        for table, cols in {
            "summary": ("_id", "device_id", "user_id_db", "email_address", "ip", "user_agent",
                        "current_url", "referrer_url", "key_search", "order_id"),
            "ip_locations": ("_id", "region", "city"),
        }.items():
            for c in cols:
                self.assertEqual(classify(table, c), SENSITIVE, f"{table}.{c}")
        self.assertTrue(all(v == GENERAL for v in CLASSIFICATION["product_names"].values()))

    def test_no_values_for_sensitive_columns_in_any_query(self):
        for table in ("summary", "ip_locations", "product_names"):
            for q in build_queries(table, f"{PROJECT}.{DATASET}.{table}", columns(table)):
                for _, path, measure in q.plan:
                    if classify(table, path) == SENSITIVE:
                        self.assertNotIn(measure, VALUE_MEASURES, f"{table}.{path}")


# =========================
# Measures and SQL
# =========================

def measures(table, path):
    col = next(c for c in columns(table) if c.path == path)
    return dict(column_measures(table, col, "X"))


class MeasureTest(unittest.TestCase):
    def test_string_measures_and_type_consistency(self):
        m = measures("summary", "order_id")
        for name in ("non_null_count", "empty_string_count", "distinct_count", "min_length", "max_length",
                     "int_castable_count", "float_castable_count", "bool_castable_count"):
            self.assertIn(name, m)
        self.assertEqual(m["empty_string_count"], "COUNTIF(X = '')")
        self.assertEqual(m["distinct_count"], "COUNT(DISTINCT X)")   # exact, not APPROX (S5)
        self.assertEqual(m["int_castable_count"], "COUNTIF(SAFE_CAST(X AS INT64) IS NOT NULL)")
        self.assertNotIn("top_values", m)

    def test_general_string_gets_top_values(self):
        self.assertEqual(measures("summary", "currency")["top_values"], "APPROX_TOP_COUNT(X, 10)")

    def test_every_top_values_column_suppresses_small_cells_in_bigquery(self):
        self.assertEqual(bp.MIN_TOP_COUNT, 100)
        for table in ("summary", "ip_locations", "product_names"):
            for q in build_queries(table, f"p.d.{table}", columns(table)):
                tops = [a for a, _, m in q.plan if m == "top_values"]
                if not tops:
                    self.assertTrue(q.sql.startswith("SELECT\n"), f"{table} {q.kind}")
                    continue
                self.assertTrue(q.sql.startswith("SELECT * REPLACE ("), f"{table} {q.kind}")
                for a in tops:
                    self.assertIn(f"ARRAY(SELECT AS STRUCT v.value, v.count FROM UNNEST({a}) AS v "
                                  f"WHERE v.count >= 100 ORDER BY v.count DESC) AS {a}", q.sql)

    def test_pseudonym_check_only_on_pseudonym_columns(self):
        for path in ("email_address", "ip", "device_id", "user_id_db"):
            self.assertIn("REGEXP_CONTAINS(X, r'^[0-9a-f]{64}$')", measures("summary", path)["pseudonym_format_count"])
        self.assertIn("pseudonym_format_count", measures("ip_locations", "_id"))
        self.assertNotIn("pseudonym_format_count", measures("summary", "_id"))
        self.assertNotIn("pseudonym_format_count", measures("summary", "user_agent"))

    def test_numeric_min_max_cast_after_aggregation(self):
        m = measures("summary", "time_stamp")
        self.assertEqual(m["min_value"], "CAST(MIN(X) AS STRING)")
        self.assertEqual(m["max_value"], "CAST(MAX(X) AS STRING)")
        self.assertEqual(m["top_values"], "APPROX_TOP_COUNT(CAST(X AS STRING), 10)")

    def test_timestamp_has_min_max_but_no_top_values(self):
        m = measures("ip_locations", "lookup_at")
        self.assertIn("min_value", m)
        self.assertNotIn("top_values", m)

    def test_bool_measures(self):
        m = measures("summary", "is_paypal")
        self.assertEqual(m["true_count"], "COUNTIF(X)")
        self.assertEqual(m["false_count"], "COUNTIF(NOT X)")

    def test_json_measures(self):
        m = measures("summary", "option")
        for jt in bp.JSON_TYPES:
            self.assertEqual(m[f"json_{jt}"], f"COUNTIF(JSON_TYPE(X) = '{jt}')")
        self.assertEqual(m["distinct_count"], "COUNT(DISTINCT TO_JSON_STRING(X))")
        self.assertFalse(any("SAFE_CAST" in e for e in m.values()))

    def test_repeated_record_measures(self):
        m = measures("summary", "cart_products")
        self.assertEqual(set(m), {"non_null_count", "array_empty_count", "array_element_count", "array_max_length"})


class QueryTest(unittest.TestCase):
    def test_summary_groups_by_collection_and_unnests_cart_products(self):
        qs = build_queries("summary", "p.d.summary", columns("summary"))
        self.assertEqual([q.kind for q in qs], ["columns", "unnest:cart_products"])
        for q in qs:
            self.assertIn("GROUP BY GROUPING SETS ((t.`collection`), ())", q.sql)
            self.assertIn("IF(GROUPING(t.`collection`) = 1, '__all__', "
                          "COALESCE(CAST(t.`collection` AS STRING), '__null__'))", q.sql)
        self.assertIn("FROM `p.d.summary` AS t\n", qs[0].sql)
        self.assertTrue(qs[0].sql.startswith("SELECT * REPLACE ("))   # top values filtered around the query
        self.assertTrue(qs[0].sql.endswith("\n)"))
        self.assertIn("FROM `p.d.summary` AS t, UNNEST(t.`cart_products`) AS e", qs[1].sql)
        self.assertIn("e.`price`", qs[1].sql)
        self.assertEqual({p for _, p, _ in qs[1].plan},
                         {"cart_products.product_id", "cart_products.amount", "cart_products.price",
                          "cart_products.currency", "cart_products.option"})

    def test_other_tables_one_group_without_group_by(self):
        for table in ("ip_locations", "product_names"):
            qs = build_queries(table, f"p.d.{table}", columns(table))
            self.assertEqual(len(qs), 1)
            self.assertNotIn("GROUP BY", qs[0].sql)
            self.assertIn("'__all__' AS collection_group", qs[0].sql)

    def test_every_column_profiled_exactly_once(self):
        for table in ("summary", "ip_locations", "product_names"):
            for size in (None, 5):
                qs = build_queries(table, f"p.d.{table}", columns(table), size)
                seen = [p for q in qs for p in dict.fromkeys(path for _, path, _ in q.plan)]
                self.assertEqual(sorted(seen), sorted(c.path for c in columns(table)), f"{table} {size}")

    def test_columns_per_query_splits_top_level_columns(self):
        top = [c for c in columns("summary") if c.repeated_parent is None]
        qs = build_queries("summary", "p.d.summary", columns("summary"), 10)
        self.assertEqual(len(qs), -(-len(top) // 10) + 1)
        self.assertTrue(all("GROUPING SETS" in q.sql for q in qs))

    def test_aliases_unique_and_in_sql(self):
        for q in build_queries("summary", "p.d.summary", columns("summary")):
            aliases = [a for a, _, _ in q.plan]
            self.assertEqual(len(aliases), len(set(aliases)))
            for a in aliases:
                self.assertIn(f" AS {a}\n", q.sql + "\n")

    def test_missing_group_column_stops(self):
        cols = [c for c in columns("summary") if c.path != "collection"]
        with self.assertRaises(ProfileError):
            build_queries("summary", "p.d.summary", cols)


# =========================
# Schema helpers
# =========================

class SchemaTest(unittest.TestCase):
    def test_flatten_marks_repeated_children(self):
        cols = {c.path: c for c in columns("summary")}
        self.assertEqual(cols["cart_products"].mode, "REPEATED")
        self.assertEqual(cols["cart_products.price"].repeated_parent, "cart_products")
        self.assertIsNone(cols["price"].repeated_parent)

    def test_type_aliases_normalized(self):
        cols = flatten_fields([{"name": "a", "type": "INTEGER"}, {"name": "b", "type": "BOOLEAN"},
                               {"name": "c", "type": "FLOAT", "mode": "REQUIRED"}])
        self.assertEqual([(c.data_type, c.mode) for c in cols],
                         [("INT64", "NULLABLE"), ("BOOL", "NULLABLE"), ("FLOAT64", "REQUIRED")])

    def test_nested_repeated_record_not_supported(self):
        inner = {"name": "b", "type": "RECORD", "mode": "REPEATED", "fields": [{"name": "c", "type": "STRING"}]}
        with self.assertRaises(ProfileError):
            flatten_fields([{"name": "a", "type": "RECORD", "mode": "REPEATED", "fields": [inner]}])

    def test_name_that_is_not_an_identifier_refused(self):
        with self.assertRaises(ProfileError):
            flatten_fields([{"name": "a`b", "type": "STRING"}])

    def test_schema_differences(self):
        declared = schema("product_names")
        self.assertEqual(schema_differences(declared, declared), [])
        live = [dict(f) for f in declared if f["name"] != "sku"] + [{"name": "extra", "type": "STRING"}]
        live = [{**f, "type": "STRING"} if f["name"] == "http_status" else f for f in live]
        diffs = schema_differences(declared, live)
        self.assertEqual(len(diffs), 3)
        self.assertTrue(any(d.startswith("sku: declared, missing") for d in diffs))
        self.assertTrue(any(d.startswith("extra: in the table, not declared") for d in diffs))
        self.assertTrue(any("http_status: declared INT64" in d for d in diffs))


# =========================
# Result rows
# =========================

BASE = {"profile_run_id": "r1", "profiled_at": "2026-12-06T22:00:00+00:00", "project_id": PROJECT,
        "dataset_name": DATASET, "table_name": "summary", "source_export_run": "20261206"}


class RowsTest(unittest.TestCase):
    def setUp(self):
        self.cols = {c.path: c for c in columns("summary")}
        self.q = build_queries("summary", "p.d.summary", columns("summary"))[0]

    def rows(self, groups=(ALL_GROUP, "checkout")):
        return rows_from_result(self.q, fake_result(self.q.sql, groups), self.cols, BASE, "job_9")

    def test_one_row_per_group_and_column(self):
        rows = self.rows()
        top = [c for c in self.cols.values() if c.repeated_parent is None]
        self.assertEqual(len(rows), 2 * len(top))
        self.assertEqual({r["collection_group"] for r in rows}, {ALL_GROUP, "checkout"})

    def test_row_columns_equal_profile_schema(self):
        names = {f["name"] for f in load_profile_schema(PROFILE_SCHEMA_PATH)}
        for r in self.rows():
            self.assertEqual(set(r), names)

    def test_counts_values_and_lists(self):
        by = {(r["collection_group"], r["column_name"]): r for r in self.rows()}
        r = by[(ALL_GROUP, "currency")]
        self.assertEqual((r["group_rows"], r["non_null_count"], r["null_count"]), (10, 1, 9))
        self.assertEqual(r["top_values"], [{"value": "7", "count": 3}, {"value": None, "count": 2}])
        self.assertEqual(r["classification"], GENERAL)
        self.assertEqual(r["query_job_id"], "job_9")
        ua = by[(ALL_GROUP, "user_agent")]
        self.assertEqual((ua["classification"], ua["top_values"], ua["min_value"]), (SENSITIVE, [], None))
        opt = by[(ALL_GROUP, "option")]
        self.assertEqual([j["value"] for j in opt["json_type_counts"]], list(bp.JSON_TYPES))
        self.assertEqual(by[(ALL_GROUP, "time_stamp")]["min_value"], 1)   # value as BigQuery returned it (text)
        self.assertEqual(by[(ALL_GROUP, "is_paypal")]["json_type_counts"], [])


# =========================
# Run against the fake client
# =========================

def fake_client(**kw):
    tables = {f"{PROJECT}.{DATASET}.{t}": FakeTable(schema(t), {"export_run": "20261206"}, 5)
              for t in ("summary", "ip_locations", "product_names")}
    return FakeBQ(tables=tables, **kw)


class RunTest(unittest.TestCase):
    def test_plan_reads_labels_schema_and_differences(self):
        client = fake_client()
        p = plan_table(client, PROJECT, DATASET, "product_names", schema("product_names"))
        self.assertEqual((p.source_export_run, p.table_rows, p.schema_differences, p.unclassified),
                         ("20261206", 5, [], []))
        drift = [f for f in schema("product_names") if f["name"] != "sku"]
        self.assertEqual(plan_table(client, PROJECT, DATASET, "product_names", drift).schema_differences,
                         ["sku: in the table, not declared"])

    def test_dry_run_over_limit_runs_nothing(self):
        client = fake_client(dry_bytes=10)
        plans = [plan_table(client, PROJECT, DATASET, "summary", None)]
        with self.assertRaises(ProfileError):
            dry_run_plans(client, plans, max_bytes=19)
        self.assertEqual(len(client.dry_runs), 2)
        self.assertEqual(client.queries, [])

    def test_dry_run_within_limit(self):
        client = fake_client(dry_bytes=10)
        plans = [plan_table(client, PROJECT, DATASET, t, None) for t in ("summary", "product_names")]
        self.assertEqual(dry_run_plans(client, plans, max_bytes=30), 30)
        self.assertEqual(plans[0].dry_run_bytes, [10, 10])

    def test_profile_tables_rows_labels_and_byte_cap(self):
        client = fake_client(dry_bytes=10, groups=(ALL_GROUP, "view_product_detail"))
        plans = [plan_table(client, PROJECT, DATASET, "summary", None)]
        dry_run_plans(client, plans, max_bytes=100)
        rows, details = profile_tables(client, plans, "20261206T220000Z", "2026-12-06T22:00:00+00:00",
                                       PROJECT, DATASET, max_bytes=100)
        self.assertEqual(len(rows), 2 * len(columns("summary")))
        self.assertEqual([d["kind"] for d in details], ["columns", "unnest:cart_products"])
        for _, cfg in client.queries:
            self.assertEqual(cfg.maximum_bytes_billed, 100)
            self.assertEqual(cfg.labels, {"step": "2-6b", "profile_run": "20261206t220000z"})
        self.assertEqual({r["source_export_run"] for r in rows}, {"20261206"})
        self.assertEqual(details[0]["dry_run_bytes"], 10)

    def test_tables_in_run(self):
        self.assertEqual(tables_in_run(FakeBQ(runs=None), "p.a.column_profile", "r1"), [])
        client = FakeBQ(runs=["glamira_raw.summary"])
        self.assertEqual(tables_in_run(client, "p.a.column_profile", "r1"), ["glamira_raw.summary"])
        cfg = client.queries[0][1]
        self.assertEqual(cfg.query_parameters[0].value, "r1")   # parameter, not text in the SQL

    def test_ensure_audit_table_creates_dataset_and_table(self):
        client = FakeBQ()
        fields = load_profile_schema(PROFILE_SCHEMA_PATH)
        ref = ensure_audit_table(client, PROJECT, "glamira_audit", LOCATION, fields)
        self.assertEqual(ref, f"{PROJECT}.glamira_audit.column_profile")
        self.assertEqual(client.created_datasets[0].location, LOCATION)
        self.assertEqual([f.name for f in client.created_tables[0].schema], [f["name"] for f in fields])
        ensure_audit_table(client, PROJECT, "glamira_audit", LOCATION, fields)   # second time: nothing new
        self.assertEqual((len(client.created_datasets), len(client.created_tables)), (1, 1))

    def test_ensure_audit_table_refuses_other_location_or_columns(self):
        fields = load_profile_schema(PROFILE_SCHEMA_PATH)
        ds = bigquery.Dataset(f"{PROJECT}.glamira_audit")
        ds.location = "US"
        with self.assertRaises(ProfileError):
            ensure_audit_table(FakeBQ(datasets={ds.dataset_id and f"{PROJECT}.glamira_audit": ds}),
                               PROJECT, "glamira_audit", LOCATION, fields)
        ds.location = LOCATION
        other = FakeTable(fields[:-1])
        client = FakeBQ(datasets={f"{PROJECT}.glamira_audit": ds},
                        tables={f"{PROJECT}.glamira_audit.column_profile": other})
        with self.assertRaises(ProfileError):
            ensure_audit_table(client, PROJECT, "glamira_audit", LOCATION, fields)

    def test_ensure_audit_table_without_create(self):
        with self.assertRaises(ProfileError):
            ensure_audit_table(FakeBQ(), PROJECT, "glamira_audit", LOCATION,
                               load_profile_schema(PROFILE_SCHEMA_PATH), create=False)

    def test_write_rows_appends_and_checks_count(self):
        fields = load_profile_schema(PROFILE_SCHEMA_PATH)
        client = FakeBQ()
        write_rows(client, "p.a.column_profile", [{"a": 1}, {"a": 2}], fields, {"step": "2-6b"})
        cfg = client.loads[0]["config"]
        self.assertEqual(cfg.write_disposition, bigquery.WriteDisposition.WRITE_APPEND)
        self.assertEqual(cfg.create_disposition, bigquery.CreateDisposition.CREATE_NEVER)
        self.assertEqual((cfg.max_bad_records, cfg.ignore_unknown_values), (0, False))
        with self.assertRaises(ProfileError):
            write_rows(FakeBQ(output_rows=1), "p.a.column_profile", [{"a": 1}, {"a": 2}], fields, {})

    def test_profile_schema_file(self):
        fields = load_profile_schema(PROFILE_SCHEMA_PATH)
        self.assertEqual(fields[0]["name"], "profile_run_id")
        self.assertTrue(all(f.get("description") for f in fields))


if __name__ == "__main__":
    unittest.main()
