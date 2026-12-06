"""
Column profiling of the BigQuery raw layer (decision log [2.6], step 2.6b).

For each table the script reads the live schema (the same metadata as
INFORMATION_SCHEMA.COLUMNS), builds one aggregate query per table (all
columns in one scan, [2.6b] S3) and one query per REPEATED RECORD after
UNNEST, and writes one row per (profile run, table, group, column) into
<project>.glamira_audit.column_profile.

summary is profiled per event type and for the whole table in the same scan
(GROUP BY GROUPING SETS ((collection), ()), S1); the other tables only as a
whole (collection_group = '__all__').

Measures by type (S2):
- every column: non-null and null counts;
- STRING: empty strings, exact distinct count (S5), min / max length, values
  that SAFE_CAST to INT64 / FLOAT64 / BOOL (type consistency), and for the
  pseudonymized columns the values that look like a pseudonym (64 lowercase
  hex characters);
- INT64 / FLOAT64 / NUMERIC / TIMESTAMP / DATE / DATETIME: distinct, min, max;
- BOOL: true / false counts;
- JSON: count per JSON_TYPE, distinct count of the JSON text;
- REPEATED RECORD: rows with an empty array, total and largest array length;
  its sub-fields are profiled after UNNEST (group_rows = array elements).

Data classification ([2.6b] S4, Data Dictionary section 6): a column marked
"sensitive" gets counts only (no top values, no min / max). A column that is
not in CLASSIFICATION is treated as sensitive (fail closed), so a new column
never leaks values into the profile. Other ("general") columns also get the
top 10 values (APPROX_TOP_COUNT: exact for small sets of values, approximate
counts for large ones), but only values seen in at least MIN_TOP_COUNT rows
of the group (small-cell suppression, step 2.6c Q-B): a "general" column can
still hold rare free text (show_recommendation does), and a value seen once or
twice may identify a person.

Cost control (S7): every query is dry-run first and the run stops if the
total exceeds max_bytes; real queries carry maximum_bytes_billed, so
BigQuery refuses a query that would read more. The result table is written
with a load job (free), WRITE_APPEND, after checking that this profile run has
no rows yet for the same table (rerunning does not duplicate rows).
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

DEFAULT_AUDIT_DATASET = "glamira_audit"
PROFILE_TABLE = "column_profile"
AUDIT_DATASET_DESCRIPTION = ("Glamira audit: data profiles of the raw layer, one row per profile run, table, group "
                             "and column. Counts only for sensitive columns. Decision log [2.6].")
PROFILE_TABLE_DESCRIPTION = ("Column profile of the raw layer, written by scripts/13_profile_bigquery.py "
                             "(decision log [2.6], step 2.6b).")

ALL_GROUP = "__all__"
NULL_GROUP = "__null__"
TOP_K = 10
MIN_TOP_COUNT = 100   # top values seen in fewer rows are not stored (step 2.6c Q-B)
JSON_TYPES = ("object", "array", "string", "number", "boolean", "null")
PSEUDONYM_PATTERN = r"^[0-9a-f]{64}$"

SENSITIVE = "sensitive"
GENERAL = "general"

# Column used to split the profile into groups, per table (S1).
GROUP_COLUMNS: Dict[str, str] = {"summary": "collection"}

# Data classification of every column (Data Dictionary section 6). Columns not listed are sensitive.
_SUMMARY_SENSITIVE = (
    "_id", "device_id", "user_id_db", "email_address", "ip", "user_agent",
    "current_url", "referrer_url", "key_search", "order_id",
)
_SUMMARY_GENERAL = (
    "collection", "time_stamp", "local_time", "api_version", "resolution", "store_id", "collect_id",
    "cat_id", "product_id", "viewing_product_id", "option", "price", "currency", "is_paypal",
    "cart_products", "cart_products.product_id", "cart_products.amount", "cart_products.price",
    "cart_products.currency", "cart_products.option", "show_recommendation", "recommendation",
    "recommendation_product_id", "recommendation_clicked_position", "recommendation_product_position",
    "utm_source", "utm_medium",
)
_IP_SENSITIVE = ("_id", "region", "city")
_IP_GENERAL = ("country_code", "country_name", "lookup_status", "lookup_at", "source")
_PN_GENERAL = (
    "product_id", "product_name", "sku", "product_type", "type_id", "category_name", "collection",
    "gender", "store_code", "crawl_status", "http_status", "store_host", "stores_tried", "attempts",
    "source", "crawled_at_utc",
)


def _classes(sensitive: Iterable[str], general: Iterable[str]) -> Dict[str, str]:
    out = {c: SENSITIVE for c in sensitive}
    for c in general:
        if c in out:
            raise ValueError(f"column {c!r} classified twice")
        out[c] = GENERAL
    return out


CLASSIFICATION: Dict[str, Dict[str, str]] = {
    "summary": _classes(_SUMMARY_SENSITIVE, _SUMMARY_GENERAL),
    "ip_locations": _classes(_IP_SENSITIVE, _IP_GENERAL),
    "product_names": _classes((), _PN_GENERAL),
}

# Columns that hold an HMAC pseudonym (decision log [2.1]); checked for the pseudonym format.
PSEUDONYM_COLUMNS: Dict[str, Tuple[str, ...]] = {
    "summary": ("email_address", "ip", "device_id", "user_id_db"),
    "ip_locations": ("_id",),
}

_TYPE_ALIASES = {"INTEGER": "INT64", "FLOAT": "FLOAT64", "BOOLEAN": "BOOL", "STRUCT": "RECORD"}
NUMERIC_TYPES = {"INT64", "FLOAT64", "NUMERIC", "BIGNUMERIC"}
TIME_TYPES = {"TIMESTAMP", "DATE", "DATETIME", "TIME"}
_NAME_OK = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

# Output columns of the profile table that hold measures (in the schema file order).
MEASURES = (
    "non_null_count", "empty_string_count", "distinct_count", "min_length", "max_length",
    "int_castable_count", "float_castable_count", "bool_castable_count", "pseudonym_format_count",
    "true_count", "false_count", "min_value", "max_value",
    "array_empty_count", "array_element_count", "array_max_length",
)


class ProfileError(RuntimeError):
    pass


# =========================
# Schema
# =========================

@dataclass(frozen=True)
class Column:
    path: str                     # "cart_products.price"
    name: str                     # "price"
    data_type: str                # normalized: INT64, FLOAT64, BOOL, RECORD, ...
    mode: str                     # NULLABLE / REQUIRED / REPEATED
    repeated_parent: Optional[str] = None   # REPEATED RECORD this column sits in (profiled after UNNEST)


def normalize_type(t: str) -> str:
    t = (t or "").upper()
    return _TYPE_ALIASES.get(t, t)


def flatten_fields(fields: Sequence[Dict[str, Any]], prefix: str = "",
                   repeated_parent: Optional[str] = None) -> List[Column]:
    """Columns of a schema in API form (list of {name, type, mode, fields}), parents before children."""
    out: List[Column] = []
    for f in fields:
        name = f["name"]
        if not _NAME_OK.fullmatch(name):
            raise ProfileError(f"column name {name!r} is not a plain identifier")
        path = f"{prefix}{name}"
        ftype = normalize_type(f.get("type"))
        mode = (f.get("mode") or "NULLABLE").upper()
        out.append(Column(path, name, ftype, mode, repeated_parent))
        if ftype == "RECORD":
            if mode == "REPEATED":
                if repeated_parent is not None:
                    raise ProfileError(f"{path}: a REPEATED RECORD inside another one is not supported")
                out.extend(flatten_fields(f.get("fields") or [], f"{path}.", repeated_parent=path))
            else:
                out.extend(flatten_fields(f.get("fields") or [], f"{path}.", repeated_parent=repeated_parent))
    return out


def schema_differences(declared: Sequence[Dict[str, Any]], live: Sequence[Dict[str, Any]]) -> List[str]:
    """Columns whose presence, type or mode differ between the declared schema file and the live table."""
    d = {c.path: (c.data_type, c.mode) for c in flatten_fields(declared)}
    lv = {c.path: (c.data_type, c.mode) for c in flatten_fields(live)}
    diffs = []
    for path in sorted(set(d) | set(lv)):
        if path not in lv:
            diffs.append(f"{path}: declared, missing in the table")
        elif path not in d:
            diffs.append(f"{path}: in the table, not declared")
        elif d[path] != lv[path]:
            diffs.append(f"{path}: declared {d[path][0]} {d[path][1]}, table has {lv[path][0]} {lv[path][1]}")
    return diffs


def classify(table: str, path: str) -> str:
    return CLASSIFICATION.get(table, {}).get(path, SENSITIVE)


def unclassified_columns(table: str, columns: Sequence[Column]) -> List[str]:
    known = CLASSIFICATION.get(table, {})
    return [c.path for c in columns if c.path not in known]


# =========================
# SQL
# =========================

def _q(name: str) -> str:
    return f"`{name}`"


def _top_expr(value_sql: str) -> str:
    """Top values; the small-cell filter is applied around the query (_suppress_small_cells)."""
    return f"APPROX_TOP_COUNT({value_sql}, {TOP_K})"


def _suppress_small_cells(sql: str, top_aliases: List[str]) -> str:
    """
    Drop top values seen in fewer than MIN_TOP_COUNT rows, inside BigQuery, so they never reach the client.
    An outer SELECT * REPLACE: BigQuery does not allow an aggregate such as APPROX_TOP_COUNT inside UNNEST.
    """
    if not top_aliases:
        return sql
    filters = [f"ARRAY(SELECT AS STRUCT v.value, v.count FROM UNNEST({a}) AS v "
               f"WHERE v.count >= {MIN_TOP_COUNT} ORDER BY v.count DESC) AS {a}" for a in top_aliases]
    inner = "\n".join("    " + line for line in sql.splitlines())
    return "SELECT * REPLACE (\n    " + "\n  , ".join(filters) + f"\n)\nFROM (\n{inner}\n)"


def column_measures(table: str, col: Column, ref: str) -> List[Tuple[str, str]]:
    """(measure, SQL expression) for one column; ref is the SQL reference to the column."""
    general = classify(table, col.path) == GENERAL
    t = col.data_type
    if t == "RECORD" and col.mode == "REPEATED":
        return [
            ("non_null_count", f"COUNTIF({ref} IS NOT NULL)"),
            ("array_empty_count", f"COUNTIF(ARRAY_LENGTH({ref}) = 0)"),
            ("array_element_count", f"SUM(ARRAY_LENGTH({ref}))"),
            ("array_max_length", f"MAX(ARRAY_LENGTH({ref}))"),
        ]
    if col.mode == "REPEATED":   # repeated scalar: array measures only
        return [
            ("array_empty_count", f"COUNTIF(ARRAY_LENGTH({ref}) = 0)"),
            ("array_element_count", f"SUM(ARRAY_LENGTH({ref}))"),
            ("array_max_length", f"MAX(ARRAY_LENGTH({ref}))"),
        ]
    out = [("non_null_count", f"COUNTIF({ref} IS NOT NULL)")]
    if t == "STRING":
        out += [
            ("empty_string_count", f"COUNTIF({ref} = '')"),
            ("distinct_count", f"COUNT(DISTINCT {ref})"),
            ("min_length", f"MIN(CHAR_LENGTH({ref}))"),
            ("max_length", f"MAX(CHAR_LENGTH({ref}))"),
            ("int_castable_count", f"COUNTIF(SAFE_CAST({ref} AS INT64) IS NOT NULL)"),
            ("float_castable_count", f"COUNTIF(SAFE_CAST({ref} AS FLOAT64) IS NOT NULL)"),
            ("bool_castable_count", f"COUNTIF(SAFE_CAST({ref} AS BOOL) IS NOT NULL)"),
        ]
        if col.path in PSEUDONYM_COLUMNS.get(table, ()):
            out.append(("pseudonym_format_count", f"COUNTIF(REGEXP_CONTAINS({ref}, r'{PSEUDONYM_PATTERN}'))"))
        if general:
            out.append(("top_values", _top_expr(ref)))
    elif t in NUMERIC_TYPES or t in TIME_TYPES:
        out.append(("distinct_count", f"COUNT(DISTINCT {ref})"))
        if general:
            # CAST after MIN / MAX: the minimum of the text would order "10" before "9".
            out += [("min_value", f"CAST(MIN({ref}) AS STRING)"), ("max_value", f"CAST(MAX({ref}) AS STRING)")]
            if t in NUMERIC_TYPES:
                out.append(("top_values", _top_expr(f"CAST({ref} AS STRING)")))
    elif t == "BOOL":
        out += [("true_count", f"COUNTIF({ref})"), ("false_count", f"COUNTIF(NOT {ref})")]
    elif t == "JSON":
        out += [(f"json_{jt}", f"COUNTIF(JSON_TYPE({ref}) = '{jt}')") for jt in JSON_TYPES]
        out.append(("distinct_count", f"COUNT(DISTINCT TO_JSON_STRING({ref}))"))
    return out


@dataclass
class Query:
    table: str
    kind: str                     # "columns" or "unnest:<record path>"
    sql: str
    plan: List[Tuple[str, str, str]]   # (alias, column path, measure)


def _chunks(items: List[Column], size: Optional[int]) -> List[List[Column]]:
    if not size or size <= 0:
        return [items] if items else []
    return [items[i:i + size] for i in range(0, len(items), size)]


def _ref(alias: str, path: str, strip: str = "") -> str:
    rel = path[len(strip):] if strip else path
    return ".".join([alias] + [_q(p) for p in rel.split(".")])


def _select(table: str, table_ref: str, columns: List[Column], group_column: Optional[str],
            unnest_parent: Optional[str]) -> Query:
    if group_column:
        g = _ref("t", group_column)
        group_expr = f"IF(GROUPING({g}) = 1, '{ALL_GROUP}', COALESCE(CAST({g} AS STRING), '{NULL_GROUP}'))"
        group_by = f"\nGROUP BY GROUPING SETS (({g}), ())"
    else:
        group_expr, group_by = f"'{ALL_GROUP}'", ""
    lines = [f"{group_expr} AS collection_group", "COUNT(*) AS group_rows"]
    plan: List[Tuple[str, str, str]] = []
    for col in columns:
        ref = _ref("e", col.path, f"{unnest_parent}.") if unnest_parent else _ref("t", col.path)
        for measure, expr in column_measures(table, col, ref):
            alias = f"m{len(plan)}"
            plan.append((alias, col.path, measure))
            lines.append(f"{expr} AS {alias}")
    source = f"`{table_ref}` AS t"
    if unnest_parent:
        source += f", UNNEST({_ref('t', unnest_parent)}) AS e"
    # Data Conventions: upper-case keywords, comma before the column.
    sql = "SELECT\n    " + "\n  , ".join(lines) + f"\nFROM {source}{group_by}"
    sql = _suppress_small_cells(sql, [alias for alias, _, measure in plan if measure == "top_values"])
    kind = f"unnest:{unnest_parent}" if unnest_parent else "columns"
    return Query(table, kind, sql, plan)


def build_queries(table: str, table_ref: str, columns: Sequence[Column],
                  columns_per_query: Optional[int] = None) -> List[Query]:
    """Queries for one table: the top-level columns (split in chunks if asked), then one per REPEATED RECORD."""
    group_column = GROUP_COLUMNS.get(table)
    if group_column and group_column not in {c.path for c in columns}:
        raise ProfileError(f"{table}: group column {group_column!r} not in the table")
    top = [c for c in columns if c.repeated_parent is None]
    queries = [_select(table, table_ref, chunk, group_column, None) for chunk in _chunks(top, columns_per_query)]
    for parent in [c.path for c in columns if c.data_type == "RECORD" and c.mode == "REPEATED"]:
        children = [c for c in columns if c.repeated_parent == parent and c.data_type != "RECORD"]
        if children:
            queries.append(_select(table, table_ref, children, group_column, parent))
    return queries


# =========================
# Result rows
# =========================

def _int(v: Any) -> Optional[int]:
    return None if v is None else int(v)


def _top(values: Any) -> List[Dict[str, Any]]:
    out = []
    for item in values or []:
        get = item.get if hasattr(item, "get") else (lambda k, _i=item: _i[k])
        value = get("value")
        out.append({"value": None if value is None else str(value), "count": int(get("count"))})
    return out


def rows_from_result(query: Query, result_rows: Iterable[Any], columns: Dict[str, Column], base: Dict[str, Any],
                     job_id: Optional[str]) -> List[Dict[str, Any]]:
    """One profile row per (group, column) of one query result."""
    rows: List[Dict[str, Any]] = []
    for r in result_rows:
        rec = dict(r.items()) if hasattr(r, "items") else dict(r)
        group = rec["collection_group"]
        group_rows = int(rec["group_rows"])
        per_col: Dict[str, Dict[str, Any]] = {}
        for alias, path, measure in query.plan:
            per_col.setdefault(path, {})[measure] = rec.get(alias)
        for path, m in per_col.items():
            col = columns[path]
            row: Dict[str, Any] = {
                **base,
                "collection_group": group,
                "column_name": path,
                "data_type": col.data_type,
                "mode": col.mode,
                "classification": classify(query.table, path),
                "group_rows": group_rows,
                "query_job_id": job_id,
            }
            for name in MEASURES:
                value = m.get(name)
                row[name] = value if name in ("min_value", "max_value") else _int(value)
            non_null = row["non_null_count"]
            row["null_count"] = None if non_null is None else group_rows - non_null
            json_counts = [{"value": jt, "count": _int(m[f"json_{jt}"])} for jt in JSON_TYPES if f"json_{jt}" in m]
            row["json_type_counts"] = json_counts
            row["top_values"] = _top(m.get("top_values"))
            rows.append(row)
    return rows


# =========================
# BigQuery
# =========================

def label_value(text: str) -> str:
    return re.sub(r"[^a-z0-9_-]", "_", text.lower())[:63]


def dry_run_bytes(client: Any, sql: str) -> int:
    from google.cloud import bigquery

    job = client.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    return int(job.total_bytes_processed or 0)


def run_query(client: Any, sql: str, max_bytes: int, labels: Dict[str, str]) -> Tuple[Any, List[Any]]:
    from google.cloud import bigquery

    config = bigquery.QueryJobConfig(maximum_bytes_billed=max_bytes, labels=labels)
    job = client.query(sql, job_config=config)
    rows = list(job.result())
    return job, rows


def ensure_audit_table(client: Any, project: str, dataset: str, location: str,
                       schema: List[Dict[str, Any]], create: bool = True) -> str:
    """Create the audit dataset and profile table if missing; stop on a wrong location or other columns."""
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    dataset_ref = f"{project}.{dataset}"
    table_ref = f"{dataset_ref}.{PROFILE_TABLE}"
    try:
        ds = client.get_dataset(dataset_ref)
        if (ds.location or "").lower() != location.lower():
            raise ProfileError(f"dataset {dataset_ref} is in {ds.location}, expected {location}")
    except NotFound:
        if not create:
            raise ProfileError(f"dataset {dataset_ref} does not exist") from None
        ds = bigquery.Dataset(dataset_ref)
        ds.location = location
        ds.description = AUDIT_DATASET_DESCRIPTION
        client.create_dataset(ds)
        logger.info("Created dataset %s in %s", dataset_ref, location)
    try:
        table = client.get_table(table_ref)
        have = [f.name for f in table.schema]
        want = [f["name"] for f in schema]
        if have != want:
            raise ProfileError(f"{table_ref} has columns {have}, expected {want}")
    except NotFound:
        if not create:
            raise ProfileError(f"table {table_ref} does not exist") from None
        table = bigquery.Table(table_ref, schema=[bigquery.SchemaField.from_api_repr(f) for f in schema])
        table.description = PROFILE_TABLE_DESCRIPTION
        client.create_table(table)
        logger.info("Created table %s", table_ref)
    return table_ref


def tables_in_run(client: Any, table_ref: str, run_id: str) -> List[str]:
    """dataset.table names that already have rows for this profile run (empty if the table is missing)."""
    from google.api_core.exceptions import NotFound
    from google.cloud import bigquery

    sql = (f"SELECT DISTINCT CONCAT(dataset_name, '.', table_name) AS t FROM `{table_ref}` "
           f"WHERE profile_run_id = @run_id")
    config = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("run_id", "STRING", run_id)])
    try:
        return sorted(r["t"] for r in client.query(sql, job_config=config).result())
    except NotFound:
        return []


def write_rows(client: Any, table_ref: str, rows: List[Dict[str, Any]], schema: List[Dict[str, Any]],
               labels: Dict[str, str]) -> Any:
    from google.cloud import bigquery

    config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=[bigquery.SchemaField.from_api_repr(f) for f in schema],
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        max_bad_records=0,
        ignore_unknown_values=False,
        labels=labels,
    )
    job = client.load_table_from_json(rows, table_ref, job_config=config)
    job.result()
    if job.output_rows != len(rows):
        raise ProfileError(f"load wrote {job.output_rows} rows, expected {len(rows)}")
    return job


def _seconds(start: Any, end: Any) -> Optional[float]:
    return round((end - start).total_seconds(), 2) if start and end else None


@dataclass
class TablePlan:
    table: str
    table_ref: str
    columns: List[Column]
    source_export_run: Optional[str]
    table_rows: Optional[int]
    queries: List[Query]
    schema_differences: List[str]
    unclassified: List[str]
    dry_run_bytes: Optional[List[int]] = None


def plan_table(client: Any, project: str, dataset: str, table: str, declared_schema: Optional[List[Dict[str, Any]]],
               columns_per_query: Optional[int] = None) -> TablePlan:
    """Read the live schema and labels of one table and build its queries."""
    table_ref = f"{project}.{dataset}.{table}"
    t = client.get_table(table_ref)
    live = [f.to_api_repr() for f in t.schema]
    columns = flatten_fields(live)
    diffs = schema_differences(declared_schema, live) if declared_schema is not None else []
    return TablePlan(
        table=table,
        table_ref=table_ref,
        columns=columns,
        source_export_run=(t.labels or {}).get("export_run"),
        table_rows=t.num_rows,
        queries=build_queries(table, table_ref, columns, columns_per_query),
        schema_differences=diffs,
        unclassified=unclassified_columns(table, columns),
    )


def dry_run_plans(client: Any, plans: Sequence[TablePlan], max_bytes: int) -> int:
    """Dry-run every query; stop before any real query when the total is above max_bytes."""
    total = 0
    for p in plans:
        p.dry_run_bytes = [dry_run_bytes(client, q.sql) for q in p.queries]
        total += sum(p.dry_run_bytes)
    if total > max_bytes:
        raise ProfileError(f"the queries would read {total} bytes, more than the limit {max_bytes}")
    return total


def profile_tables(client: Any, plans: Sequence[TablePlan], run_id: str, profiled_at: str, project: str,
                   dataset: str, max_bytes: int) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Run the queries of every plan; return (profile rows, per-query details)."""
    labels = {"step": "2-6b", "profile_run": label_value(run_id)}
    rows: List[Dict[str, Any]] = []
    details: List[Dict[str, Any]] = []
    for p in plans:
        by_path = {c.path: c for c in p.columns}
        base = {
            "profile_run_id": run_id,
            "profiled_at": profiled_at,
            "project_id": project,
            "dataset_name": dataset,
            "table_name": p.table,
            "source_export_run": p.source_export_run,
        }
        for i, q in enumerate(p.queries):
            job, result = run_query(client, q.sql, max_bytes, labels)
            rows.extend(rows_from_result(q, result, by_path, base, job.job_id))
            details.append({
                "table": p.table,
                "kind": q.kind,
                "job_id": job.job_id,
                "measures": len(q.plan),
                "groups": len(result),
                "dry_run_bytes": p.dry_run_bytes[i] if p.dry_run_bytes else None,
                "bytes_processed": job.total_bytes_processed,
                "bytes_billed": job.total_bytes_billed,
                "slot_ms": job.slot_millis,
                "duration_s": _seconds(job.started, job.ended),
            })
            logger.info("%s %s: %s groups, %s bytes billed, job %s",
                        p.table, q.kind, len(result), job.total_bytes_billed, job.job_id)
    return rows, details


def load_profile_schema(path: Path) -> List[Dict[str, Any]]:
    fields = json.loads(Path(path).read_text(encoding="utf-8"))
    names = [f["name"] for f in fields]
    if len(names) != len(set(names)):
        raise ProfileError(f"{path}: duplicate column")
    return fields
