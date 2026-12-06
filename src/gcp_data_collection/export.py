"""
Export to GCS for the BigQuery raw layer (decision log [2.1], step 2.2).

Sources (the "min 3 files" of Phase 2):
    summary        MongoDB glamira.summary (41.4 million events)
    ip_locations   MongoDB glamira.ip_locations (one row per distinct IP)
    product_names  CSV of the product name crawler (Mac), uploaded as it is

Privacy ([2.1] Q1 = A, S1-S5):
- email_address, ip, device_id and user_id_db are replaced by a keyed
  HMAC-SHA256 pseudonym (64 hex characters) before anything is written. The
  32-byte key comes from Secret Manager and is never logged or written.
- Each field has its own label inside the HMAC input, so the same text in two
  fields gives two different pseudonyms. summary.ip and ip_locations._id share
  the label "ip", so they still join.
- Values are normalized before hashing (S3). Empty, "unknown" and null become
  null and are not hashed, so missing values never turn into one shared
  pseudonym.
- current_url and referrer_url lose their query string and fragment (S2).
- E-mail-like and IPv4-like text left in key_search and the URLs is counted
  (counts only), as input for the key_search decision of S2.

Files ([2.1] Q2 = a, S6):
- JSON Lines, gzip level 6 with a fixed header (mtime 0, no file name), so a
  rerun writes the same bytes. Field names and nesting as in MongoDB;
  ObjectId -> hex string, datetime -> ISO 8601 UTC; any other BSON type
  stops the export instead of being guessed.
- Documents are read in _id order and cut into parts of rows_per_file rows.
- A part is uploaded only once it is complete on disk, with its CRC32C
  checked, and only if the object does not exist yet (if_generation_match=0):
  an existing object is never overwritten. If it exists with the same CRC32C
  (a rerun) the part counts as uploaded; with a different one the export
  stops.
- A manifest per source (rows, bytes, CRC32C and MD5 per part, key version,
  counts) is saved after every part, so an interrupted run resumes after the
  last finished part: summary from the last _id, ip_locations by position,
  so the manifest never holds an IP address. The manifest holds no timings,
  so the same export always gives the same manifest bytes.

Logs and manifests hold counts, object names, checksums and summary _ids
(ObjectIds) only: never an e-mail address, IP address or other field value.
"""

from __future__ import annotations

import base64
import csv
import gzip
import hashlib
import hmac
import io
import ipaddress
import json
import logging
import math
import os
import re
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib.parse import unquote

import google_crc32c
from bson import ObjectId

logger = logging.getLogger(__name__)

KEY_BYTES = 32
GZIP_LEVEL = 6
DEFAULT_ROWS_PER_FILE = 1_000_000
MONGO_BATCH_SIZE = 10_000
MANIFEST_FORMAT = 1

SOURCE_SUMMARY = "summary"
SOURCE_IP_LOCATIONS = "ip_locations"
SOURCE_PRODUCT_NAMES = "product_names"
MONGO_SOURCES = (SOURCE_SUMMARY, SOURCE_IP_LOCATIONS)
SOURCES = (*MONGO_SOURCES, SOURCE_PRODUCT_NAMES)

# field -> HMAC label. summary.ip and ip_locations._id share "ip" (join key).
PSEUDONYM_FIELDS: Dict[str, Dict[str, str]] = {
    SOURCE_SUMMARY: {
        "email_address": "email",
        "ip": "ip",
        "device_id": "device_id",
        "user_id_db": "user_id_db",
    },
    SOURCE_IP_LOCATIONS: {"_id": "ip"},
}
URL_FIELDS = ("current_url", "referrer_url")
LEAK_SCAN_FIELDS = ("key_search", "current_url", "referrer_url")

# How an interrupted export continues: after the last _id written (ObjectIds
# carry no personal data), or by position (ip_locations: its _id is the IP).
RESUME_AFTER_ID = "after_id"
RESUME_BY_POSITION = "position"
RESUME_MODE = {SOURCE_SUMMARY: RESUME_AFTER_ID, SOURCE_IP_LOCATIONS: RESUME_BY_POSITION}

_NULL_TOKENS = frozenset({"", "unknown"})
_RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
_EMAIL_LIKE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
_OCTET = r"(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)"
_IPV4_LIKE = re.compile(rf"(?<![\d.]){_OCTET}(?:\.{_OCTET}){{3}}(?!\.?\d)")

CONTENT_TYPES = {".gz": "application/gzip", ".csv": "text/csv", ".json": "application/json"}


class ExportError(RuntimeError):
    """The export cannot continue safely (checksum mismatch, changed settings, ...)."""


class UnsupportedBsonType(TypeError):
    """A BSON value with no agreed JSON form: stop instead of guessing."""


# =========================
# Pseudonymization
# =========================

class Pseudonymizer:
    """Keyed HMAC-SHA256 with a label per field. The key is never exposed."""

    def __init__(self, key: bytes):
        if not isinstance(key, (bytes, bytearray)) or len(key) != KEY_BYTES:
            raise ValueError(f"HMAC key must be exactly {KEY_BYTES} bytes")
        self._base = hmac.new(bytes(key), digestmod=hashlib.sha256)

    def __repr__(self) -> str:
        return "Pseudonymizer(key=<hidden>)"

    def digest(self, label: str, text: str) -> str:
        h = self._base.copy()
        h.update(label.encode("ascii") + b"\x00" + text.encode("utf-8"))
        return h.hexdigest()

    def pseudonymize(self, field: str, label: str, value: Any, stats: Counter) -> Optional[str]:
        """Return the pseudonym of value, or None for a missing value (counted in stats)."""
        text = normalize(field, label, value, stats)
        if text is None:
            stats[f"pseudonym.{field}.null"] += 1
            return None
        stats[f"pseudonym.{field}.hashed"] += 1
        return self.digest(label, text)


def normalize(field: str, label: str, value: Any, stats: Counter) -> Optional[str]:
    """
    Text that goes into the HMAC (decision [2.1] S3), or None for a missing value.

    email: trimmed and lower case. ip: canonical form from ipaddress (text that
    is not an IP address is hashed trimmed, and counted). device_id: as it is.
    Others: trimmed. Empty and "unknown" (any case) are missing values.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        stats[f"pseudonym.{field}.non_string"] += 1
        value = str(value)
    if value.strip().lower() in _NULL_TOKENS:
        return None
    if label == "device_id":
        return value
    text = value.strip()
    if label == "email":
        return text.lower()
    if label == "ip":
        try:
            return str(ipaddress.ip_address(text))
        except ValueError:
            stats[f"pseudonym.{field}.not_an_ip"] += 1
            return text
    return text


# =========================
# URLs and leak scan
# =========================

def strip_query(url: Any) -> Any:
    """Cut the query string and fragment of a URL string; other values are returned as they are."""
    if not isinstance(url, str):
        return url
    cut = len(url)
    for mark in ("?", "#"):
        i = url.find(mark)
        if i != -1 and i < cut:
            cut = i
    return url[:cut]


def scan_text(text: str) -> Tuple[bool, bool]:
    """(e-mail-like, IPv4-like) for a text, also after URL decoding (%40 = @)."""
    candidates = [text]
    if "%" in text:
        candidates.append(unquote(text))
    email = any("@" in c and _EMAIL_LIKE.search(c) is not None for c in candidates)
    ipv4 = any(c.count(".") >= 3 and _IPV4_LIKE.search(c) is not None for c in candidates)
    return email, ipv4


# =========================
# Document transforms
# =========================

def transform_summary(doc: Dict[str, Any], pseudo: Pseudonymizer, stats: Counter) -> Dict[str, Any]:
    for field, label in PSEUDONYM_FIELDS[SOURCE_SUMMARY].items():
        if field in doc:
            doc[field] = pseudo.pseudonymize(field, label, doc[field], stats)
    for field in URL_FIELDS:
        value = doc.get(field)
        cut = strip_query(value)
        if cut != value:
            doc[field] = cut
            stats[f"url.{field}.query_removed"] += 1
    for field in LEAK_SCAN_FIELDS:
        value = doc.get(field)
        if isinstance(value, str) and value:
            email, ipv4 = scan_text(value)
            if email:
                stats[f"leak_scan.{field}.email_like"] += 1
            if ipv4:
                stats[f"leak_scan.{field}.ipv4_like"] += 1
    return doc


def transform_ip_locations(doc: Dict[str, Any], pseudo: Pseudonymizer, stats: Counter) -> Dict[str, Any]:
    for field, label in PSEUDONYM_FIELDS[SOURCE_IP_LOCATIONS].items():
        if field in doc:
            doc[field] = pseudo.pseudonymize(field, label, doc[field], stats)
    return doc


TRANSFORMS = {SOURCE_SUMMARY: transform_summary, SOURCE_IP_LOCATIONS: transform_ip_locations}


# =========================
# JSON Lines
# =========================

def iso_utc(value: datetime) -> str:
    """BSON dates are UTC; pymongo returns them without tzinfo by default."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def _json_default(value: Any) -> Any:
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, datetime):
        return iso_utc(value)
    raise UnsupportedBsonType(f"No JSON form agreed for BSON type {type(value).__name__}")


def _replace_non_finite(value: Any, stats: Counter) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        stats["json.non_finite_number_to_null"] += 1
        return None
    if isinstance(value, dict):
        return {k: _replace_non_finite(v, stats) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_replace_non_finite(v, stats) for v in value]
    return value


def _dumps(doc: Dict[str, Any]) -> str:
    return json.dumps(doc, default=_json_default, allow_nan=False, ensure_ascii=False, separators=(",", ":"))


def to_json_line(doc: Dict[str, Any], stats: Counter) -> bytes:
    """One JSON Lines record (UTF-8). NaN / Infinity, not valid JSON, become null and are counted."""
    try:
        text = _dumps(doc)
    except ValueError:
        text = _dumps(_replace_non_finite(doc, stats))
    return text.encode("utf-8") + b"\n"


# =========================
# Files and checksums
# =========================

def file_checksums(path: Path) -> Dict[str, Any]:
    """Size, CRC32C and MD5 (base64, the form GCS reports) of a file."""
    crc = google_crc32c.Checksum()
    md5 = hashlib.md5()
    size = 0
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(8 << 20), b""):
            crc.update(chunk)
            md5.update(chunk)
            size += len(chunk)
    return {
        "bytes": size,
        "crc32c": base64.b64encode(crc.digest()).decode("ascii"),
        "md5": base64.b64encode(md5.digest()).decode("ascii"),
    }


class GzipPartWriter:
    """Write one part to <path>.tmp, then fsync and rename: a part file is either complete or absent."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self.tmp = self.path.with_name(self.path.name + ".tmp")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._raw = self.tmp.open("wb")
        self._gz = gzip.GzipFile(filename="", mode="wb", fileobj=self._raw, compresslevel=GZIP_LEVEL, mtime=0)
        self._out = io.BufferedWriter(self._gz, buffer_size=1 << 20)
        self.rows = 0

    def write(self, line: bytes) -> None:
        self._out.write(line)
        self.rows += 1

    def close(self) -> Dict[str, Any]:
        self._out.close()  # also closes the GzipFile (writes the trailer)
        self._raw.flush()
        os.fsync(self._raw.fileno())
        self._raw.close()
        os.replace(self.tmp, self.path)
        return file_checksums(self.path)

    def abort(self) -> None:
        for closer in (self._out.close, self._raw.close):
            try:
                closer()
            except Exception:  # already failing: keep the first error
                pass
        self.tmp.unlink(missing_ok=True)


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


# =========================
# GCS
# =========================

def check_run_id(run_id: str) -> str:
    if not _RUN_ID.fullmatch(run_id or ""):
        raise ValueError("run_id: 1-64 characters, letters, digits, '-' and '_', not starting with '-' or '_'")
    return run_id


def part_object_name(prefix: str, run_id: str, source: str, part: int) -> str:
    return f"{prefix}/{run_id}/{source}/part-{part:05d}.jsonl.gz"


def file_object_name(prefix: str, run_id: str, source: str, suffix: str = ".csv") -> str:
    return f"{prefix}/{run_id}/{source}/{source}{suffix}"


def manifest_object_name(prefix: str, run_id: str, source: str) -> str:
    return f"{prefix}/{run_id}/_manifests/{source}.json"


def content_type_for(name: str) -> str:
    return CONTENT_TYPES.get(Path(name).suffix, "application/octet-stream")


class GcsUploader:
    """
    Create-only uploads: if_generation_match=0 makes GCS refuse to replace an
    existing object. GCS checks the CRC32C sent with the upload.
    """

    def __init__(self, bucket: Any):
        self._bucket = bucket

    def upload(self, path: Path, object_name: str, crc32c: str) -> str:
        """Return "uploaded" or "already_present" (same CRC32C); raise ExportError otherwise."""
        from google.api_core.exceptions import PreconditionFailed

        blob = self._bucket.blob(object_name)
        try:
            blob.upload_from_filename(
                str(path),
                content_type=content_type_for(object_name),
                if_generation_match=0,
                checksum="crc32c",
                crc32c_checksum_value=crc32c,
            )
        except PreconditionFailed:
            existing = self._bucket.get_blob(object_name)
            if existing is None:
                raise
            if existing.crc32c != crc32c:
                raise ExportError(f"gs://{self._bucket.name}/{object_name} already exists with a different CRC32C; "
                                  "not overwritten") from None
            return "already_present"
        blob.reload()
        if blob.crc32c != crc32c:
            raise ExportError(f"gs://{self._bucket.name}/{object_name}: CRC32C after upload differs from the local file")
        return "uploaded"


# =========================
# Manifest
# =========================

class Manifest:
    """
    Export state of one source, saved after every part. The same header
    (source, run, file size, limit, key version, ...) is required to resume.
    """

    def __init__(self, header: Dict[str, Any], parts: Optional[List[Dict[str, Any]]] = None, complete: bool = False):
        self.header = header
        self.parts: List[Dict[str, Any]] = parts or []
        self.complete = complete

    @classmethod
    def load_or_new(cls, path: Path, header: Dict[str, Any]) -> "Manifest":
        path = Path(path)
        if not path.exists():
            return cls(header)
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("header") != header:
            changed = sorted(k for k in set(header) | set(data.get("header", {}))
                             if header.get(k) != data.get("header", {}).get(k))
            raise ExportError(f"{path.name} belongs to an export with other settings ({', '.join(changed)}); "
                              "use another run_id or remove the local manifest")
        return cls(header, data.get("parts", []), bool(data.get("complete")))

    @property
    def rows_done(self) -> int:
        return sum(p["rows"] for p in self.parts)

    def totals(self) -> Dict[str, Any]:
        stats: Counter = Counter()
        for p in self.parts:
            stats.update(p.get("stats", {}))
        return {
            "parts": len(self.parts),
            "rows": self.rows_done,
            "bytes": sum(p["bytes"] for p in self.parts),
            "stats": dict(sorted(stats.items())),
        }

    def to_bytes(self) -> bytes:
        data = {"header": self.header, "complete": self.complete, "parts": self.parts, "totals": self.totals()}
        return (json.dumps(data, indent=2, ensure_ascii=False, sort_keys=False) + "\n").encode("utf-8")

    def save(self, path: Path) -> None:
        atomic_write_bytes(path, self.to_bytes())


def build_header(source: str, run_id: str, prefix: str, rows_per_file: Optional[int], limit: Optional[int],
                 key_secret: Optional[str], key_version: Optional[str]) -> Dict[str, Any]:
    header: Dict[str, Any] = {
        "manifest_format": MANIFEST_FORMAT,
        "source": source,
        "run_id": run_id,
        "prefix": prefix,
    }
    if source in MONGO_SOURCES:
        header.update({
            "format": "jsonl.gz",
            "gzip_level": GZIP_LEVEL,
            "order": "_id ascending",
            "resume": RESUME_MODE[source],
            "rows_per_file": rows_per_file,
            "limit": limit,
            "pseudonymization": {
                "algorithm": "HMAC-SHA256, input = label + 0x00 + normalized value, hex output",
                "key_secret": key_secret,
                "key_version": key_version,
                "fields": PSEUDONYM_FIELDS[source],
            },
            "query_string_removed": list(URL_FIELDS) if source == SOURCE_SUMMARY else [],
        })
    else:
        header.update({"format": "csv", "pseudonymization": None})
    return header


# =========================
# Export
# =========================

def open_cursor(collection: Any, source: str, manifest: Manifest, limit: Optional[int]) -> Any:
    query: Dict[str, Any] = {}
    skip = 0
    if manifest.parts:
        if RESUME_MODE[source] == RESUME_AFTER_ID:
            query = {"_id": {"$gt": ObjectId(manifest.parts[-1]["last_id"])}}
        else:
            skip = manifest.rows_done
    cursor = collection.find(query, batch_size=MONGO_BATCH_SIZE).sort("_id", 1)
    if skip:
        cursor = cursor.skip(skip)
    if limit is not None:
        cursor = cursor.limit(limit)
    return cursor


class MongoExport:
    """Export one MongoDB source to parts on disk and (unless upload=False) to GCS."""

    def __init__(self, collection: Any, source: str, run_id: str, pseudo: Pseudonymizer, local_dir: Path,
                 uploader: Optional[GcsUploader], key_secret: str, key_version: str, prefix: str = "export",
                 rows_per_file: int = DEFAULT_ROWS_PER_FILE, limit: Optional[int] = None, keep_local: bool = False):
        if source not in MONGO_SOURCES:
            raise ValueError(f"Not a MongoDB source: {source}")
        if rows_per_file < 1 or (limit is not None and limit < 1):
            raise ValueError("rows_per_file and limit must be positive")
        self.collection = collection
        self.source = source
        self.run_id = check_run_id(run_id)
        self.prefix = prefix
        self.pseudo = pseudo
        self.uploader = uploader
        self.rows_per_file = rows_per_file
        self.limit = limit
        self.keep_local = keep_local or uploader is None  # never delete a part that is not on GCS
        self.local_dir = Path(local_dir) / self.run_id
        self.manifest_path = self.local_dir / "_manifests" / f"{source}.json"
        self.header = build_header(source, self.run_id, prefix, rows_per_file, limit, key_secret, key_version)
        self.transform = TRANSFORMS[source]

    def local_part_path(self, part: int) -> Path:
        return self.local_dir / self.source / f"part-{part:05d}.jsonl.gz"

    def run(self) -> Manifest:
        manifest = Manifest.load_or_new(self.manifest_path, self.header)
        self.rows_at_start = manifest.rows_done
        if manifest.parts:
            logger.info("%s: resuming after %d parts / %d rows", self.source, len(manifest.parts), manifest.rows_done)
        if self.uploader is not None:
            self._upload_pending(manifest)
        if not manifest.complete:
            remaining = None if self.limit is None else self.limit - manifest.rows_done
            if remaining is None or remaining > 0:
                self._export(manifest, remaining)
            manifest.complete = True
            manifest.save(self.manifest_path)
        if self.uploader is not None:
            name = manifest_object_name(self.prefix, self.run_id, self.source)
            info = file_checksums(self.manifest_path)
            status = self.uploader.upload(self.manifest_path, name, info["crc32c"])
            logger.info("%s: manifest %s (%s)", self.source, name, status)
        totals = manifest.totals()
        logger.info("%s: complete, %d parts, %d rows, %d bytes", self.source, totals["parts"], totals["rows"],
                    totals["bytes"])
        return manifest

    def _upload_pending(self, manifest: Manifest) -> None:
        """Upload parts written by an earlier run without upload (or interrupted between write and upload)."""
        for entry in manifest.parts:
            if entry["uploaded"]:
                continue
            path = self.local_part_path(entry["part"])
            if not path.exists() or file_checksums(path)["crc32c"] != entry["crc32c"]:
                raise ExportError(f"{path.name} is missing or changed since it was written; not uploaded")
            self._upload_part(entry, path)
            manifest.save(self.manifest_path)

    def _upload_part(self, entry: Dict[str, Any], path: Path) -> None:
        status = self.uploader.upload(path, entry["object"], entry["crc32c"])
        entry["uploaded"] = True
        logger.info("%s: %s (%s)", self.source, entry["object"], status)
        if not self.keep_local:
            path.unlink()

    def _export(self, manifest: Manifest, limit: Optional[int]) -> None:
        part = len(manifest.parts)
        cursor = open_cursor(self.collection, self.source, manifest, limit)
        writer: Optional[GzipPartWriter] = None
        stats: Counter = Counter()
        first_id: Optional[str] = None
        last_id: Optional[str] = None
        keep_ids = RESUME_MODE[self.source] == RESUME_AFTER_ID
        start = time.monotonic()
        rows_before = manifest.rows_done
        try:
            for doc in cursor:
                if writer is None:
                    writer = GzipPartWriter(self.local_part_path(part))
                    stats = Counter()
                    first_id = None
                if keep_ids:
                    last_id = str(doc["_id"])
                    if first_id is None:
                        first_id = last_id
                writer.write(to_json_line(self.transform(doc, self.pseudo, stats), stats))
                if writer.rows >= self.rows_per_file:
                    self._finish_part(manifest, part, writer, stats, first_id, last_id)
                    writer = None
                    part += 1
                    done = manifest.rows_done - rows_before
                    elapsed = time.monotonic() - start
                    logger.info("%s: part %05d done, %d rows in %.1f s (%.0f rows/s)", self.source, part - 1,
                                done, elapsed, done / elapsed if elapsed else 0.0)
            if writer is not None:
                self._finish_part(manifest, part, writer, stats, first_id, last_id)
                writer = None
        finally:
            if writer is not None:
                writer.abort()
            close = getattr(cursor, "close", None)
            if close is not None:
                close()

    def _finish_part(self, manifest: Manifest, part: int, writer: GzipPartWriter, stats: Counter,
                     first_id: Optional[str], last_id: Optional[str]) -> None:
        rows = writer.rows
        info = writer.close()
        entry: Dict[str, Any] = {
            "part": part,
            "object": part_object_name(self.prefix, self.run_id, self.source, part),
            "rows": rows,
            **info,
            "first_id": first_id,
            "last_id": last_id,
            "stats": dict(sorted(stats.items())),
            "uploaded": False,
        }
        if self.uploader is not None:
            self._upload_part(entry, writer.path)
        manifest.parts.append(entry)
        manifest.save(self.manifest_path)


def count_csv_records(path: Path) -> Tuple[List[str], int]:
    """(header, number of records), counting quoted line breaks correctly."""
    with Path(path).open(newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, [])
        return header, sum(1 for _ in reader)


def upload_file_source(path: Path, source: str, run_id: str, local_dir: Path, uploader: GcsUploader,
                       prefix: str = "export", required_column: str = "product_id") -> Manifest:
    """Upload a CSV as it is (product_names: public catalog data, no pseudonymization), with a manifest."""
    path = Path(path)
    run_id = check_run_id(run_id)
    header_row, rows = count_csv_records(path)
    if required_column not in header_row:
        raise ExportError(f"{path.name} has no column {required_column!r}")
    manifest_path = Path(local_dir) / run_id / "_manifests" / f"{source}.json"
    manifest = Manifest.load_or_new(manifest_path, build_header(source, run_id, prefix, None, None, None, None))
    info = file_checksums(path)
    if manifest.parts and manifest.parts[0]["crc32c"] != info["crc32c"]:
        raise ExportError(f"{path.name} changed since the manifest of run {run_id} was written")
    if not manifest.complete:
        name = file_object_name(prefix, run_id, source, path.suffix)
        entry = {"part": 0, "object": name, "rows": rows, **info, "columns": header_row, "uploaded": False}
        logger.info("%s: %s (%s)", source, name, uploader.upload(path, name, info["crc32c"]))
        entry["uploaded"] = True
        manifest.parts = [entry]
        manifest.complete = True
        manifest.save(manifest_path)
    name = manifest_object_name(prefix, run_id, source)
    status = uploader.upload(manifest_path, name, file_checksums(manifest_path)["crc32c"])
    logger.info("%s: %d rows uploaded, manifest %s (%s)", source, rows, name, status)
    return manifest
