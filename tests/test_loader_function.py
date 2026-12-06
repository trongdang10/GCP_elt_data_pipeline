"""
Tests for the Cloud Function entry point cloud_functions/bq_gcs_loader/main.py
(decision log [2.5], step 2.5b).

Offline only. functions_framework is not installed locally (Poetry group
"function" is optional), so a stand-in module provides the cloud_event
decorator; handle_manifest_event is replaced to check what the handler
passes in and how it logs each outcome.

    python -m unittest discover -s tests -v
"""

import contextlib
import importlib.util
import io
import json
import os
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

from gcp_data_collection.bq_load import LoadError

REPO = Path(__file__).resolve().parent.parent
MAIN = REPO / "cloud_functions" / "bq_gcs_loader" / "main.py"
ENV = {"PROJECT_ID": "test-project", "RAW_BUCKET": "test-bucket", "BQ_LOCATION": "europe-west1"}


class FakeEvent(dict):
    def __init__(self, data, event_id="ev-1"):
        super().__init__(id=event_id)
        self.data = data


def load_main(env=ENV):
    stub = types.ModuleType("functions_framework")
    stub.cloud_event = lambda f: f
    with mock.patch.dict(sys.modules, {"functions_framework": stub}), mock.patch.dict(os.environ, env, clear=False), \
            mock.patch("logging.basicConfig"):  # keep the test process's logging as it is
        spec = importlib.util.spec_from_file_location("loader_main_under_test", MAIN)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    module._clients.update({"bq": object(), "bucket": types.SimpleNamespace(name="test-bucket")})
    return module


def call(module, data, handler_result=None, handler_error=None):
    calls = []

    def fake_handler(*args, **kwargs):
        calls.append((args, kwargs))
        if handler_error:
            raise handler_error
        return dict(handler_result)

    out = io.StringIO()
    with mock.patch.object(module, "handle_manifest_event", fake_handler), contextlib.redirect_stdout(out):
        module.on_object_finalized(FakeEvent(data))
    logs = [json.loads(line) for line in out.getvalue().splitlines()]
    return calls, logs


class LoaderFunctionTests(unittest.TestCase):
    def setUp(self):
        self.main = load_main()
        self.data = {"bucket": "test-bucket", "name": "export/20261206/_manifests/summary.json", "generation": "1"}

    def test_passes_event_and_settings(self):
        calls, logs = call(self.main, self.data, {"action": "skip", "table": "t"})
        args, kwargs = calls[0]
        self.assertEqual(args[2:], ("test-bucket", "export/20261206/_manifests/summary.json"))
        self.assertEqual(kwargs["project"], "test-project")
        self.assertEqual(kwargs["raw_dataset"], "glamira_raw")
        self.assertEqual(kwargs["sandbox_dataset"], "glamira_sandbox")
        self.assertEqual(kwargs["prefix"], "export")
        self.assertTrue((kwargs["schema_dir"] / "summary.json").name == "summary.json")
        self.assertEqual(logs[0]["severity"], "INFO")
        self.assertEqual(logs[0]["event_id"], "ev-1")

    def test_load_ok_and_mismatch(self):
        ok = {"action": "load", "run_id": "20261206", "source": "summary",
              "load": {"status": "ok", "table": "p.d.summary", "job_id": "j1", "manifest_rows": 5, "output_rows": 5,
                       "table_rows": 5}}
        _, logs = call(self.main, self.data, ok)
        self.assertEqual((logs[0]["severity"], logs[0]["job_id"], logs[0]["table_rows"]), ("INFO", "j1", 5))
        bad = {**ok, "load": {**ok["load"], "status": "row_mismatch", "table_rows": 4}}
        _, logs = call(self.main, self.data, bad)
        self.assertEqual(logs[0]["severity"], "ERROR")

    def test_refuse_is_warning_ignored_is_debug(self):
        _, logs = call(self.main, self.data, {"action": "refuse", "table": "t", "table_export_run": "20261207"})
        self.assertEqual(logs[0]["severity"], "WARNING")
        _, logs = call(self.main, self.data, {"action": "ignored", "reason": "not a manifest"})
        self.assertEqual(logs[0]["severity"], "DEBUG")

    def test_errors_logged_not_raised(self):
        for err in (LoadError("manifest not complete"), RuntimeError("boom")):
            _, logs = call(self.main, self.data, handler_error=err)
            self.assertEqual(logs[0]["severity"], "ERROR")
            self.assertIn(type(err).__name__ if not isinstance(err, LoadError) else "load stopped", logs[0]["message"])

    def test_missing_settings(self):
        main = load_main({"PROJECT_ID": "", "RAW_BUCKET": ""})
        calls, logs = call(main, self.data, {"action": "skip"})
        self.assertEqual(calls, [])
        self.assertEqual(logs[0]["severity"], "ERROR")


class DeployLayoutTests(unittest.TestCase):
    """The files deploy_loader.sh copies must exist, and the function must not need pymongo / bson."""

    def test_deploy_inputs_exist(self):
        for rel in ("cloud_functions/bq_gcs_loader/main.py", "cloud_functions/bq_gcs_loader/requirements.txt",
                    "src/gcp_data_collection/bq_load.py", "src/gcp_data_collection/export_layout.py",
                    "schemas/bigquery/summary.json", "schemas/bigquery/ip_locations.json",
                    "schemas/bigquery/product_names.json"):
            self.assertTrue((REPO / rel).is_file(), rel)
        self.assertFalse((REPO / "cloud_functions" / "bq_gcs_loader" / "schemas").exists())

    def test_function_code_needs_no_mongo(self):
        for rel in ("src/gcp_data_collection/bq_load.py", "src/gcp_data_collection/export_layout.py",
                    "cloud_functions/bq_gcs_loader/main.py"):
            text = (REPO / rel).read_text()
            for banned in ("import pymongo", "from pymongo", "import bson", "from bson",
                           "gcp_data_collection.export import", "gcp_data_collection.mongo"):
                self.assertNotIn(banned, text, f"{rel}: {banned}")

    def test_function_requirements_hashed(self):
        lines = (REPO / "cloud_functions" / "bq_gcs_loader" / "requirements.txt").read_text().splitlines()
        pins = [l for l in lines if l and not l.startswith((" ", "#"))]
        self.assertTrue(pins)
        for line in pins:
            self.assertIn("==", line, line)
        text = "\n".join(lines)
        self.assertEqual(text.count("--hash=sha256:") >= len(pins), True)
        for name in ("functions-framework==", "google-cloud-bigquery==", "google-cloud-storage=="):
            self.assertIn(name, text)
        self.assertNotIn("pymongo", text)


if __name__ == "__main__":
    unittest.main()
