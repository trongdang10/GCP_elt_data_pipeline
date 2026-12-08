"""
End-to-end architecture image with GCP icons, for the README and posts
(decision log [3.4a]). The same flow as diagram 1 in docs/architecture.md:
keep both in step when the pipeline changes.

Needs Graphviz (brew install graphviz) and the docs dependency group:

    poetry install --with docs
    poetry run python docs/diagrams/architecture.py

Writes docs/diagrams/architecture.png. Edge colours follow the data
classes of docs/architecture.md: red raw personal data, amber pseudonymized,
green de-identified, grey no personal data.
"""

import importlib
from pathlib import Path

from diagrams import Cluster, Diagram, Edge

OUT = Path(__file__).resolve().parent / "architecture"

RAW = "#b02a37"
PSEUDO = "#b08800"
DEID = "#146c43"
NONE = "#6c757d"


def node_class(*candidates: str):
    """First icon class that exists in the installed diagrams version ("module.Class")."""
    for candidate in candidates:
        module_name, _, class_name = candidate.rpartition(".")
        try:
            cls = getattr(importlib.import_module(module_name), class_name, None)
        except ImportError:
            cls = None
        if cls is not None:
            return cls
    raise ImportError(f"none of {candidates} exists in this diagrams version")


ComputeEngine = node_class("diagrams.gcp.compute.ComputeEngine")
Functions = node_class("diagrams.gcp.compute.Functions")
GCS = node_class("diagrams.gcp.storage.GCS")
BigQuery = node_class("diagrams.gcp.analytics.Bigquery", "diagrams.gcp.analytics.BigQuery")
Mongodb = node_class("diagrams.onprem.database.Mongodb")
Python = node_class("diagrams.programming.language.Python")
Dbt = node_class("diagrams.onprem.analytics.Dbt", "diagrams.generic.blank.Blank")
Looker = node_class("diagrams.gcp.analytics.Looker", "diagrams.saas.analytics.Looker",
                    "diagrams.onprem.client.Users")
Laptop = node_class("diagrams.onprem.client.Client")
File = node_class("diagrams.generic.storage.Storage")
Internet = node_class("diagrams.onprem.network.Internet", "diagrams.generic.network.Subnet")


def edge(color: str, label: str = "", style: str = "solid") -> Edge:
    return Edge(color=color, label=label, style=style, fontcolor=color, fontsize="11")


graph_attr = {"fontsize": "20", "pad": "0.4", "nodesep": "0.4", "ranksep": "0.7"}

with Diagram("Glamira ELT pipeline on Google Cloud", filename=str(OUT), outformat="png",
             direction="LR", show=False, graph_attr=graph_attr):

    # Declared first so they sit on top: the laptop (crawler, dbt) is outside Google Cloud.
    shop = Internet("Glamira shops\nproduct data")
    with Cluster("Laptop"):
        crawler = Laptop("Name crawler\n2 requests/s")
        dbt = Dbt("dbt CLI\nimpersonates glamira-dbt")

    dump = File("MongoDB dump\n5.5 GB tar")
    looker = Looker("Looker Studio\nviewer's credentials")

    with Cluster("Google Cloud, europe-west1"):
        with Cluster("Raw bucket"):
            gcs_dump = GCS("Source dump\ndeleted after 180 days")

        with Cluster("Compute Engine VM, no public IP\n(Phases 1-2, then deleted)"):
            mongo = Mongodb("MongoDB 8.0\n41.4 M events")
            ipdb = File("IP2Location DB")
            jobs = Python("IP geolocation\nproduct URLs")
            export = Python("Export\nHMAC pseudonyms")

        with Cluster("Raw bucket "):
            gcs_export = GCS("export/<run_id>/\nparts + manifest")

        loader = Functions("bq-gcs-loader\nmanifest-triggered")

        with Cluster("BigQuery"):
            raw = BigQuery("glamira_raw")
            staging = BigQuery("glamira_staging\nviews")
            core = BigQuery("glamira_core\nstar schema")
            mart = BigQuery("glamira_mart\nde-identified")

    dump >> edge(RAW) >> gcs_dump
    gcs_dump >> edge(RAW, "restore") >> mongo
    mongo >> edge(RAW) >> jobs
    ipdb >> edge(NONE) >> jobs
    mongo >> edge(RAW) >> export
    jobs >> edge(NONE, "product URLs", "dashed") >> crawler
    shop >> edge(NONE) >> crawler
    crawler >> edge(NONE, "product names") >> gcs_export
    export >> edge(PSEUDO, "JSONL gzip") >> gcs_export
    gcs_export >> edge(PSEUDO, "manifest event") >> loader
    loader >> edge(PSEUDO, "load job") >> raw
    raw >> edge(PSEUDO) >> staging
    staging >> edge(PSEUDO) >> core
    core >> edge(DEID) >> mart
    mart >> edge(DEID) >> looker
    dbt >> edge(NONE, "builds", "dashed") >> staging

print(f"wrote {OUT}.png")
