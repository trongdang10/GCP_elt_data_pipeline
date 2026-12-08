# Glamira Data Pipeline

This project restores the Glamira tracking dataset into MongoDB on a private GCP VM, profiles it, enriches IPs with locations, builds product URLs and crawls product names (Phase 1), then exports the data pseudonymized to Cloud Storage and loads it into a BigQuery raw layer, automatically through a Cloud Function, with profiling and reconciliation checks (Phase 2). dbt then builds a tested star schema and a de-identified mart, which a Looker Studio dashboard reads (Phase 3). Below are the prerequisites, setup, and the commands for each stage.

![Glamira ELT pipeline on Google Cloud](docs/diagrams/architecture.png)

## Documentation
- [docs/architecture.md](docs/architecture.md) — data flow, automated load sequence and security boundaries (diagrams).
- [docs/architecture_decisions.md](docs/architecture_decisions.md) — timeline and the main design decisions with their alternatives and trade-offs.
- [docs/run_metrics.md](docs/run_metrics.md) — measured durations, sizes, costs and unit rates.
- [docs/data_dictionary.md](docs/data_dictionary.md) — every field in MongoDB and the BigQuery raw layer, data quality findings and data rules.
- [docs/data_model.md](docs/data_model.md) — star schema, how the dbt layers are built, and the mart for dashboards.
- [docs/user_guide.md](docs/user_guide.md) — for dashboard readers: metric definitions, known limitations, access.
- [docs/Glamira_Sales_Dashboard.pdf](docs/Glamira_Sales_Dashboard.pdf) — the Looker Studio dashboard as a PDF.

This project was built with an AI assistant (Claude), which proposed options and drafted code and documentation; every decision was made, run and checked by the project owner.

## Prerequisites
- Python 3.12+ and Poetry on the local machine; the Google Cloud CLI (`gcloud`, `bq`).
- On the VM: MongoDB 8.0 and its tools (`mongorestore`, `mongosh`), installed by step 3.
- IP2Location DB3 BIN file (licensed, not in the repository) at `input/IP-COUNTRY-REGION-CITY.BIN`, or pass `--bin-path`.
- Network access to the Glamira shops if running the product-name crawler.
- For Phase 3: Python 3.12 or 3.13 for the separate dbt project in `dbt/` (dbt-core 1.11, dbt-bigquery 1.12), and a Google account for Looker Studio.

## Environment setup
Authentication uses Application Default Credentials; no service account key files are used.
```bash
gcloud auth application-default login
cp config/env_variable.sh.example config/env_variable.sh
```
Edit `config/env_variable.sh` (git-ignored) for your project, region and bucket, then:
```bash
source config/env_variable.sh
poetry install
```
The MongoDB password and the pseudonymization key are read from Secret Manager at runtime, never from a file or an environment variable.

## Procedure Steps
Scripts that read MongoDB run on the VM (MongoDB listens on `127.0.0.1` only) after `source ~/glamira/config/vm_env.sh`; the others run on the local machine after `source config/env_variable.sh`.

1) **Validate config**  
   ```bash
   poetry run python scripts/1_validate_settings.py
   ```

2) **Upload the raw Glamira dump to GCS**  
   ```bash
   poetry run python scripts/2_upload_glamira.py
   ```

3) **Network, VM, code and MongoDB**  
   - Network (no external IP, SSH through IAP, Cloud NAT only while needed): `bash scripts/3a_setup_network.sh up`; delete the billable NAT afterwards with `bash scripts/3a_setup_network.sh nat-down`.
   - Create the VM: `poetry run python scripts/3_create_vm.py --dry-run`, then without `--dry-run`.
   - Copy the committed code to the VM over IAP:
     ```bash
     git archive HEAD | gcloud compute ssh glamira-mongo-vm --zone=$GCP_ZONE --tunnel-through-iap --command="mkdir -p ~/glamira && tar -xf - -C ~/glamira"
     ```
   - On the VM, a virtual environment from the hash-pinned `requirements.txt` (wheels only), plus a `.pth` file in its `site-packages` that adds `~/glamira/src` and `~/glamira` to the import path:
     ```bash
     python3 -m venv ~/glamira/.venv
     ~/glamira/.venv/bin/pip install --require-hashes --only-binary :all: -r ~/glamira/requirements.txt
     ```
   - Install and secure MongoDB on the VM (passwords from Secret Manager): `bash scripts/4_install_mongo.sh all` (or `install`, `users`, `verify` one by one).

4) **Restore MongoDB from the GCS dump** (on the VM)  
   ```bash
   bash scripts/5_mongodb_restore.sh all
   ```
   - Phases: `download` (streams the dump from GCS and extracts it, no tar on disk), `restore`, `verify`, `cleanup` (deletes the extracted dump); `all` = download + restore + verify.
   - Run `source config/vm_env.sh` first. Defaults: `gs://${GCS_RAW_BUCKET}/glamira_ubl_oct2019_nov2019.tar.gz` → database `glamira`.
   - Override via env vars: `GCS_URI`, `WORK_DIR`, `SRC_DB`, `WORKERS`, `EXPECTED_DOCS`.

5) **Schema profiling** (on the VM)  
   Full scan per event type (`collection`), plus server-side aggregations (counts, distinct values, BSON types). `--sample N` profiles N random documents first as a quick test. Values of personal fields are never written, only their format:
   ```bash
   ~/glamira/.venv/bin/python ~/glamira/scripts/6_schema_profiler.py --sample 100000
   ~/glamira/.venv/bin/python ~/glamira/scripts/6_schema_profiler.py
   ~/glamira/.venv/bin/python ~/glamira/scripts/6b_aggregation_profiler.py
   ```
   Outputs: `output/schema_profile_<mode>.csv`, `output/schema_fields_<mode>.txt`, `output/schema_profile_<mode>_run.json`, `output/aggregation_profile_<mode>.json` (`<mode>` = `full` or `sample<N>`). The results are documented in [docs/data_dictionary.md](docs/data_dictionary.md).

6) **IP location enrichment** (on the VM)  
   Looks up every distinct `summary.ip` in the IP2Location BIN; placeholder answers become NULL and every IP gets a `lookup_status`. The results are written to a build collection that replaces `ip_locations` only if it holds exactly one document per distinct IP (`--sample` runs write `ip_locations_sample`):
   ```bash
   ~/glamira/.venv/bin/python ~/glamira/scripts/7_process_ip_location.py --sample 100000
   ~/glamira/.venv/bin/python ~/glamira/scripts/7_process_ip_location.py
   ```
   Outputs: collection `ip_locations`, `output/ip_locations_<mode>.csv` (raw IPs: stays on the VM, never copied off it) and `output/ip_locations_<mode>_run.json` (counts only).

7) **Build the product id → URL list** (on the VM)  
   ```bash
   ~/glamira/.venv/bin/python ~/glamira/scripts/8_build_product_urls.py --sample 100000
   ~/glamira/.venv/bin/python ~/glamira/scripts/8_build_product_urls.py
   ```
   Creates collection `product_urls` and `output/product_urls_<mode>.csv` (product_id, store URL without query string, event counts, store hosts by events). A full run also counts `checkout_success` cart lines whose product is not in the list and writes every such id to `output/cart_missing_product_ids.csv`; `--cart-check-only` does only that, against the existing `product_urls`.

8) **Product name crawler** (on the local machine, no MongoDB needed)  
   Reads `output/1.9b_product_urls/product_urls_full.csv` (the step 7 CSV copied from the VM; + optional cart ids from `8_build_product_urls.py --cart-check-only`) and asks the store's product data endpoint, English stores first, at 2 requests/s by default. It respects robots.txt, waits on 429, stops when it is being blocked, and can be resumed:
   ```bash
   poetry run python scripts/10_crawl_product_names.py --sample 200 --extra-ids output/1.10b_cart_product_check/cart_missing_product_ids.csv
   caffeinate -i poetry run python scripts/10_crawl_product_names.py --extra-ids output/1.10b_cart_product_check/cart_missing_product_ids.csv
   ```
   Outputs `output/1.10_product_names/product_names_<mode>.csv` (one row per product with `crawl_status`), a JSONL checkpoint and a run summary.

9) **Export to GCS** (summary and ip_locations on the VM, product_names on the Mac)  
   Pseudonymizes `email_address`, `ip`, `device_id`, `user_id_db` (and `ip_locations._id`) with HMAC-SHA256 (key in Secret Manager `pseudonym-hmac-key`, pinned version), cuts query strings from `current_url` / `referrer_url`, and writes gzip JSON Lines parts of 1,000,000 rows in `_id` order. Uploads never overwrite an existing object; rerunning the same command resumes after the last finished part:
   ```bash
   ~/glamira/.venv/bin/python scripts/11_export_to_gcs.py --source summary --run-id sample-01 --limit 100000 --rows-per-file 50000 --no-upload
   ~/glamira/.venv/bin/python scripts/11_export_to_gcs.py --source summary --run-id 20261207
   ~/glamira/.venv/bin/python scripts/11_export_to_gcs.py --source ip_locations --run-id 20261207
   poetry run python scripts/11_export_to_gcs.py --source product_names --run-id 20261207
   ```
   Objects: `gs://<bucket>/export/<run_id>/<source>/part-NNNNN.jsonl.gz` (`product_names/product_names.csv`) and one manifest per source in `export/<run_id>/_manifests/` (rows, bytes, CRC32C, MD5 per part, key version, counts).
   Retention: bucket lifecycle rules delete every object under `export/` 30 days after it was written and the source dump `glamira_ubl_*` after 180 days (then 7 more days in soft delete). The rules are kept in `config/gcs/raw_bucket_lifecycle.json`:
   ```bash
   gcloud storage buckets update gs://<bucket> --lifecycle-file=config/gcs/raw_bucket_lifecycle.json
   ```

10) **Load to BigQuery** (on the Mac, your ADC; no VM needed)  
   One load job per source into `<project>.glamira_raw.<source>`, from the objects listed in the export manifest (no wildcard), after checking their size and CRC32C. Schemas are declared in `schemas/bigquery/<source>.json` (no autodetect; `JSON` for fields whose shape changes, such as `option`); a bad row or an unknown field fails the whole job. The dataset is created in `GCP_REGION` if missing. A table that already holds rows is only overwritten with `--replace`. The script exits non-zero unless the table holds exactly the rows of the manifest:
   ```bash
   poetry run python scripts/12_load_to_bigquery.py --source summary --run-id 20261206 --check-only
   poetry run python scripts/12_load_to_bigquery.py --source summary --run-id 20261206
   poetry run python scripts/12_load_to_bigquery.py --source ip_locations --run-id 20261206
   poetry run python scripts/12_load_to_bigquery.py --source product_names --run-id 20261206
   ```
   Run summaries: `output/2.4_bigquery_load/<run_id>/<source>_load.json` (job id, rows, bytes, duration).

11) **Automatic load: Cloud Function `bq-gcs-loader`** (Cloud Run function, gen2)  
   Triggered by every new object in the raw bucket; it acts only on `export/<run_id>/_manifests/<source>.json`, which the export writes last, and then runs the same checks and load job as step 10. Run ids `YYYYMMDD[-suffix]` load into `glamira_raw`, `sample-...` into `glamira_sandbox` (tables expire after a day), anything else is ignored. A table keeps the newest complete export: the same run is skipped, a newer run replaces the table, an older run is refused. The function never creates datasets and is not retried on failure (rerun step 10 by hand). Identities: runtime `glamira-loader`, trigger `glamira-trigger`; ingress internal-only, no unauthenticated calls, one instance:
   ```bash
   bash cloud_functions/deploy_loader.sh --dry-run
   bash cloud_functions/deploy_loader.sh
   ```
   The function's `requirements.txt` (with hashes) comes from the optional Poetry group `function`: after changing dependencies run `poetry lock` and `poetry export --only function -o cloud_functions/bq_gcs_loader/requirements.txt`.

12) **Profile the raw layer** (on the Mac, your ADC; no VM needed)  
   Reads the live schema of each table (and reports differences from `schemas/bigquery/<table>.json`), then computes per column: non-null / null, empty strings, exact distinct count, length, values that cast to INT64 / FLOAT64 / BOOL, pseudonym format, min / max, true / false, JSON types, array sizes and top 10 values (only values seen in at least 100 rows). `summary` is profiled per event type (`collection`) and as a whole in one scan; `cart_products` after `UNNEST`. Columns classified as sensitive (pseudonyms, ids, URLs, user agent, search text, IP city / region) get counts only; an unclassified column is treated as sensitive. Every query is dry-run first and the run stops above `--max-gib` (default 30). Rows are appended to `<project>.glamira_audit.column_profile` (dataset and table created if missing); a profile run that already has rows for a table is refused:
   ```bash
   poetry run python scripts/13_profile_bigquery.py --tables product_names ip_locations --dry-run-only
   poetry run python scripts/13_profile_bigquery.py --tables product_names ip_locations
   poetry run python scripts/13_profile_bigquery.py --tables summary
   ```
   Run summaries and the rows written: `output/2.6b_bigquery_profile/<run_id>/`.

13) **dbt: staging, core and mart** (on the Mac; dbt runs as the service account `glamira-dbt`, no key file)  
   One-time setup (project owner): a service account `glamira-dbt` with `roles/bigquery.jobUser` on the project, `roles/bigquery.dataViewer` on `glamira_raw` and `roles/bigquery.dataEditor` on four datasets in `GCP_REGION`: `glamira_dbt_dev` (default table expiration 7 days), `glamira_staging`, `glamira_core`, `glamira_mart`. Your own account needs `roles/iam.serviceAccountTokenCreator` on that service account only. Set `DBT_SA` in `config/env_variable.sh` (see the example file).  
   dbt is a separate Poetry project with its own lock file (hash-checked, wheels only). From the repository root, with no other virtual environment active:
   ```bash
   cd dbt
   poetry install
   source ../config/env_variable.sh
   .venv/bin/dbt debug
   .venv/bin/dbt build
   .venv/bin/dbt build --target prod
   ```
   `dbt build` loads the three reference tables in `seeds/` (shop domains, currency symbols, ECB monthly rates), builds every model and runs every test in dependency order; a failing test skips the models after it. The default target `dev` writes everything to `glamira_dbt_dev`; `--target prod` writes `staging/` models to `glamira_staging`, `core/` to `glamira_core` and `mart/` to `glamira_mart`. Each query is refused above 30 GB billed (`DBT_MAX_BYTES_BILLED` changes it). Five warnings are expected and list known data issues (quantity outliers, unit prices above 50,000 €, currencies without an ECB rate, one unreadable price). `fact_sales_order` is incremental by day; after changing a threshold in `dbt_project.yml` (`vars`), a reference table or a macro, rebuild it in full:
   ```bash
   .venv/bin/dbt build --select fact_sales_order+ --full-refresh --target prod
   ```
   Model and column descriptions are written to BigQuery as well. `dbt docs generate` followed by `dbt docs serve` shows them with the lineage graph in a local browser ([screenshot](docs/diagrams/dbt_lineage.png)).

14) **Looker Studio dashboard** (in the browser)  
   Add a BigQuery data source on the table `glamira_mart.mart_sales_order_line` (no custom query), with **Data credentials: Viewer**, data freshness 12 hours, and field editing in reports, community visualisations and native functions turned off; define the metrics there once (orders = `SUM(order_count)`, revenue = `SUM(revenue_eur)`; definitions in [docs/user_guide.md](docs/user_guide.md)). A viewer needs `roles/bigquery.dataViewer` on `glamira_mart` and `roles/bigquery.jobUser` in the project; never grant project-level Viewer, which also opens the other datasets.

## Outputs
Defaults of each script (`--output-dir` changes them). Files copied back from the VM are kept in one folder per step, named `<step>_<name>` (for example `output/1.9b_product_urls/`). `logs/` and `output/` are git-ignored.
- `output/schema_profile_<mode>.csv`, `output/schema_fields_<mode>.txt`, `output/aggregation_profile_<mode>.json` — schema profiling (step 5).
- `output/ip_locations_<mode>.csv` — IP locations with raw IPs; stays on the VM (step 6).
- `output/product_urls_<mode>.csv`, `output/cart_missing_product_ids.csv` — product URLs and cart-only product ids (step 7).
- `output/1.10_product_names/product_names_full.csv` — one product name per product id, with crawl status and store (step 8).
- `output/2.3_gcs_export/<run_id>/` — local copies of the export manifests and run summaries (step 9).
- `output/2.4_bigquery_load/<run_id>/` — load summaries (step 10).
- `output/2.6b_bigquery_profile/<run_id>/` — profile run summaries and rows (step 12).
- `logs/<script>.log` — one log per script (for example `export_to_gcs.log`, `load_to_bigquery.log`); no personal data.
- BigQuery datasets `glamira_staging`, `glamira_core`, `glamira_mart` (step 13); dbt's own files in `dbt/target/` and `dbt/logs/` (git-ignored; the log holds the SQL that ran).
