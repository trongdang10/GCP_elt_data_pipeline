# Glamira Data Pipeline

This project ingests the Glamira dataset, restores it into MongoDB, profiles the schema, enriches IPs, builds product URL mappings, and crawls product names. Below are the prerequisites, setup, and step-by-step commands to run each stage.

## Prerequisites
- Python 3.12+, Poetry, MongoDB CLI tools (`mongorestore`, `mongosh`).
- GCP CLI (`gsutil` or `gcloud storage`) to pull the dump from GCS.
- IP2Location BIN file (set `BIN_PATH` in scripts/7_process_ip_location.py).
- Network access to the Glamira sites if running the product-name crawler.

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
1) **Validate config**  
   ```bash
   poetry run python scripts/1_validate_settings.py
   ```

2) **Upload/download raw Glamira data**  
   - Upload to GCS if needed: `poetry run python scripts/2_upload_glamira.py`
   - (VM) Download/restore: see steps 4–5.

3) **Provision VM / install MongoDB**  
   - Create VM (if using script): `poetry run python scripts/3_create_vm.py`
   - Install MongoDB on VM: `bash scripts/4_install_mongo.sh`

4) **Restore MongoDB from GCS dump** (on VM)  
   ```bash
   bash scripts/5_mongodb_restore.sh
   ```
   - Run `source config/vm_env.sh` first. Defaults: `gs://${GCS_RAW_BUCKET}/glamira_ubl_oct2019_nov2019.tar.gz` → database `glamira`.
   - Override via env vars: `GCS_URI`, `WORK_DIR`, `SRC_DB`, `WORKERS`, `EXPECTED_DOCS`.

5) **Schema profiling / data dictionary**  
   ```bash
   poetry run python scripts/6_data_dict.py
   ```
   Outputs: `output/schema_fields.txt`, `output/schema_profile.csv`.

6) **Build the product id → URL list** (on the VM)  
   ```bash
   ~/glamira/.venv/bin/python scripts/8_build_product_urls.py --sample 100000
   ~/glamira/.venv/bin/python scripts/8_build_product_urls.py
   ```
   Creates collection `product_urls` and `output/product_urls_full.csv` (product_id, store URL without query string, event counts, store hosts by events). A full run also counts `checkout_success` cart lines whose product is not in the list and writes every such id to `output/cart_missing_product_ids.csv`; `--cart-check-only` does only that, against the existing `product_urls`.

8) **IP location enrichment**  
   Set `BIN_PATH` in `scripts/7_process_ip_location.py` to your IP2Location BIN, then run:
   ```bash
   poetry run python scripts/7_process_ip_location.py
   ```
   Outputs rotated CSVs `output/ip_locations_*.csv` and upserts into Mongo `ip_locations` collection.

9) **Product name crawler** (runs on the Mac, no MongoDB needed)  
   Reads `output/1.9b_product_urls/product_urls_full.csv` (+ optional cart ids from `8_build_product_urls.py --cart-check-only`) and asks the store's product data endpoint, English stores first, at 2 requests/s by default. It respects robots.txt, waits on 429, stops when it is being blocked, and can be resumed:
   ```bash
   poetry run python scripts/10_crawl_product_names.py --sample 200 --extra-ids output/1.10b_cart_product_check/cart_missing_product_ids.csv
   caffeinate -i poetry run python scripts/10_crawl_product_names.py --extra-ids output/1.10b_cart_product_check/cart_missing_product_ids.csv
   ```
   Outputs `output/1.10_product_names/product_names_<mode>.csv` (one row per product with `crawl_status`), a JSONL checkpoint and a run summary.

10) **Export to GCS** (summary and ip_locations on the VM, product_names on the Mac)  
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

11) **Load to BigQuery** (on the Mac, your ADC; no VM needed)  
   One load job per source into `<project>.glamira_raw.<source>`, from the objects listed in the export manifest (no wildcard), after checking their size and CRC32C. Schemas are declared in `schemas/bigquery/<source>.json` (no autodetect; `JSON` for fields whose shape changes, such as `option`); a bad row or an unknown field fails the whole job. The dataset is created in `GCP_REGION` if missing. A table that already holds rows is only overwritten with `--replace`. The script exits non-zero unless the table holds exactly the rows of the manifest:
   ```bash
   poetry run python scripts/12_load_to_bigquery.py --source summary --run-id 20261206 --check-only
   poetry run python scripts/12_load_to_bigquery.py --source summary --run-id 20261206
   poetry run python scripts/12_load_to_bigquery.py --source ip_locations --run-id 20261206
   poetry run python scripts/12_load_to_bigquery.py --source product_names --run-id 20261206
   ```
   Run summaries: `output/2.4_bigquery_load/<run_id>/<source>_load.json` (job id, rows, bytes, duration).

12) **Automatic load: Cloud Function `bq-gcs-loader`** (Cloud Run function, gen2)  
   Triggered by every new object in the raw bucket; it acts only on `export/<run_id>/_manifests/<source>.json`, which the export writes last, and then runs the same checks and load job as step 11. Run ids `YYYYMMDD[-suffix]` load into `glamira_raw`, `sample-...` into `glamira_sandbox` (tables expire after a day), anything else is ignored. A table keeps the newest complete export: the same run is skipped, a newer run replaces the table, an older run is refused. The function never creates datasets and is not retried on failure (rerun step 11 by hand). Identities: runtime `glamira-loader`, trigger `glamira-trigger`; ingress internal-only, no unauthenticated calls, one instance:
   ```bash
   bash cloud_functions/deploy_loader.sh --dry-run
   bash cloud_functions/deploy_loader.sh
   ```
   The function's `requirements.txt` (with hashes) comes from the optional Poetry group `function`: after changing dependencies run `poetry lock` and `poetry export --only function -o cloud_functions/bq_gcs_loader/requirements.txt`.

13) **Profile the raw layer** (on the Mac, your ADC; no VM needed)  
   Reads the live schema of each table (and reports differences from `schemas/bigquery/<table>.json`), then computes per column: non-null / null, empty strings, exact distinct count, length, values that cast to INT64 / FLOAT64 / BOOL, pseudonym format, min / max, true / false, JSON types, array sizes and top 10 values (only values seen in at least 100 rows). `summary` is profiled per event type (`collection`) and as a whole in one scan; `cart_products` after `UNNEST`. Columns classified as sensitive (pseudonyms, ids, URLs, user agent, search text, IP city / region) get counts only; an unclassified column is treated as sensitive. Every query is dry-run first and the run stops above `--max-gib` (default 30). Rows are appended to `<project>.glamira_audit.column_profile` (dataset and table created if missing); a profile run that already has rows for a table is refused:
   ```bash
   poetry run python scripts/13_profile_bigquery.py --tables product_names ip_locations --dry-run-only
   poetry run python scripts/13_profile_bigquery.py --tables product_names ip_locations
   poetry run python scripts/13_profile_bigquery.py --tables summary
   ```
   Run summaries and the rows written: `output/2.6b_bigquery_profile/<run_id>/`.

## Outputs
- `output/schema_fields.txt`, `output/schema_profile.csv` — schema profiling.
- `output/product_urls_full.csv` — product_id → store URL (no query string) and store hosts.
- `output/ip_locations_*.csv` — enriched IP geolocation data.
- `output/1.10_product_names/product_names_full.csv` — one product name per product id, with crawl status and store.
- Logs in `logs/` for crawlers and enrichment scripts.
