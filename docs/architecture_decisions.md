# Architecture decisions

Glamira ELT pipeline on Google Cloud: raw tracking events → MongoDB on a VM → pseudonymized export to Cloud Storage → BigQuery raw layer, loaded automatically by a Cloud Function → dbt star schema and a de-identified mart → Looker Studio dashboard. The data flow and security boundaries are drawn in [architecture.md](architecture.md).

This project is a rebuild. The first build (November to December 2025) worked, but it ran with an Owner service account, a public VM, plain-text personal data in every copy, and no unit tests. The rebuild (from November 2026) goes through the same steps with security, data governance and measured results first. Where a number from the first build helps, it is shown next to the new one.

The work was done with an AI assistant (Claude), which proposed options and drafted code and text. Every decision below was made, run and checked by the project owner.

How to read this file: the timeline gives every step in one line; the decision records (ADR-01 to ADR-23) cover the decisions with real alternatives and trade-offs. Measurements are in [run_metrics.md](run_metrics.md); field-level documentation is in [data_dictionary.md](data_dictionary.md).

## Timeline

| Phase | Step | Outcome |
|---|---|---|
| 0 | Restore code, remove hard-coded secrets | Password and key paths removed from code; configuration from environment variables |
| 0 | Authentication | Application Default Credentials, 0 service account keys (ADR-01) |
| 1 | Project, billing, budget alerts, APIs | Project in `europe-west1`, budget alerts at 50 / 90 / 100%, billing export to BigQuery |
| 1 | Service accounts | One identity per component, VM identity with 0 project-level roles (ADR-02) |
| 1 | Raw bucket | Uniform access, public access prevention, soft delete; 5.5 GB dump uploaded, checksums match (ADR-03) |
| 1 | Network and VM | No public IP, SSH only through IAP, Cloud NAT only when needed (ADR-04) |
| 1 | MongoDB | MongoDB 8.0 on localhost with auth, passwords in Secret Manager; 41,432,473 events restored, 0 errors (ADR-05) |
| 1 | Python on the VM | Hash-pinned dependencies, wheels only, code deployed with `git archive` (ADR-06, ADR-07) |
| 1 | Profiling and data dictionary | Full scan: 27 event types, 57 fields, 6 fields with mixed types (ADR-08) |
| 1 | IP geolocation | 3,239,628 IPs, 98.876% of events located; raw IPs never left the VM (ADR-09) |
| 1 | Product URLs and names | 19,417 products; names for 18,750 of 19,511 ids (96.1%), 0 blocks (ADR-10) |
| 1 | Security review | Copies of raw personal data outside the cloud reduced from 6 to 2, old key files deleted |
| 2 | Export design and run | Pseudonymized on the VM; 41.4 M events in 42 min 49 s, 5.23 GiB gzip (ADR-11) |
| 2 | BigQuery raw layer | Declared schema, 3 tables equal to the export manifests (ADR-12) |
| 2 | Automated load | Cloud Function triggered by the export manifest, snapshot semantics (ADR-13) |
| 2 | Testing and monitoring | End-to-end run, column profile table, MongoDB ↔ BigQuery reconciliation (ADR-14) |
| 2 | Data rules | Test traffic flagged, production-only facts, retention rules (ADR-15, ADR-16) |
| 2 | Publication | Public repository after a secret scan of the full history (ADR-17) |
| 2 | Decommission | VM, disk, VM identity, MongoDB secrets and SSH rule deleted after evidence was copied (ADR-18) |
| 3 | dbt setup | dbt runs as its own service account through impersonation; the raw layer is read-only to it (ADR-19) |
| 3 | Staging and core | 4 staging views; star schema with `fact_sales_order` at order-line grain and 6 dimensions: 25,721 orders, 34,570 lines (ADR-20) |
| 3 | Currency and outliers | Euro amounts at ECB monthly rates; 15 order lines flagged as quantity outliers, worth 25.7% of revenue if counted (ADR-21) |
| 3 | Mart | One de-identified table for dashboards, column list enforced by a contract (ADR-22) |
| 3 | Tests | 143 data tests and 4 unit tests; production build: 158 pass, 5 expected warnings, 0 errors |
| 3 | Dashboard | Looker Studio one-page sales overview on the mart, with each viewer's credentials; KPIs equal the SQL results (ADR-23) |

## Decision records

### ADR-01: Authenticate with Application Default Credentials, no service account keys

- **Context:** the first build read a service account key file in every client. A key file is a long-lived secret that can leak through a laptop, a backup or a commit.
- **Options:** keep key files; Application Default Credentials (ADC) everywhere: the user's login on the laptop, the attached service account on the VM and the Cloud Function.
- **Decision:** ADC everywhere. Administrative scripts on the laptop run as the owner; the pipeline itself runs only under its own service accounts.
- **Consequences:** no secret file exists to leak. Scripts on the laptop have more rights than they need; running them as a pipeline identity would use impersonation, still without a key.
- **Evidence:** 0 key references in code; 0 service account key files left on the laptop after the end-of-phase security review.

### ADR-02: One service account per component, least privilege

- **Context:** the first build used one account with the Owner role. New projects also give the default compute and App Engine accounts the Editor role.
- **Options:** default accounts; one shared account; one account per component.
- **Decision:** `glamira-vm` (VM) with 0 project-level roles and object access on the raw bucket only; `glamira-loader` (Cloud Function runtime) and `glamira-trigger` (Eventarc invoker) for Phase 2. Editor was removed from both default accounts, and the old Cloud Build role from the build account.
- **Consequences:** a compromised VM reaches one bucket, not the project. Every new permission had to be found by letting a call fail first (for example the build needed read access to its source bucket).
- **Evidence:** IAM read back after every change; negative tests (calls that must be denied) passed for each identity.

### ADR-03: Raw bucket secured in code

- **Context:** the bucket holds the source dump and every export. The first build created it with no security settings.
- **Options:** set security flags by hand; set them in the bucket-creation code.
- **Decision:** in code: uniform bucket-level access, public access prevention, region `europe-west1`; access granted on the bucket, not the project; soft delete kept at 7 days.
- **Consequences:** the setup can be repeated and reviewed in a commit. Whoever holds the VM identity can still write objects; soft delete allows recovery, and Data Access audit logs were turned on before the first export.
- **Evidence:** upload of 5,495,914,358 bytes with MD5 and CRC32C equal to the local file.

### ADR-04: Private VM with IAP access, money spent on the bottleneck

- **Context:** the default network opens SSH, RDP and ICMP to the internet. Bots scan public addresses for weak SSH and open MongoDB ports.
- **Options:** public IP plus firewall; no public IP, SSH through Identity-Aware Proxy (IAP), Cloud NAT for package installs, Private Google Access for Google APIs. For the machine: `n2` or `e2`, `pd-standard`, `pd-balanced` or `pd-ssd`.
- **Decision:** no public IP, IAP-only SSH, OS Login, Shielded VM; Cloud NAT created only for steps that need the internet and deleted afterwards. `e2-standard-8` with a 150 GB `pd-balanced` disk.
- **Consequences:** two layers instead of one (nothing to target, plus firewall) for about the same daily cost. Measurement showed the disk, not the CPU, limited restore and export, so the money went to the disk. Private Google Access still lets the VM reach any Google API; closing that needs VPC Service Controls, out of scope.
- **Evidence:** the 5.5 GB dump was streamed from Cloud Storage and restored (33.5 GB) with Cloud NAT deleted, which proves storage traffic used Private Google Access.

### ADR-05: MongoDB 8.0 on localhost, two users, passwords in Secret Manager

- **Context:** an exposed MongoDB without authentication is the most common way such databases are wiped for ransom. The first build installed an end-of-life version, printed a connection string with the password in logs and passed it on the command line.
- **Options:** one root user or separate admin and application users; passwords in a file or in Secret Manager.
- **Decision:** MongoDB 8.0 bound to `127.0.0.1` with authorization; an `admin` user for user management only and an application user with read/write on one database; random passwords generated directly into Secret Manager. The VM's right to read the admin password was revoked right after the users were created.
- **Consequences:** the password is a second layer behind the localhost binding: whoever gains root on the VM gets in either way. The real gains are no plain-text copies, an audit trail, and easy rotation.
- **Evidence:** restore of 41,432,473 documents with 0 errors in 457 s; a denied read of the admin password appears in the audit log.

### ADR-06: Code deployment and dependency supply chain

- **Context:** the VM holds personal data, so any package installed on it runs next to that data.
- **Options:** clone from a private repository (needs a deploy key on the VM) or copy a `git archive` of a commit over IAP; install with Poetry or with `pip` from a hash-pinned requirements file.
- **Decision:** `git archive` of a committed version over IAP; `requirements.txt` exported from the lock file with hashes, installed with `--require-hashes` and wheels only.
- **Consequences:** the VM runs exactly the committed code and installs exactly the locked packages, with no build step. A hash proves a package is the locked one, not that it is safe.
- **Evidence:** 43 packages installed in 10.9 s, 0 source builds, `pip check` clean.

### ADR-07: Process data on the VM, next to MongoDB

- **Context:** MongoDB listens only on localhost on a VM without internet access. The scripts for profiling, geolocation and URL building could run on the VM or on the laptop through a tunnel.
- **Options:** Python on the VM; Python on the laptop through an IAP tunnel.
- **Decision:** Python on the VM, chosen for the fastest scans. Code is written and tested on the laptop with fake data first; the VM is started only for real runs.
- **Consequences:** personal data stays on the VM; logs and results come back to the laptop with `scp`. The edit-run loop is slower, so every script has a sample mode.
- **Evidence:** a full profiling session took 52 minutes of VM time (about 0.26 USD).

### ADR-08: Profile the full collection, per event type

- **Context:** the BigQuery schema depends on knowing every field's real type. The first build profiled only the first 1 million documents and had an off-by-one error.
- **Options:** full scan in Python; random sample; aggregations inside MongoDB.
- **Decision:** all three, each where it is strongest: the full scan for the schema (field × type × presence per event type), a 100,000-document sample as a trial run, aggregations for counts and distinct values. Values of personal fields are never written down, only their format.
- **Consequences:** more code, but an exact schema. The sample missed one event type (561 documents), which confirmed that the schema must come from the full scan.
- **Evidence:** 41.4 M documents in 22 min 43 s; event-type counts match 27 / 27 between the two methods.

### ADR-09: IP geolocation on the VM with the licensed IP2Location database

- **Context:** 3,239,628 distinct IP addresses (personal data under GDPR). The first build produced a placeholder text in the latitude / longitude columns for every row.
- **Options:** run on the VM or on the laptop; keep the DB3 edition (country, region, city) or buy a richer one.
- **Decision:** run on the VM so raw IPs never leave it; keep DB3; store placeholder answers as NULL with a `lookup_status` explaining why.
- **Consequences:** no coordinates, so maps work by country / region / city name. The database is from 2016, older than the events; this is stated in the data dictionary.
- **Evidence:** 3,239,628 IPs in 330 s; 98.876% of events located; 0 placeholders.

### ADR-10: Re-crawl product names politely

- **Context:** the assignment asks for one current product name per product id. The first build crawled at concurrency 20 with no rate limit and counted every non-200 answer as "not found".
- **Options:** reuse the old file or crawl again; HTML pages or the shop's product data endpoint; crawl from the VM or the laptop.
- **Decision:** crawl again from the laptop (no internet access needed on the VM holding personal data), through the product data endpoint allowed in `robots.txt`, English shop first, at 2 requests per second shared across all shops, stopping on repeated blocks. 94 products found only in orders were added to the list.
- **Consequences:** slower (hours instead of minutes) but every product has a reason code (`ok`, `not_found`, `no_store_url`). The added products turned out to be free gifts, which would otherwise have left 17% of order lines without a product.
- **Evidence:** 18,750 of 19,511 products named (96.1%), 0 blocked or rate-limited answers.

### ADR-11: Pseudonymize on the VM during export, keep the data unchanged otherwise

- **Context:** four fields are personal data: e-mail, IP, device id, user id. The first export copied them in plain text to every downstream system.
- **Options:** pseudonymize on the VM at export time, or load raw values and pseudonymize in dbt staging. Format: JSON Lines with gzip, Parquet, or Avro.
- **Decision:** on the VM, with HMAC-SHA256 under a 32-byte key in Secret Manager and a per-field label; JSON Lines with gzip, keeping every other value as it is.
- **Consequences:** raw personal values never reach Cloud Storage or BigQuery, and the IP join still works because both tables use the same key and label. Changing a normalization rule means exporting again. Pseudonymized data is still personal data while the key exists.
- **Evidence:** 41,432,473 events in 42 min 49 s, 5.23 GiB gzip; e-mail empty in 95.2% of events (empty values stay NULL instead of becoming one shared pseudonym).

### ADR-12: BigQuery raw layer with a declared schema

- **Context:** several fields change type or shape between event types (`option` is an array or an object, `order_id` is a string, int or double).
- **Options:** declared types with `JSON` for shape-changing fields; everything as `STRING`; one `JSON` column per row; schema autodetection (reads only the first rows of one file).
- **Decision:** declared types measured on all records, `JSON` where the shape changes, `RECORD REPEATED` for cart lines; no partitioning, clustering by event type; dataset in `europe-west1` next to the bucket; one atomic load job per source from the object list in the export manifest.
- **Consequences:** a new type in the source fails the load loudly instead of turning into NULL. Partitioning moves to staging, where a real `TIMESTAMP` exists.
- **Evidence:** 41,432,473 rows in a 53.6 s load job, equal to the manifest; IP join 100% after pseudonymization.

### ADR-13: Automated load triggered by the export manifest

- **Context:** the assignment's example loads each new file with an append job, which duplicates rows whenever a file is uploaded again or an event is delivered twice.
- **Options:** one append job per file; one job per export, started by the manifest that the export writes last; one table per export plus a view.
- **Decision:** manifest-triggered Cloud Function: checks every object's size and CRC32C, then loads the whole export in one job. Same export → skip; newer → replace; older → refuse. Exports named `sample-…` go to a sandbox dataset whose tables expire after one day. No automatic retry; internal-only ingress.
- **Consequences:** tables always hold one complete export, with no duplicates even when events arrive twice (observed twice in tests). Loading only new events would need another design.
- **Evidence:** about 15 s from manifest upload to table ready; a full 42-part export loaded through the function in the sandbox in about 74 s, with the same row fingerprint as the raw table.

### ADR-14: Profiling stored as data, reconciliation across every hop

- **Context:** the assignment asks for end-to-end tests and data profiling (nulls, distinct values, type consistency).
- **Options:** custom SQL, Dataplex profile scans, or pandas on downloaded data; results only in documentation or in a table.
- **Decision:** custom SQL generated from `INFORMATION_SCHEMA`, results written to `glamira_audit.column_profile` (one row per run, table, event type and column). Sensitive columns get counts only; top values are kept only if seen in at least 100 rows (small-cell suppression).
- **Consequences:** later exports can be compared column by column (drift). The 100-row rule was added after a review found rare values in a column classified as general.
- **Evidence:** 916 MongoDB ↔ BigQuery pairs compared: 857 equal, 59 explained by documented export rules, 0 unexplained. Comparing with the first build's export found that it had lost the `option` content of 22.2 M events (53.6%) while every row count matched.

### ADR-15: Which events count: production hosts only

- **Context:** the events include traffic from test and staging hosts and from another shop on the same tracking system. Counting them would inflate orders by 1.25% (326 of 26,079).
- **Options:** delete them from raw; flag in staging and filter in facts (allow-list or block-list); ignore.
- **Decision:** raw stays as loaded; staging adds a `host_class` to every event; fact tables keep only the `production` class (allow-list, fail-closed); a dbt test warns when the excluded share of orders exceeds 2%. The other shop is excluded as a stated assumption, since no data owner could confirm it.
- **Consequences:** a new test host is excluded automatically; an order on a new production host is excluded too, which the 2% warning is meant to catch. A test order placed on a production domain cannot be told apart.
- **Evidence:** class counts per event type measured in BigQuery and recorded in the data dictionary (§10.4).

### ADR-16: Retention enforced by rules, not by memory

- **Context:** pseudonymized data is still personal data, so every copy needs an end date (GDPR Art. 5(1)(e), storage limitation).
- **Options:** delete by hand when done; lifecycle rules and expiration settings.
- **Decision:** bucket lifecycle rules kept in the repository: export files deleted 30 days after they are written, the source dump 180 days after upload; sandbox tables expire after one day; the raw dataset carries a review date label; the VM and its disk are deleted at the end of Phase 2.
- **Consequences:** data disappears even if the project is abandoned. A reload after the export files expire needs a new export.
- **Evidence:** rules read back from the bucket; one first-build export folder deleted after the comparison in ADR-14.

### ADR-17: Public repository after a pre-publication review

- **Context:** the repository is a project deliverable and a portfolio piece. Anything pushed to a public repository can be copied at once and cannot be taken back.
- **Options:** private now and public later, or public now; rewrite history or publish it as it is; publish the working notes or condensed documents.
- **Decision:** public now, with the full history, after a secret scan of every commit. Working notes stay private; this file and [run_metrics.md](run_metrics.md) are the condensed public versions. Published figures follow the same rules as the data: aggregates only, values seen in at least 100 rows, no personal data or internal host names.
- **Consequences:** GitHub secret scanning and push protection are active on the public repository. Resource names (project, bucket, service accounts) are visible; they are not secrets, and access is controlled by IAM.
- **Evidence:** `gitleaks`: 28 commits scanned, 0 leaks; GitHub secret scanning: 0 alerts.

### ADR-18: Decommission the VM as a checked step

- **Context:** after the export, the VM disk was the last cloud copy of raw personal data outside the source dump, and it cost money while the VM was stopped.
- **Options:** delete the VM only; delete the VM and everything that existed only for it (identity, secrets, firewall rule). Check for missing files first or not.
- **Decision:** list every file on the VM, copy the logs missing locally (never the raw IP file), then delete the VM with its disk, remove the VM identity's bucket bindings, delete the identity, both MongoDB secrets and the SSH firewall rule.
- **Consequences:** no orphaned identity or credential remains. Rebuilding MongoDB takes about 12 minutes from the source dump plus recreating the identity and secrets with the existing scripts.
- **Evidence:** 42 of 49 files already local, 5 logs copied, 0 instances, 0 disks, 0 deleted members left in IAM policies.

### ADR-19: dbt runs as its own service account, through impersonation

- **Context:** dbt needs to create tables, while the raw layer must stay untouched, and the project uses no service account keys (ADR-01). The owner account has full rights on the project.
- **Options:** run dbt with the owner's login; impersonate a dedicated service account with dataset-level roles; a key file. Install dbt in the main Poetry project, in a separate Poetry project, or as a global tool.
- **Decision:** a service account `glamira-dbt` with `bigquery.jobUser` on the project, read-only on `glamira_raw`, and write access only on the four dbt datasets; the owner holds the token-creator role on that one account only, not project-wide. dbt lives in its own Poetry project in `dbt/` with hash-checked, wheel-only installs, pinned to dbt-core 1.11 because 1.12 requires a package published only as source. A `dev` target writes to `glamira_dbt_dev` (tables expire after 7 days); `prod` writes to `glamira_staging`, `glamira_core` and `glamira_mart` and runs only with `--target prod`. Every query has a 30 GB billing limit; usage telemetry is off.
- **Consequences:** a wrong model or schema setting cannot overwrite raw data, because IAM refuses it, not because someone is careful. Audit logs name dbt separately from the owner. Dev and prod share one service account; a production team would separate them by project and let only CI run prod.
- **Evidence:** negative tests: creating a table in `glamira_raw` and reading `glamira_audit` were denied, a query over the billing limit was rejected before running (0 bytes billed), a model outside the layer folders failed to compile for prod.

### ADR-20: Star schema at order-line grain, one definition of an order

- **Context:** 26,079 checkout events hold 26,031 order ids: some checkouts were sent more than once, and some ids were reused on development sites. The event's local time field disagrees with the timestamp in two different ways within one shop; prices use five different separator styles; currencies are symbols, not ISO codes.
- **Options:** grain of one order, one order line, or both. For repeated checkouts: keep the earliest event, the latest, or all. For customers: the account if logged in, otherwise the device; link devices across all 41 M events; or no customer dimension.
- **Decision:** `fact_sales_order` with one row per order line, six dimensions (date, shop, customer, customer location, device, product) with fingerprint keys and an unknown member `-1`. The order rule (production shops only, earliest event per order id) lives in one model, `int_glamira__orders`. Customer = account, otherwise device, without linking devices (less profiling of people). Times in the shop's local time zone from a reference table; one price parser for every separator style. Anything unusual is flagged, not deleted, and its size is measured. The fact table is incremental by day with a 3-day look-back, to practise the production pattern.
- **Consequences:** guests who change device count as several customers, so the share of returning customers is too low. 1,649 orders (6.4%) fall on a different day in local time than in UTC. At this size, the incremental run bills more than a full rebuild (90 MiB against 50 MiB), because BigQuery bills at least 10 MiB per table in each statement and the source tables are not partitioned.
- **Evidence:** 35,064 of 35,064 non-empty prices parsed; row and amount reconciliation from staging to fact; an incremental run equals a full rebuild with 0 rows different, and a second run changes nothing. Each test set was checked by planting bugs: every planted bug was caught (for example 4 of 4 for the order rule).

### ADR-21: Revenue in euro, quantity outliers flagged instead of deleted

- **Context:** orders come in 41 currencies. One order line with a quantity above 100 would be 24.8% of euro revenue on its own. The ECB publishes no rate for 12 of the currencies.
- **Options:** keep local currencies only, convert at monthly ECB averages, or at daily rates. For implausible quantities: keep them, delete them, flag them, or change the quantity to 1.
- **Decision:** monthly ECB average rates for March to June 2020, by the order's local month, kept as a reference table with its source. No rate means no euro amount and a flag (376 orders, 1.5%), never a guessed rate. Lines with a quantity above 10 are flagged (15 lines); the mart's revenue and units leave them out and show the excluded amounts in their own columns; a warning test reports them on every build.
- **Consequences:** revenue is 13.41 M€ instead of 18.04 M€. The first build's dashboard showed 42.87 M with a one-day peak of 10.2 M; that peak is the outlier line, and the total is larger than any euro sum, so it most likely added up different currencies. Five lines with a unit price above 50,000 € are not proven errors and stay, so three days still show peaks.
- **Evidence:** the April rates downloaded again matched the reference table 26 of 26; warning tests list the 15 outlier lines, the 5 high prices and the currencies without a rate.

### ADR-22: A de-identified mart for dashboards

- **Context:** Looker Studio reads rows, and a row of a sales table can point to one person: 3,786 of 6,472 customer cities have a single order.
- **Options:** one wide table at order-line grain, or one pre-aggregated table per chart, or both. Count orders with the pseudonymous order id, or with counters that add up.
- **Decision:** one wide table, `mart_sales_order_line`, with no order, customer or line identifiers and no keys. Orders and new customers are counted with counters (1 on the first line of an order, else 0). Regions, cities and device combinations with fewer than 100 orders become "Other"; time is kept to the hour. A dbt contract fixes the column list, tests reject identifier-like column names and e-mail or IPv4 values, and the table is labelled `deidentified`.
- **Consequences:** de-identified is not anonymous: a rare product on a given day and hour can still point to one order, so the mart serves a private dashboard only; a public version would need pre-aggregated tables. Distinct customers per period and "orders containing product X" cannot be counted. Countries are kept as they are (87, many small), and the 100-order threshold is computed over the whole period, so narrow filters can still show small groups.
- **Evidence:** adding `order_id` to the model was blocked at build by the contract; planted e-mail and IPv4 values were caught; 32 cities, 62 regions and 16 device combinations keep their names.

### ADR-23: Looker Studio on the mart, with the viewer's credentials

- **Context:** the assignment asks for Looker; Looker needs an enterprise licence, Looker Studio is free. A Looker Studio data source queries BigQuery either with its owner's credentials, with each viewer's own, or with a service account.
- **Options:** Looker or Looker Studio; owner's, viewer's or service account credentials; a private or a public dashboard; a project-wide daily query quota as a cost ceiling.
- **Decision:** Looker Studio, with Looker's "explores" replaced by one shared data source in which every metric is defined once (field editing in reports, native SQL functions and community visualisations turned off). The data source reads only the mart, with viewer's credentials, so nobody sees more through the dashboard than their own account may read. The dashboard stays private; a public version was dropped and the dashboard is published as a PDF.
- **Consequences:** every viewer needs read access to `glamira_mart` and permission to run jobs. The daily query quota did not work as a ceiling: a project override blocked every Looker Studio query at 30, 50 and 100 GiB per day, while command-line queries with the same identity went through, so it was removed; budget alerts and dbt's per-query limit remain. Viewer's credentials were not tested with a second account.
- **Evidence:** Looker Studio jobs run under the viewer's identity and are labelled per report; the KPIs equal the SQL results (25,721 orders, 13.41 M€, AOV 529.08 €). Building the dashboard ran 645 queries in one day, 196 from cache, billed 4,480 MiB for 405 MiB processed, because each query is billed at least 10 MiB.
