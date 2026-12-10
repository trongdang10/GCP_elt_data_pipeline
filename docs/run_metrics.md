# Run metrics

Measured results of the pipeline rebuild (November to December 2026), with the first build (December 2025) where a comparison helps. Decisions behind these numbers are in [architecture_decisions.md](architecture_decisions.md). The work was done with an AI assistant (Claude); every run was started and checked by the project owner.

How the numbers were taken: `time` and script logs for durations, BigQuery job statistics for bytes and rows, the billing export in BigQuery for costs. "Not measured" means no reliable number exists; nothing here is estimated unless marked "about".

Environment: Google Cloud `europe-west1`; VM `e2-standard-8` (8 vCPU, 32 GB) with a 150 GB `pd-balanced` disk, Ubuntu 24.04, MongoDB 8.0; laptop on a home connection (uplink 107.7 Mbps); BigQuery on-demand.

## Pipeline steps

| Step | Input | Result | Time | First build (Dec 2025) |
|---|---|---|---|---|
| Upload source dump to Cloud Storage | 5.5 GB `tar.gz` | 1 object, MD5 and CRC32C equal to the local file | 458.7 s (12 MB/s, limited by the home uplink) | not measured |
| Stream download and extract on the VM (no Cloud NAT) | 5.5 GB `tar.gz` | 33.5 GB BSON | 192 s | not measured |
| MongoDB restore (8 insertion workers) | 31.2 GiB BSON | 41,432,473 documents, 0 errors; 10.57 GiB on disk (2.95× compression) | 457 s (data 297.5 s, indexes 157.6 s) | not measured |
| Schema profiling, full scan (Python) | 41,432,473 documents | 27 event types, 57 fields, 6 fields with mixed types | 22 min 43 s (30,392 documents/s) | first 1,000,001 documents only (not a full scan): 20 s; off-by-one error in presence counts |
| Aggregation profiling (MongoDB) | 10 full scans | counts per event type equal to the Python scan (27 / 27) | 13 min 43 s | — |
| IP geolocation | 3,239,628 distinct IPs | 98.876% of events located, 0 placeholder values | 330 s | 358 s, placeholder text in the coordinate columns of every row |
| Product URL list | 41.4 M events (24.0 M product events) | 19,417 products; 0 query strings, 0 click ids | 344 s | not measured |
| Product name crawl (2 requests/s, laptop) | 19,511 product ids | 18,750 named (96.1%), 0 blocked or rate-limited answers | 27,306 requests in about 3.8 h | 24.6 min at concurrency 20 with no rate limit; every non-200 answer counted as "not found" |
| Export to Cloud Storage with pseudonymization | 41,432,473 events | 42 gzip parts, 5.23 GiB, + manifest | 42 min 49 s (16,131 rows/s) | 26.8 min; 415 uncompressed files (32.3 GB) with raw personal data; `option` content lost in 22.2 M events |
| Load into BigQuery (one job) | 42 parts, 33.9 GB uncompressed | 41,432,473 rows = manifest; 21.07 GiB logical (546 bytes/row) | 53.6 s | — |
| Automated load, small table (Cloud Function) | 1 file + manifest | 19,511 rows = manifest | about 15 s from manifest upload to table ready (start-up 7–11 s, job 1.1 s) | per-file append jobs |
| Automated load, full export (sandbox) | 42 parts + manifest | 41,432,473 rows; same row fingerprint as the raw table | about 74 s | — |
| Column profile of the events table | 41.4 M rows, 37 columns, 28 groups | 916 profile rows | 388 s; 21.93 GiB scanned | — |
| Reconciliation MongoDB ↔ BigQuery | 916 (event type, field) pairs | 857 equal, 59 explained by export rules, 0 unexplained | under 1 s | — |
| Comparison of first and second export | 41.4 M rows on each side | 1,522 of 1,539 cells equal; all 17 differences in `option` | 162 s local scan (8 workers) + 1.9 s in BigQuery | — |
| Secret scan before publication (`gitleaks`) | 28 commits | 0 leaks | 134 ms | no scan |
| VM decommission | VM, 150 GB disk | 0 instances, 0 disks | 55 s | VM kept without checks |
| dbt production build (3 reference tables, 4 views, 8 core tables, 1 mart, 147 tests) | raw layer; 26,079 checkout events, 35,065 order lines | 25,721 orders, 34,570 order lines; 158 pass, 5 expected warnings, 0 errors; production equals dev, 0 rows different | 59.2 s; 2,316 MiB billed for 1,033 MiB processed | not measured |
| Fact table, full build against incremental run | 25,721 orders | incremental result equals the full build, 0 rows different; a second run changes nothing | full model 5.1 s, 50 MiB billed; incremental 8.0 s, 90 MiB billed | — |
| Mart build | fact + 6 dimensions | 34,570 rows, 40 columns; 32 cities, 62 regions, 16 device combinations keep their names | 4.9 s; 70 MiB billed for 8.5 MiB processed | — |
| Dashboard build in Looker Studio (one day) | mart, 34,570 rows | one page, 6 KPIs equal to SQL; revenue 13.41 M€ | 645 queries, 196 from cache; 4,480 MiB billed for 405 MiB processed | 42.87 M total with a one-day peak of 10.2 M (one outlier line; currencies most likely mixed) |

## Cost

Actual cost from the billing export, billed in VND and fully covered by free-trial credits. USD values are approximate.

| Period | Cost | Main items |
|---|---|---|
| Phase 1 (usage 2026-11-29 to 2026-12-05) | 101,672 ₫ (about 3.9 USD) | Compute Engine 100,060 ₫ (VM time and disk; the disk is billed even while the VM is stopped), networking 1,207 ₫, Cloud Storage 404 ₫ |
| Phase 2 (usage 2026-12-06 to 2026-12-07, when the VM and its disk were deleted) | 28,154 ₫ (about 1.1 USD) | Compute Engine 27,328 ₫ (disk until deletion and the last VM start for the decommission check), networking 533 ₫, Cloud Storage 260 ₫, Cloud Run Functions 33 ₫; BigQuery 0 ₫ |
| Phase 3 (usage 2026-12-07 to 2026-12-08) | 0 ₫ | BigQuery, Cloud Logging, Secret Manager and Artifact Registry 0 ₫: December queries (108 GiB in the billing data) stay inside the 1 TiB monthly free tier, and storage shows 0 ₫. The bucket storage kept from Phase 1 and 2 is in the Phase 2 row |
| **Total** | **129,826 ₫ (about 5.0 USD)** | all covered by free-trial credits, 0 ₫ paid |

The billing data covers usage up to 2026-12-08 03:00 UTC; the last hours of Phase 3 are not in it. Billing was disabled after Phase 3, so no further charges accrue; the project's BigQuery data stays readable (sandbox mode) but cannot be rebuilt until billing is enabled again.

Three observations: while the VM is stopped most of the time, the disk is the largest cost, so deleting the VM at the end of the phase stops the main recurring charge; BigQuery queries were dry-run first to check the bytes they would scan, which kept them inside the free tier; and the dbt and dashboard work of Phase 3 cost nothing at this data size, because the charge that matters (bytes billed) stayed far below the free tier (see "Query cost and optimization" below).

## Unit rates

Each rate is measured once on the configuration above and scaled to a round unit, for extrapolation ("what if the data were ten times larger"). Rates depend on the configuration; they are not benchmarks.

| Operation | Measured | Rate |
|---|---|---|
| Upload laptop → Cloud Storage | 5.5 GB in 458.7 s, 1 thread | about 139 min / 100 GB at the same uplink |
| Sequential write, `pd-balanced` 150 GB | 193 MB/s with `dd`, direct I/O | about 9 min / 100 GB |
| Download from Cloud Storage and gunzip to disk | 33.5 GB written in 192 s | about 9.5 min / 100 GB written (about 58 min / 100 GB of `tar.gz`) |
| `mongorestore`, one large collection | 41.4 M documents, 31.2 GiB in 455 s | about 23 min / 100 GB of BSON, indexes included |
| Full collection scan in Python (`pymongo`) | 41.4 M documents in 1,363 s | about 55 min / 100 M documents per CPU core; limited by one core |
| One aggregation pass inside MongoDB | 41.4 M documents in 47 s | about 1.9 min / 100 M documents per pass (data in RAM) |
| Aggregation with string expressions, cold cache | 41.4 M documents in 307 s | about 12.4 min / 100 M documents |
| Random sample (`$sample`), cold cache | 100,000 documents in 80 s | about 22 min / 1 M documents: a large random sample costs more than a full scan |
| IP lookup in Python | 2.5 M IPs in 147 s | about 1 min / 1 M IPs per core |
| Export with HMAC pseudonymization and gzip | 41.4 M documents in 2,568 s | about 1.7 h / 100 M documents per core; about 12.6 GiB gzip / 100 M events |
| BigQuery load, JSON Lines gzip, declared schema | 41.4 M rows in 53.6 s, shared slots | about 2.2 min / 100 M rows; about 51 GiB logical / 100 M events |
| Crawl at 2 requests/s | 27,306 requests for 19,185 products | about 2 h / 10,000 products |
| Dashboard page view, cache cold | 12 queries: 120 MiB billed, about 9.8 MiB processed; same view from cache: 12 queries, 0 bytes | about 8,700 uncached page views per 1 TiB of on-demand queries |
| Small BigQuery queries (dbt tests, dashboard charts) | dashboard: 405 MiB processed, 4,480 MiB billed; dbt production build: 1,033 MiB processed, 2,316 MiB billed | at least 10 MiB billed per table in each query: about 10 MiB per uncached chart; below about 10 MiB per table, the number of queries sets the cost, not the data size |

Where time went: the restore was limited by the disk, profiling and export by a single CPU core, the crawl by the self-imposed rate limit, and the upload by the home connection. A faster machine would have shortened only the CPU-bound steps, and only if the code ran in parallel.

## Query cost and optimization (Phase 3)

Measured before changing anything, from BigQuery job metadata labelled by dbt (`node_id`) and by Looker Studio (`requestor`).

| Where the bytes of one production build go | Jobs | Billed | Processed |
|---|---|---|---|
| Data tests | 143 | 1,650 MiB (71%) | 493 MiB |
| Models | 15 | 666 MiB (29%) | 540 MiB |
| of which `int_glamira__orders` (joins every located IP to find 25,721 orders) | 1 | 356 MiB | 356 MiB |
| of which the mart (7 tables, each billed at least 10 MiB) | 1 | 70 MiB | 8.5 MiB |
| Unit tests, reference tables | 11 | 0 | 0 |

Findings:

- At this size the **number of queries**, not the amount of data, sets the cost: every table in a query is billed at least 10 MiB. Tests read on average less than that, so turning the staging views into tables would not lower the bill; it was measured and left out.
- Optimizations that matter at this size do not change any model: build only what changed (`dbt build --select state:modified+ --defer --state <production manifest>`), and serve dashboards from cache (a cached page view costs 0 bytes).
- Rejected: merging tests into fewer queries (one failure would hide another), Looker Studio extracted data (viewers would see data through the owner's access, against ADR-23), clustering the raw IP table (the raw layer stays as loaded).
- Not measured: billing for the project was switched off before the state-based build and the thread-count comparison could run. They stay described, not measured.

