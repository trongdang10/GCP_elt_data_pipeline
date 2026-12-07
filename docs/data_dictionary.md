# Data Dictionary: MongoDB database `glamira` and BigQuery raw layer `glamira_raw`

Tracking data of the Glamira jewellery web shops and the data derived from it in Phase 1. This dictionary describes every field as stored in MongoDB (§1–§8), how it looks in the BigQuery raw layer after the Phase 2 export and load (§6, §9), the issues to handle in dbt (Phase 3), and the profiling, reconciliation, event filtering and retention rules decided in Phase 2 (§10).

| Collection | Records | Content | Produced by | Sections |
|---|---:|---|---|---|
| `summary` | 41,432,473 | Tracking events (one record = one event in a visitor's session), restored from the course dump | MongoDB restore | §1–§6 |
| `ip_locations` | 3,239,628 | Country, region and city of each distinct `summary.ip` | IP lookup, `scripts/7_process_ip_location.py` | §7 |
| `product_names` (CSV file, not in MongoDB) | 19,511 | Current catalog name and attributes of each product id | Crawler, `scripts/10_crawl_product_names.py` | §8 |

In BigQuery the three sources are the tables `glamira_raw.summary`, `glamira_raw.ip_locations` and `glamira_raw.product_names`, with the same rows; personal fields are pseudonymized (§6) and some types differ from MongoDB (§9).

Joins:

- `summary.ip = ip_locations._id` (many events to one IP). In BigQuery both sides hold the same pseudonym, so the join still matches every event with an IP (§9.3).
- `summary.product_id = product_names.product_id` (both strings), and `CAST(cart_products.product_id AS STRING) = product_names.product_id` (the cart field is an int).

## 1. `summary`: overview

| Item | Value |
|---|---|
| Source | MongoDB 8.0.38, database `glamira`, collection `summary` |
| Records | **41,432,473** |
| Event types | 27 (field `collection`, §2) |
| Fields | 57 paths, nested ones in dot notation (§3, §4) |
| Time range | 2020-04-01 00:00:01 → 2020-06-04 10:21:32 UTC (`time_stamp`, Unix seconds) |
| Size | 33.53 GB of BSON; 11.35 GB on disk (compressed); average record 809 bytes |
| Indexes | `_id_`, `device_id_1`, `time_stamp_-1` (1.70 GB); none on `collection` |
| Distinct values | `ip` 3,239,628; `device_id` 7,691,556; `user_id_db` 31,127 non-empty; `product_id` 19,417 (product events of Phase 1 step 6) |

**How it was produced.** Full scan of all records on 2026-12-03 (commit `679c02b`): `scripts/6_schema_profiler.py` (field paths, presence, types per event type) and `scripts/6b_aggregation_profiler.py` (distinct counts, time range, exact BSON types). Both outputs agree on the record count of every event type. A 100,000-record random sample missed `back_to_product_action` (561 records), so all figures come from the full scan.

**Reading the tables.**

- *Present*: share of records that have the field (even with a null value); *non-null*: share with a non-null value. For fields inside arrays both count records, not array elements.
- *Confidence*: `confirmed` = backed by the profiling figures or values; `inferred` = deduced from the field name and example values, to be validated.
- *Example values* are written by hand. Values of identifiers and personal data are never shown, only their format.

## 2. `summary`: event types

Fields present in every event type (not repeated below): `_id`, `api_version`, `collection`, `current_url`, `device_id`, `email_address`, `ip`, `local_time`, `referrer_url`, `resolution`, `show_recommendation`, `store_id`, `time_stamp`, `user_agent`, `user_id_db`.

| Event type (`collection`) | Records | Share | Meaning (inferred from the name) | Specific fields |
|---|---:|---:|---|---|
| `view_listing_page` | 11,259,694 | 27.18% | Category / listing page viewed | `cat_id`, `collect_id`, `option` |
| `view_product_detail` | 10,944,427 | 26.42% | Product page viewed | `option`, `product_id`, `recommendation`, `utm_medium`, `utm_source` |
| `select_product_option` | 8,844,342 | 21.35% | Product option chosen (metal, stone, …) | `option`, `product_id` |
| `select_product_option_quality` | 2,231,825 | 5.39% | Stone quality chosen | `option`, `product_id` |
| `view_static_page` | 1,451,565 | 3.50% | Static content page viewed | — |
| `view_landing_page` | 1,434,230 | 3.46% | Landing page viewed | — |
| `product_detail_recommendation_visible` | 1,302,362 | 3.14% | Recommendations visible on a product page | `viewing_product_id` |
| `view_home_page` | 1,053,420 | 2.54% | Home page viewed | — |
| `listing_page_recommendation_visible` | 718,048 | 1.73% | Recommendations visible on a listing page | `cat_id`, `collect_id`, `option` |
| `product_detail_recommendation_noticed` | 490,780 | 1.18% | Recommendations noticed on a product page | `viewing_product_id` |
| `view_shopping_cart` | 343,077 | 0.83% | Shopping cart viewed | `cart_products` |
| `landing_page_recommendation_visible` | 314,999 | 0.76% | Recommendations visible on a landing page | — |
| `search_box_action` | 238,308 | 0.58% | Site search used | `key_search` |
| `add_to_cart_action` | 187,901 | 0.45% | Product added to the cart | `currency`, `is_paypal`, `option`, `price`, `product_id` |
| `product_detail_recommendation_clicked` | 179,228 | 0.43% | Recommendation clicked on a product page | `recommendation_clicked_position`, `recommendation_product_id`, `viewing_product_id` |
| `view_my_account` | 112,066 | 0.27% | Account page viewed | — |
| `checkout` | 88,540 | 0.21% | Checkout started | `cart_products`, `order_id` |
| `landing_page_recommendation_noticed` | 58,186 | 0.14% | Recommendations noticed on a landing page | — |
| `listing_page_recommendation_noticed` | 39,819 | 0.10% | Recommendations noticed on a listing page | `cat_id`, `collect_id`, `option` |
| `view_all_recommend` | 33,664 | 0.08% | "View all" recommendations page viewed | `option`, `product_id` |
| `checkout_success` | 26,079 | 0.06% | Order completed (source of `fact_sales_order`) | `cart_products`, `order_id` |
| `listing_page_recommendation_clicked` | 25,545 | 0.06% | Recommendation clicked on a listing page | `cat_id`, `collect_id`, `option`, `recommendation_clicked_position`, `recommendation_product_id` |
| `landing_page_recommendation_clicked` | 20,128 | 0.05% | Recommendation clicked on a landing page | `recommendation_product_id`, `recommendation_product_position` |
| `product_view_all_recommend_clicked` | 16,682 | 0.04% | Product clicked on the "view all" recommendations page | `recommendation_product_id`, `recommendation_product_position`, `viewing_product_id` |
| `view_sorting_relevance` | 15,284 | 0.04% | Listing sorted by relevance | `option` |
| `sorting_relevance_click_action` | 1,713 | <0.01% | Product clicked in a relevance-sorted listing | `recommendation_product_id`, `recommendation_product_position` |
| `back_to_product_action` | 561 | <0.01% | Returned to a product page | `product_id` |

## 3. `summary`: fields

### Event and time

| Field | BSON type | Present | Non-null | Appears in | Meaning | Confidence | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---:|---:|---|---|---|---|---|---|
| `collection` | string | 100% | 100% | all 27 | Event type of the tracking record (not a MongoDB collection). | confirmed | 27 values, e.g. `view_product_detail` (§2) | — | Filter on it to build fact tables, e.g. `checkout_success` → `fact_sales_order`. |
| `time_stamp` | int | 100% | 100% | all 27 | Time of the event. | confirmed | Unix epoch **seconds**; range 2020-04-01 00:00:01 → 2020-06-04 10:21:32 UTC | — | Convert with `TIMESTAMP_SECONDS()`; read as milliseconds it would give January 1970. |
| `local_time` | string (+ null) | 100% | >99.99% | all 27 | Event time in local clock time. | inferred | `YYYY-MM-DD HH:MM:SS`, e.g. `2020-06-04 12:20:15` | — | Time zone not stated: compare with `time_stamp` per store before use; prefer `time_stamp`. |
| `_id` | objectId | 100% | 100% | all 27 | MongoDB document id of the event record. | confirmed | 24-hex-character ObjectId (values not shown) | record identifier | Unique key of the raw table; load as STRING. |
| `api_version` | string | 100% | 100% | all 27 | Version of the tracking API that sent the event. | inferred | `1.0` (only value seen in examples) | — | Probably constant; check distinct values in BigQuery. |

### Visitor, device and session

| Field | BSON type | Present | Non-null | Appears in | Meaning | Confidence | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---:|---:|---|---|---|---|---|---|
| `device_id` | string | 100% | 100% | all 27 | Identifier of the browser / device. | inferred | opaque string (values not shown); 7,691,556 distinct; up to 20,902 events per value | **personal data** (online identifier) | Pseudonymized in the Phase 2 export (§6). |
| `user_id_db` | string | 100% | 100% | all 27 | Customer account id in the shop database. | inferred | string (values not shown); **95.2% empty string** (not logged in); 31,127 distinct non-empty | **personal data** | `''` → NULL and pseudonymized in the Phase 2 export (§6): 39,440,191 NULL in BigQuery. |
| `email_address` | string (+ null) | 100% | >99.99% | all 27 | E-mail address of the visitor. | inferred | string (values not shown); null in 397 records; **empty or null in 39,443,921 records (95.20%)** (counted in the Phase 2 export) | **personal data** | `''` → NULL and pseudonymized in the Phase 2 export (§6). Never expose in marts. |
| `ip` | string | 100% | 100% | all 27 | IP address of the visitor. | confirmed | IPv4 dotted string (values not shown); 3,239,628 distinct, of which 1,474 IPv6 and 1 the text `unknown` (6 records); one IP has 63,448 events | **personal data** (GDPR) | Join key to `ip_locations._id` (§7). `unknown` → NULL and pseudonymized with the same key and label as `ip_locations._id` in the Phase 2 export (§6), so the join still works. Very frequent IPs: possible bots / proxies. |
| `user_agent` | string | 100% | 100% | all 27 | Browser user-agent string. | confirmed | e.g. `Mozilla/5.0 (iPhone; CPU iPhone OS 13_4_1 like Mac OS X) …` | quasi-identifier | Parse into device / OS / browser if needed. |
| `resolution` | string (+ null) | 100% | >99.99% | all 27 | Screen resolution of the device. | confirmed | `<width>x<height>`, e.g. `375x667` | — | — |
| `store_id` | string | 100% | 100% | all 27 | Id of the country shop (glamira.de, glamira.fr, …). | inferred | integer as string, e.g. `6`, `12`, `50` | — | Map to a store / country dimension; mapping table not in the data. |

### Page and navigation

| Field | BSON type | Present | Non-null | Appears in | Meaning | Confidence | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---:|---:|---|---|---|---|---|---|
| `current_url` | string | 100% | 100% | all 27 | URL of the page where the event happened. | confirmed | e.g. `https://www.glamira.fr/glamira-bagues-cool-breeze.html` | may hold personal data in the query string | Source of product URLs for crawling product names (Phase 1 step 6). Query string and fragment removed in the Phase 2 export (30,014,128 values, 72.4%). |
| `referrer_url` | string | 100% | 100% | all 27 | URL of the previous page. | inferred | site URL, external URL (e.g. `https://www.paypal.com/…`) or empty | may hold personal data in the query string | Used with `viewing_product_id` for `product_view_all_recommend_clicked` (Phase 1 step 6). Query string and fragment removed in the Phase 2 export (11,097,917 values, 26.8%); 92 values still contain an IPv4-like text. |
| `collect_id` | string | 29.07% | 29.07% | 4 event types (§2) | Id of the product collection / category shown on a listing page. | inferred | integer as string, e.g. `4380`; can be empty | — | Listing events only. |
| `cat_id` | string (+ null) | 29.07% | <0.01% | 4 event types (§2) | Category id. | inferred | integer as string, e.g. `455`; **null in all but 258 records** | — | Practically empty: drop or keep only for completeness. |
| `key_search` | string (+ null) | 0.58% | 0.18% | `search_box_action` | Text typed in the site search box. | inferred | free text (values not shown); null in 68.4% of `search_box_action` records | **may contain personal data** (free text) | Do not expose raw values; aggregate or drop. Phase 2 export scan: 0 e-mail-like and 0 IPv4-like values. |

### Product and product options

| Field | BSON type | Present | Non-null | Appears in | Meaning | Confidence | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---:|---:|---|---|---|---|---|---|
| `product_id` | string | 53.68% | 53.68% | 6 event types (§2) | Catalog id of the product. | confirmed | integer as **string**, e.g. `89592`; 19,417 distinct in the 6 product events of step 6 | — | Natural key of `dim_product`; `cart_products.product_id` is **int** → cast one side before joining. |
| `viewing_product_id` | string | 4.80% | 4.80% | 4 event types (§2) | Product shown on the page when a recommendation event fires. | inferred | integer as string, e.g. `102107` | — | Fallback for `product_id` in step 6 (all 3,816 values in `product_view_all_recommend_clicked` are among the 19,417 product ids). |
| `option` | array / object | 82.79% | 82.79% | 10 event types (§2) | Product options. **Array** of `{option_id, option_label, value_id, value_label, quality, quality_label}` on product and add-to-cart events; **object** of filter values on listing / sorting / view-all events. | confirmed | see §4 | — | Two shapes under one name: model as two separate structures. In BigQuery one `JSON` column (§9.2). |
| `option.option_id` | string | 52.90% | 52.90% | 4 event types (§2) | Id of an option type chosen on the product page. | inferred | integer as string, e.g. `105683` | — | — |
| `option.option_label` | string | 53.34% | 53.34% | 4 event types (§2) | Name of the option type. | confirmed | e.g. `alloy`, `diamond`, `pear` | — | — |
| `option.value_id` | string | 53.34% | 53.34% | 4 event types (§2) | Id of the chosen option value. | inferred | integer as string, e.g. `765253` | — | — |
| `option.value_label` | string | 53.34% | 53.34% | 4 event types (§2) | Chosen option value. | confirmed | e.g. `red-750`, `red-375`; can be empty | — | — |
| `option.quality` | string | 5.39% | 5.39% | `select_product_option_quality` | Stone quality grade chosen. | inferred | e.g. `A`, `AAA`, `AAAA` | — | `select_product_option_quality` only. |
| `option.quality_label` | string | 4.66% | 4.66% | `select_product_option_quality` | Display label of the quality grade. | inferred | e.g. `I`, `AAA`, `AAAA` | — | — |
| `option.alloy` | string | 29.18% | 29.18% | 6 event types (§2) | Metal filter on a listing page. | inferred | e.g. `white-585`, `yellow_white-silber_375`; often empty | — | — |
| `option.diamond` | string | 29.10% | 29.10% | 5 event types (§2) | Stone filter on a listing page. | inferred | e.g. `yellowdiamond`, `amethyst-cabochon`; often empty | — | — |
| `option.shapediamond` | string | 29.10% | 29.10% | 5 event types (§2) | Stone shape filter on a listing page. | inferred | integer as string, e.g. `3597`; often empty | — | — |
| `option.Kollektion` | string | 0.08% | 0.08% | `view_all_recommend` | Collection name (view-all recommendation page). | inferred | **URL-encoded** text, e.g. `Silver%20Design` | — | URL-decode before use. Capitalized field name. |
| `option.kollektion_id` | string | 0.08% | 0.08% | `view_all_recommend` | Collection id (view-all recommendation page). | inferred | integer as string, e.g. `1289` | — | — |
| `option.category id` | string | 0.08% | 0.08% | `view_all_recommend` | Category id (view-all recommendation page). | inferred | integer as string, e.g. `27` | — | Field name contains a **space**: rename on load. |
| `option.finish` | string | 0.08% | 0.08% | `view_all_recommend` | Surface finish. | inferred | e.g. `polished`; can be empty | — | — |
| `option.pearlcolor` | string | 0.08% | 0.08% | `view_all_recommend` | Pearl colour. | inferred | e.g. `white_pearl`; can be empty | — | — |
| `option.stone` | string | 0.08% | 0.08% | `view_all_recommend` | Stone id. | inferred | integer as string, e.g. `7` | — | — |
| `option.price` | string | 0.08% | 0.08% | `view_all_recommend` | Price shown on the view-all recommendation page. | inferred | string, e.g. `560.00`, `2,496.00` | — | Same parsing problem as `price`. |

### Cart and order

| Field | BSON type | Present | Non-null | Appears in | Meaning | Confidence | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---:|---:|---|---|---|---|---|---|
| `price` | string (+ null) | 0.45% | 0.45% | `add_to_cart_action` | Price of the product added to the cart. | inferred | string with **mixed number formats**: `1 278,00`, `364,00`, `1 099,00` | — | Parse per store locale into DECIMAL(18,2); null in 1,311 records. |
| `currency` | string (+ null) | 0.45% | 0.45% | `add_to_cart_action` | Currency of `price`. | confirmed | **symbol**, not ISO code: `€`, `zł`, `kr` | — | Map symbols to ISO 4217; `kr` is ambiguous (SEK / NOK / DKK) → resolve with `store_id`. |
| `is_paypal` | bool (+ null) | 0.45% | <0.01% | `add_to_cart_action` | Whether PayPal was involved (add-to-cart events). | inferred | bool in 1,309 records (only `true` seen in examples), otherwise null | — | Meaning unclear; low value for analysis. |
| `order_id` | string / int / double | 0.28% | 0.28% | `checkout`, `checkout_success` | Order number. | inferred | integer-like number (values not shown); **string** in `checkout` (can be empty), **int / double** in `checkout_success` | record identifier | In BigQuery `STRING`: 88,540 empty strings; the 9,963 doubles read `….0` (no fraction, no exponent). `NULLIF(order_id, '')`, then cast via FLOAT64 to INT64 in `fact_sales_order`. |
| `cart_products` | array | 1.10% | 1.10% | `checkout`, `checkout_success`, `view_shopping_cart` | Products in the cart. | confirmed | array of objects | — | Unnest: one row per product line in `fact_sales_order`. |
| `cart_products.product_id` | int | 0.88% | 0.88% | `checkout`, `checkout_success`, `view_shopping_cart` | Catalog id of the product in the cart. | confirmed | **int**, e.g. `103324` | — | Type differs from `product_id` (string). |
| `cart_products.amount` | int | 0.28% | 0.28% | `checkout`, `checkout_success` | Quantity of the product line. | inferred | int, e.g. `1`, `2` | — | Only in `checkout` and `checkout_success`. |
| `cart_products.price` | string | 0.06% | 0.06% | `checkout_success` | Unit price of the product line. | inferred | string, **mixed formats**: `880.00`, `343,00` | — | Only in `checkout_success`. Parse into DECIMAL(18,2). |
| `cart_products.currency` | string | 0.06% | 0.06% | `checkout_success` | Currency of the product line. | confirmed | symbol: `£`, `€`, `CHF` | — | Only in `checkout_success`. Map to ISO 4217. |
| `cart_products.option` | array / string | 0.88% | 0.88% | `checkout`, `checkout_success`, `view_shopping_cart` | Options of the product line. | confirmed | array of `{option_id, option_label, value_id, value_label}`, or a string (148,509 values) | — | String values are **always empty** (148,509 / 148,509, checked in BigQuery): treat as no options. |
| `cart_products.option.option_id` | int | 0.86% | 0.86% | `checkout`, `checkout_success`, `view_shopping_cart` | Option type id. | inferred | **int**, e.g. `261151` | — | Int here, string in `option`. |
| `cart_products.option.option_label` | string | 0.86% | 0.86% | `checkout`, `checkout_success`, `view_shopping_cart` | Option type name. | confirmed | e.g. `diamond`, `alloy` | — | — |
| `cart_products.option.value_id` | int | 0.86% | 0.86% | `checkout`, `checkout_success`, `view_shopping_cart` | Option value id. | inferred | **int**, e.g. `2166253` | — | Int here, string in `option`. |
| `cart_products.option.value_label` | string | 0.86% | 0.86% | `checkout`, `checkout_success`, `view_shopping_cart` | Option value. | confirmed | e.g. `Weißgold 585`, `Swarovsky Cristall` | — | Localized labels (German, …), unlike `option.value_label`. |

### Recommendations and marketing

| Field | BSON type | Present | Non-null | Appears in | Meaning | Confidence | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---:|---:|---|---|---|---|---|---|
| `show_recommendation` | string (+ null) | 100% | 81.25% | all 27 | Whether recommendations were shown. | inferred | **string** `"true"` / `"false"`, not boolean; null in 18.75% of records | — | Cast to BOOL; `recommendation` is a real boolean. |
| `recommendation` | bool (+ null) | 26.42% | 26.41% | `view_product_detail` | Whether the product view came from a recommendation. | inferred | bool, e.g. `false` | — | `view_product_detail` only. |
| `recommendation_product_id` | string (+ null) | 0.59% | 0.53% | 5 event types (§2) | Product id of the clicked / shown recommendation. | inferred | integer as string, e.g. `96459` | — | Always null in `listing_page_recommendation_clicked`. |
| `recommendation_clicked_position` | int (+ null) | 0.49% | 0.43% | `listing_page_recommendation_clicked`, `product_detail_recommendation_clicked` | Position of the clicked recommendation. | inferred | int, e.g. `0` | — | Always null in `listing_page_recommendation_clicked`. |
| `recommendation_product_position` | int / string (+ null) | 0.09% | 0.09% | `landing_page_recommendation_clicked`, `product_view_all_recommend_clicked`, `sorting_relevance_click_action` | Position of the recommended product. | inferred | **int** in `landing_page_recommendation_clicked`, **string** in 2 other events (e.g. `70`) | — | Cast to INT64; string values in `product_view_all_recommend_clicked` had no non-empty example. |
| `utm_source` | bool / string (+ null) | 26.42% | 26.41% | `view_product_detail` | Campaign source. | inferred | **bool `false`** (no campaign) in 99.2%, otherwise string, e.g. `criteo`, `recommendation` | — | `false` → NULL; `view_product_detail` only. In BigQuery (`STRING`) the bool reads as the text `false`. |
| `utm_medium` | bool / string (+ null) | 26.42% | 26.41% | `view_product_detail` | Campaign medium. | inferred | **bool `false`** in 99.2%, otherwise string, e.g. `retargeting`, `autocomplete` | — | Same as `utm_source`. |

## 4. `summary`: nested structures

**`option`** has two shapes depending on the event type (exact BSON types from `$type`):

| Shape | Records | Event types | Keys |
|---|---:|---|---|
| array | 22,208,495 | `add_to_cart_action`, `select_product_option`, `select_product_option_quality`, `view_product_detail` | `option_id`, `option_label`, `value_id`, `value_label`, `quality`, `quality_label` (one element per option) |
| object | 12,092,054 | `listing_page_recommendation_clicked`, `listing_page_recommendation_noticed`, `listing_page_recommendation_visible`, `view_all_recommend`, `view_listing_page`, `view_sorting_relevance` | `alloy`, `diamond`, `shapediamond` (listing filters); `Kollektion`, `kollektion_id`, `category id`, `finish`, `pearlcolor`, `stone`, `price`, `alloy` on `view_all_recommend` |

**`cart_products`** (array, one element per product line) appears in `view_shopping_cart`, `checkout` and `checkout_success`:

```
cart_products[]
├── product_id   int
├── amount       int      (checkout, checkout_success)
├── price        string   (checkout_success only)
├── currency     string   (checkout_success only)
└── option       array of {option_id int, option_label string, value_id int, value_label string}, or a string
```

`cart_products.option` is an array in 673,929 product lines and a string in 148,509.

## 5. `summary`: data quality issues

| # | Issue | Evidence | Handling (proposed) |
|---|---|---|---|
| 1 | Same field, different types per event type | `order_id`: string in `checkout`, int / double in `checkout_success`; `recommendation_product_position`: int vs string; `utm_source` / `utm_medium`: bool `false` vs string | Cast in staging models; test types in dbt |
| 2 | Same key, different types across structures | `product_id` string vs `cart_products.product_id` int; `option.option_id` string vs `cart_products.option.option_id` int | Cast both sides to one type before joins |
| 3 | Prices stored as text in several number formats | `1 278,00`, `364,00`, `880.00`, `2,496.00` | Parse per store locale into DECIMAL(18,2); test no row fails to parse |
| 4 | Currency stored as symbols | `€`, `£`, `zł`, `kr`, `CHF` | Map to ISO 4217; resolve `kr` with `store_id` |
| 5 | Booleans stored as text | `show_recommendation` = `"true"` / `"false"`; 159 events hold 140 other free-text values (§10.3) | Cast to BOOL; other values → NULL |
| 6 | Empty strings instead of NULL | `user_id_db` empty in 39,440,191 records (95.2%); `email_address` empty or null in 39,443,921 (95.2%); `checkout` / `checkout_success` `order_id` empty in 88,540; many `option.*` values empty | Already NULL in BigQuery for the 4 pseudonymized fields (§6); `NULLIF(x, '')` in staging for the others |
| 7 | Mostly empty fields | `cat_id` non-null in 258 of the 12,043,106 records that have it | Drop or document as unused |
| 8 | Field names that need renaming | `option.category id` (space), `option.Kollektion` (capital letter) | Rename on load |
| 9 | Very frequent visitors | one IP has 63,448 events; one `device_id` has 20,902 | Investigate bots before traffic metrics |
| 10 | No index on `collection` | every filter by event type is a full collection scan | Irrelevant after loading to BigQuery (partition / cluster there) |
| 11 | Placeholder text instead of a missing IP | `ip` = `unknown` in 6 records (5 `view_listing_page`, 1 `view_product_detail`); `lookup_status = invalid` in §7 | Already NULL in BigQuery (Phase 2 export) |
| 12 | Events from test environments and from another shop | 72,061 events on dev / test hosts (83 `checkout_success`) and 232,556 on `ring-paare` (241 `checkout_success`): 1.25% of all orders | Flag in staging, keep only `production` in facts (§10.4) |

## 6. Sensitive fields (both collections)

The Phase 2 export (`scripts/11_export_to_gcs.py`, commit `8c4abbe`, run `20261206`) pseudonymized the personal fields on the VM, before any file left it: raw e-mail addresses, IP addresses, device ids and user ids are **not** in GCS or BigQuery. They remain only in MongoDB on the VM and in the original dump (decision log [2.0a], [2.1]).

| Field | Category | Handling |
|---|---|---|
| `email_address` | personal data | **Pseudonymized** (label `email`); lower-cased and trimmed first; empty / null → NULL. 1,988,552 pseudonyms, 39,443,921 NULL |
| `ip` | personal data (GDPR) | **Pseudonymized** (label `ip`); canonical form first (`ipaddress`); `unknown` → NULL. 41,432,467 pseudonyms, 6 NULL |
| `ip_locations._id` | personal data (GDPR): the same IP addresses as `summary.ip` | **Pseudonymized with the same key, label and normalization as `summary.ip`**, so the join works (§9.3). The CSV with raw IPs (`output/ip_locations_full.csv`) stays on the VM and was not uploaded |
| `ip_locations.city`, `region`, `country_*` | location derived from the IP: personal data once joined to a visitor or event | In marts only as aggregates (counts per country / region / city), never next to a visitor identifier |
| `device_id` | personal data (online identifier) | **Pseudonymized** (label `device_id`), value as it is. 41,432,473 pseudonyms |
| `user_id_db` | personal data | **Pseudonymized** (label `user_id_db`); empty → NULL. 1,992,282 pseudonyms, 39,440,191 NULL |
| `key_search` | free text, may contain personal data | Exported as it is; scan found 0 e-mail-like and 0 IPv4-like values. Not exposed raw in marts; aggregate or drop |
| `user_agent` | quasi-identifier | Exported as it is; keep parsed attributes (device, OS, browser) only in marts |
| `order_id`, `_id` | record identifiers | Exported as they are; values not published in documentation |
| `current_url`, `referrer_url` | query strings may contain personal data | **Query string and fragment removed** in the export; 92 `referrer_url` values contain an IPv4-like text: all 92 are the host of the URL (87 private or loopback addresses, 5 public), none in a path or parameter; analyses group them as `(IPv4 host)` and never list them (§10.4) |

**Pseudonym.** HMAC-SHA256 with a 32-byte key kept in Secret Manager (`pseudonym-hmac-key`, version 1, one version for the whole project), input = field label + byte `0x00` + normalized value, written as 64 lowercase hex characters. The label makes the same text in two fields give two different pseudonyms; `summary.ip` and `ip_locations._id` share the label `ip` on purpose. Missing values stay NULL, so they never turn into one shared pseudonym. Without the key a pseudonym cannot be reversed by trying all IPv4 addresses or a list of e-mails; **with the key it can**, so pseudonymized data is still personal data (GDPR) and the raw layer stays restricted.

`product_names` (§8) holds public catalog data only and no personal data.

A dbt test will check that no e-mail address or IPv4 address reaches the mart layer (planned for Phase 3).

## 7. `ip_locations`: IP location

### 7.1 Overview

| Item | Value |
|---|---|
| Source | MongoDB 8.0.38, database `glamira`, collection `ip_locations`; same rows in `output/ip_locations_full.csv` on the VM (raw IPs: kept on the VM, not uploaded). BigQuery `glamira_raw.ip_locations` comes from MongoDB through the Phase 2 export, with `_id` pseudonymized (§6, §9) |
| Records | **3,239,628**: one per distinct value of `summary.ip` (all 41,432,473 events covered) |
| Fields | 8 in MongoDB, 6 columns in the CSV (§7.2) |
| Lookup source | IP2Location DB3 BIN dated **2016-11-29**: 8,891,452 IPv4 ranges, **0 IPv6 ranges**, no coordinates |
| Located | **98.82% of IPs, 98.876% of events** (`lookup_status = ok`) |
| Indexes | `_id_` only |
| Produced | 2026-12-04 11:52:10 UTC, commit `46e7c15`, `ip2location-python` 8.11.0, 330 s on the VM |

**How it was produced.** `scripts/7_process_ip_location.py` groups `summary` by `ip` in MongoDB (`$group`, with the number of events per IP), looks up each distinct IP in the BIN file, and writes each result to a temporary collection and to the CSV in a single pass. The temporary collection replaces `ip_locations` (`renameCollection`) only if it holds exactly one document per distinct IP, so a failed run never leaves a partial table under the real name. Placeholder strings returned by IP2Location (`-`, "This parameter is unavailable…", "IPV6 ADDRESS MISSING…", "INVALID…") are stored as NULL, and `lookup_status` records the reason.

### 7.2 Fields

| Field (MongoDB) | CSV column | BSON type | Null when | Meaning | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---|---|---|---|---|---|
| `_id` | `ip` | string | never | IP address, exactly as stored in `summary.ip`. | IPv4 dotted string (values not shown); also 1,474 IPv6 and the text `unknown` | **personal data** (GDPR) | Join key: `summary.ip = ip_locations._id`. Unique. |
| `country_code` | `country_code` | string | `lookup_status` ≠ `ok` (never null when `ok`) | Country of the IP. | two-letter code, e.g. `US`, `DE`, `HK` | location (§6) | `lookup_status = ok` ⇔ `country_code` not null (checked on all records). |
| `country_name` | `country_name` | string | `lookup_status` ≠ `ok` | Country name in English. | e.g. `United States`, `Hong Kong` | location (§6) | — |
| `region` | `region` | string | `lookup_status` ≠ `ok`; share of NULL among `ok` not measured | Region / state / province in English. | e.g. `California`, `North Carolina`, `Hong Kong (SAR)` | location (§6) | — |
| `city` | `city` | string | `lookup_status` ≠ `ok`; share of NULL among `ok` not measured | City name in English. | e.g. `Mountain View`, `Durham` | location (§6) | City names repeat across countries: group by country + region + city. |
| `lookup_status` | `lookup_status` | string | never | Outcome of the lookup. | 6 values (§7.3) | — | Filter `= 'ok'` for location metrics; report the share of other values. |
| `lookup_at` | — | date | never | Time of the lookup run (same value in every record of a run). | `2026-12-04 11:52:10 UTC` | — | Not in the CSV: add from the run metadata if needed. |
| `source` | — | string | never | Lookup database and its date. | `IP2Location DB3 2016-11-29` (only value) | — | Not in the CSV. Use as attribution text. |

There is no `latitude` / `longitude`: the DB3 edition has no coordinates (the first run had the placeholder text "This parameter is unavailable…" in these two columns for every record, so they were dropped). Dashboards map by country / region / city name.

**CSV vs MongoDB.** In the CSV, NULL is written as an empty field, the key column is named `ip`, and `lookup_at` / `source` are absent. Whether a load turns empty fields into NULL depends on its CSV options (`null_marker`, quoting): check it on the loaded table, and apply `NULLIF(x, '')` in staging so the result is the same either way.

**In BigQuery.** `glamira_raw.ip_locations` is loaded from the MongoDB collection as JSON Lines, not from the CSV: all 8 fields, `_id` holds the pseudonym of the IP (3,239,627 distinct + 1 NULL for `unknown`), `lookup_at` is a `TIMESTAMP`. Rename `_id` in staging (e.g. `ip_pseudonym`).

### 7.3 `lookup_status` values

| Value | Meaning | IPs | % IPs | Events | % events |
|---|---|---:|---:|---:|---:|
| `ok` | Public IPv4 with a country in the BIN | 3,201,386 | 98.82% | 40,966,752 | 98.876% |
| `not_found` | Public IPv4 without a country in the BIN | 36,471 | 1.13% | 455,806 | 1.100% |
| `ipv6_not_supported` | IPv6 address; the BIN has no IPv6 ranges | 1,474 | 0.05% | 4,009 | 0.0097% |
| `not_public` | Private, loopback or reserved address | 296 | 0.01% | 5,900 | 0.014% |
| `invalid` | Not an IP address (the text `unknown`, §5 #11) | 1 | <0.01% | 6 | <0.001% |
| `error` | The lookup library raised an exception | 0 | 0% | 0 | 0% |

### 7.4 Limitations

| # | Limitation | Evidence | Effect / handling |
|---|---|---|---|
| 1 | Lookup database older than the events | BIN dated 2016-11-29; events 2020-04-01 → 2020-06-04 (about 3.5 years later) | IP ranges may have changed owner or place since 2016; city level is less reliable than country level. State in the dashboard. |
| 2 | Public IPs not found | `not_found` = 1.100% of events | Probably ranges allocated or moved after 2016 (inferred, not verified). Show as "Unknown" rather than dropping the events. |
| 3 | No IPv6 lookup | `ipv6_not_supported` = 0.0097% of events | Negligible; a LITE IPv6 BIN would cover it. |
| 4 | No coordinates | DB3 edition | Map by name; ambiguous city names need country + region. |
| 5 | Location of the connection, not of the person | very frequent IPs (§5 #9) | VPNs, proxies, corporate gateways and mobile carriers place visitors where their network exits. |

### 7.5 Source and licence

Location data: **IP2Location** DB3 (IP-COUNTRY-REGION-CITY), version 2016-11-29, https://www.ip2location.com. The BIN file is licensed and is not redistributed: it is not in Git and not on GCS, and it was copied straight from the local machine to the VM. Dashboards and reports that show location data credit IP2Location.

## 8. `product_names`: product names (crawled)

### 8.1 Overview

| Item | Value |
|---|---|
| Source | `reactdata` endpoint of the Glamira web shops (`/productcustomizer/reactdata/index/id/<product_id>/`, allowed in their `robots.txt`); file `output/1.10_product_names/product_names_full.csv` on the Mac (not in MongoDB, not in Git) |
| Records | **19,511**, one per product id: the 19,417 ids of the product events of Phase 1 step 6 (`source = events`) + 94 ids of `checkout_success.cart_products` missing from that list (`source = cart`) |
| Columns | 16 (§8.2): 8 catalog fields + 8 crawl metadata fields |
| Named | **18,750 (96.10%)**; product ids from events: 18,656 / 19,417 (96.08%); all 94 cart ids |
| Language | English (`www.glamira.co.uk`, `store_code = glgb`) for 18,749 names; 1 Italian name (§8.4 #7) |
| Key | `product_id` unique (0 duplicates); `sku` also unique among named products (18,750 distinct) |
| Produced | 2026-12-05 13:18:45 → 22:46:48 UTC (`crawled_at_utc`), commit `e5f0805`, in two runs (the first one stopped by hand, the second resumed from the checkpoint); 27,306 product requests at about 2 per second |

**How it was produced.** For each product id the crawler asks `www.glamira.co.uk`, then `www.glamira.ie`, then the other shops where the product had events (by number of events); only a "404 Product not found" answer moves on to the next shop. `www.glamira.com` is never asked: it answers automated requests with a bot challenge, and the crawler never bypasses bot protection. Shops whose `robots.txt` could not be read (`www.glamira.al`, `www.glamira.store`, `www.glamira.com.ua`) are skipped. The crawler keeps only the 8 whitelisted fields of the answer, checks that the answer is for the product id asked, sends one shared limit of 2 requests per second with an identifying user agent, and stops on repeated blocks or 429 answers (none happened). Each finished product is appended to a checkpoint at once, and the CSV is rebuilt from it at the end of every run.

### 8.2 Columns

All columns are text in the CSV; an empty field means NULL. In BigQuery `glamira_raw.product_names` empty fields are loaded as NULL (checked: `category_name` 19,269 NULL, 0 empty strings); `http_status`, `stores_tried`, `attempts` are `INT64`, `crawled_at_utc` is `TIMESTAMP`, the other columns `STRING`.

| Column | Empty when | Meaning | Format / example | Notes for Phase 2/3 |
|---|---|---|---|---|
| `product_id` | never | Catalog id of the product. | integer as string, `76515` … `111419` | Natural key of `dim_product`. Load as STRING, like `summary.product_id`. |
| `product_name` | `crawl_status` ≠ `ok` | Current product name in the catalog (English shop). | e.g. `Wedding Ring Brilliant Dawn`, `Women's Necklace Eron`; at most 49 characters; 493 names with non-ASCII characters (`Ø`, `’`) | Not unique (18,725 distinct among 18,750): never join on it. Collapse double spaces (§8.4 #6). |
| `sku` | `crawl_status` ≠ `ok` | Stock keeping unit. | e.g. `C9042_001/F9042`, `P3726/X3728`; free gifts `FP-…` | Unique among named products. Free-gift rule: §8.4 #1. |
| `product_type` | `crawl_status` ≠ `ok` | Product type. | 15 values, e.g. `wedding_ring` (10,511), `ring` (3,147), `pendant` (1,928) | **Placeholders `--_select_--` (55) and `-1` (52)** → NULL; `collier` (10) is an older name for necklace (§8.4 #3). |
| `type_id` | `crawl_status` ≠ `ok` | Product kind in the shop system. | `simple` (15,184), `product_set` (3,561), `virtual` (4), `deposit` (1) | `virtual` / `deposit` are not jewellery (§8.4 #2). |
| `category_name` | `crawl_status` ≠ `ok`, and **98.71% of named products** | Category label. | e.g. `Wedding Rings`, `Earrings` | Too sparse to use; take categories from `product_type`. |
| `collection` | `crawl_status` ≠ `ok`, and 594 named products (3.17%) | Design collection. | 74 lowercase values, e.g. `twinset`, `vintage`, `classic` | — |
| `gender` | `crawl_status` ≠ `ok`, and 4,565 named products (24.35%) | Target gender. | `women` (10,002), `men` (4,183) | Show empty as "unspecified". |
| `store_code` | `crawl_status` ≠ `ok` | Shop that gave the answer, as the shop names itself. | `glgb` (18,749), `glit` (1) | Use to filter or flag non-English names. |
| `crawl_status` | never | Outcome of the crawl for this product. | 3 values in this file (§8.3) | Filter `= 'ok'` for names; keep the others as "unknown product". |
| `http_status` | `no_store_url` | HTTP status of the last answer. | `200` (`ok`), `404` (`not_found`) | Audit only. |
| `store_host` | `crawl_status` ≠ `ok` | Shop host that gave the name. | `www.glamira.co.uk` (18,749), `www.glamira.it` (1) | Audit only. |
| `stores_tried` | never | Number of shops asked. | `0` (`no_store_url`), `1` (18,749 `ok`), up to `57` (`not_found`) | Audit only. |
| `attempts` | never | Number of requests for this product, retries included. | equals `stores_tried` in this file (0 retries) | Audit only. |
| `source` | never | Why the id is in the file. | `events` (19,417), `cart` (94) | `cart` ids have no product event (they are free gifts, §8.4 #1). |
| `crawled_at_utc` | never | Time the answer was received. | ISO 8601 with offset, e.g. `2026-12-05T13:18:46+00:00` | Names change over time (§8.5): the name is the one valid at this time, not at event time (2020). |

### 8.3 `crawl_status` values

| Value | Meaning | Products | % |
|---|---|---:|---:|
| `ok` | Name found | 18,750 | 96.10% |
| `not_found` | Every shop asked answered "404 Product not found": probably removed from the catalog | 435 | 2.23% |
| `no_store_url` | No event URL on a shop host, so no shop to ask (events only on `www.ring-paare.de`, 317, or on test hosts, 9; decision log [1.9]) | 326 | 1.67% |

The crawler can also write `blocked`, `rate_limited`, `server_error`, `network_error`, `redirect`, `too_large`, `parse_error`, `http_error`, `robots_disallowed` and `invalid_product_id`; none of them is in the final file.

### 8.4 Data quality issues

| # | Issue | Evidence | Handling (proposed) |
|---|---|---|---|
| 1 | Free gifts in orders | All 94 `cart` ids are free gifts (name `Free …`; 93 `sku` `FP-…` and 1 `Fp-Ossie`); 1 more free gift has events (`103062`, `sku` `HP-free`). The 94 `cart` ids alone make 6,000 of the 35,065 `checkout_success` cart lines | Flag in `dim_product`: `is_free_gift = LOWER(sku) LIKE 'fp-%' OR LOWER(product_name) LIKE 'free %'` (95 products; the `sku` prefix alone misses `103062`, a case-sensitive test misses `Fp-Ossie`). Check the line prices of these products in Phase 2 |
| 2 | Non-jewellery items in the catalog | 5 products: `Express Shipping` (2), `Deposit`, `Order Surcharge`, `Shipping Label Fee`; `type_id` `virtual` / `deposit` | Flag (e.g. `is_merchandise = type_id NOT IN ('virtual', 'deposit')`) and exclude from product analysis |
| 3 | Placeholder values in `product_type` | `--_select_--` 55 (among them 9 bridal sets and 4 items of #2), `-1` 52 (among them the `Deposit` of #2): together 107 (0.57%); `collier` 10 | `NULLIF` both placeholders; map `collier` to `necklace` (to confirm) |
| 4 | Mostly empty fields | `category_name` empty in 98.71% of named products; `gender` in 24.35% | Do not use `category_name`; `gender` NULL → "unspecified" |
| 5 | Products without a name | 435 `not_found` + 326 `no_store_url` = 761 (3.90%) | Keep the row with NULL name; show "Unknown product (id)" in dashboards |
| 6 | Double spaces in names | 29 names, e.g. `Women's Wedding Ring  Noble Element` | `REGEXP_REPLACE(product_name, r'\s+', ' ')` in staging |
| 7 | One non-English name | `80348` `Fede nuziale Charming Shine`: not in the English shops, found on `www.glamira.it` (`store_code = glit`) | Keep; flag with `store_code` |
| 8 | CSV formula injection | 0 values of `product_name`, `sku`, `category_name`, `collection` start with `=`, `+`, `-` or `@` (`product_type = -1` is a number) | No action now; re-check on a new crawl before opening the CSV in a spreadsheet |

### 8.5 Comparison with the first run (December 2025)

The first run (old crawler, about 173 requests per second, non-200 answers counted as "not found") produced 18,567 names. It is kept only for comparison.

| Item | Value |
|---|---|
| Products named in both runs | 18,566 |
| Same name | **16,607 (89.45%)** |
| Different name, first run used a non-English shop | 1,626 (`de` 814, `fr` 446, `pt` 177, `se` 109, …) |
| Different name, both from an English shop | 333: 167 old names with the prefix `GLAMIRA …`, 142 other renames (e.g. `Women's Pendant Eron` → `Women's Necklace Eron`), 24 upper / lower case only |
| Same `sku` | 18,560 of 18,566: the products are the same, the catalog renamed them |
| Named now, not in the first run | 184 (94 `cart` + 90 `events`) |
| Named in the first run, `not_found` now | 1 (`102315`) |

Product names change over time, so a name belongs with its `crawled_at_utc`. Names of 2026 are used for events of 2020: for analysis by product this is acceptable (the `sku` is stable), but a dashboard should not present them as the names shown to visitors in 2020.

## 9. BigQuery raw layer: `glamira_raw`

### 9.1 Overview

| Item | Value |
|---|---|
| Dataset | `glamira-elt-2026.glamira_raw`, location `europe-west1` (same region as the GCS bucket; every dbt dataset must use the same location) |
| Source | GCS `export/20261206/`: one manifest per source lists every object with rows, bytes and CRC32C |
| Loaded | 2026-12-06 by `scripts/12_load_to_bigquery.py` (commit `e871f18`): one load job per source from the objects of the manifest (no wildcard), declared schema (no autodetect), `max_bad_records = 0`, unknown fields rejected, `WRITE_EMPTY`. Later export runs load automatically (§9.4) |
| Lineage | Table labels `export_run = 20261206` and `source`; the table description names the export run and what loaded it (the script or the Cloud Function) |
| Access | Dataset-level defaults only (project owners / writers / readers and the creator); no public access. Dashboards should read marts, not this dataset |

| Table | Rows (= manifest = source) | Logical size | Clustering | Schema file |
|---|---:|---:|---|---|
| `summary` | 41,432,473 | 22,619,124,333 bytes (21.07 GiB; 546 bytes per row) | `collection` | `schemas/bigquery/summary.json` |
| `ip_locations` | 3,239,628 | 463,197,669 bytes | — | `schemas/bigquery/ip_locations.json` |
| `product_names` | 19,511 | 2,915,040 bytes | — | `schemas/bigquery/product_names.json` |

No partitioning: `time_stamp` is an integer, and the data is a fixed period (2020-04-01 → 2020-06-04). Partition by event time in staging, after converting `time_stamp` to `TIMESTAMP`. Clustering by `collection` lets a query on one event type (for example `checkout_success`, 26,079 records, 0.06% of rows) read less.

### 9.2 Types in BigQuery

Column names and nesting are the same as in MongoDB. Field types follow the types measured on all records (§3), with `JSON` where the shape changes between records:

| Field | Type in MongoDB | Type in BigQuery | How to read it |
|---|---|---|---|
| `_id` | objectId | `STRING` | 24 hex characters |
| `time_stamp` | int | `INT64` | `TIMESTAMP_SECONDS(time_stamp)` |
| `email_address`, `ip`, `device_id`, `user_id_db` | string | `STRING` | pseudonym: 64 hex characters, or NULL (§6) |
| `is_paypal`, `recommendation` | bool | `BOOL` | — |
| `recommendation_clicked_position` | int | `INT64` | — |
| `option` | array / object | `JSON` | `JSON_TYPE(option)` is `array` (22,208,495) or `object` (12,092,054); elements with `JSON_QUERY_ARRAY(option)`; values with `JSON_VALUE(option, '$.alloy')`; a key with a space: `JSON_VALUE(option, '$."category id"')` |
| `cart_products` | array of objects | `RECORD REPEATED` | `UNNEST(cart_products)`; `product_id` and `amount` are `INT64`, `price` and `currency` `STRING` |
| `cart_products.option` | array / string | `JSON` | `array` (673,929 lines) or the empty string (148,509 lines: no options) |
| `order_id` | string / int / double | `STRING` | empty string in 88,540 records; doubles read `….0` (9,963): `CAST(CAST(NULLIF(order_id, '') AS FLOAT64) AS INT64)` |
| `recommendation_product_position` | int / string | `STRING` | cast to `INT64` in staging |
| `utm_source`, `utm_medium` | bool / string | `STRING` | the bool `false` reads as the text `false` → NULL in staging |
| other `summary` fields | string | `STRING` | — |
| `ip_locations._id` | string | `STRING` | pseudonym of the IP (§6, §7) |
| `ip_locations.lookup_at` | date | `TIMESTAMP` | — |

### 9.3 Checks after loading (2026-12-06)

| Check | Result |
|---|---|
| Rows per table = export manifest = MongoDB / CSV | 41,432,473 / 3,239,628 / 19,511 |
| `option` shapes | 22,208,495 `array` + 12,092,054 `object` + 7,131,924 NULL: same as §4 |
| `cart_products.option` strings | 148,509, all empty |
| `order_id` in `checkout` / `checkout_success` | 114,619 non-null, 88,540 empty, 9,963 with `.`, 0 with a non-zero fraction, 0 in exponent form |
| `ip_locations._id` unique | 3,239,627 distinct + 1 NULL = 3,239,628 rows |
| **`summary.ip` → `ip_locations._id`** | **41,432,467 of 41,432,467 events with an IP join (100%)**; 40,966,752 events (98.876%) get a location, as on the raw IPs (§7.3) |

### 9.4 Automatic load: Cloud Function `bq-gcs-loader`

Since 2026-12-06 a new export run loads into BigQuery without a manual step (commit `6cb1906`).

| Item | Value |
|---|---|
| Trigger | An object is finalized in the raw bucket. Only `export/<run_id>/_manifests/<source>.json` starts a load; data parts and any other object are ignored. The export uploads a source's manifest last, after every part |
| Checks and job | The same code as `scripts/12_load_to_bigquery.py` (`gcp_data_collection.bq_load`): manifest complete, every object's size and CRC32C, declared schema, `max_bad_records = 0`, rows written = rows in the table = rows in the manifest |
| Target dataset | Run id `YYYYMMDD` or `YYYYMMDD-suffix` → `glamira_raw`; `sample-…` → `glamira_sandbox` (test dataset, tables expire after 1 day); any other run id is ignored. The function never creates a dataset |
| Identity and access | Runs as the service account `glamira-loader` (reads the bucket, writes the two datasets, runs jobs). Only the trigger's service account may call it, and only from inside Google Cloud: calls from the internet get 404, with or without a token |
| Failure | Logged as `ERROR` in Cloud Logging (filter `jsonPayload.component = "bq-gcs-loader"`); not retried; a failed job writes nothing, so the table keeps its previous data. Rerun by hand with `scripts/12_load_to_bigquery.py` |

The table always holds the newest complete export run. When a manifest arrives, the function compares its run id with the table's `export_run` label:

| Table | Action | Write |
|---|---|---|
| Missing or empty | load | `WRITE_EMPTY` |
| Label = the same run | skip | — |
| Label = an older run | replace | `WRITE_TRUNCATE` (whole table) |
| Label = a newer run | refuse, logged as `WARNING` | — |
| Rows without an `export_run` label | refuse | — |

In `glamira_sandbox` a different run always replaces the table.

What this means for users of the raw tables:

- **One run per table, no duplicates.** Rows are never appended. A manifest sent again, or one event delivered twice, is a skip. Which run a table holds:
  `SELECT table_name, option_value FROM glamira_raw.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE option_name = 'labels'`
- **Full snapshots only.** An export that contains only new events would replace the table with those events. Loading increments needs another design.
- **Loading again.** Export under a new run id (for example `20261206-r2`). The same run id is skipped, and a second export with the same run id does not upload the data parts again.
- **A few seconds of lag in the label.** Labels and description are set right after the job; in between, the table holds the new rows under the old label.

Tested on `glamira_sandbox` on 2026-12-06 (decision log 2.5d):

| Test | Result |
|---|---|
| New run (`product_names`, 19,511 rows) | Loaded; about 15 s from manifest upload to table ready (about 10 s of that is the function starting; the job takes 1.1 s) |
| Same manifest uploaded again | Skip; no job, table unchanged |
| Other object in the run folder | Ignored |
| Newer run | Replaced: 19,511 rows (not 39,022), label of the new run |
| `summary` sample (100,000 rows, 2 parts) | Loaded in an 8 s job, clustered by `collection`; the same event arrived twice and the second copy was a skip |
| `scripts/12_load_to_bigquery.py --replace` on the clustered table | 100,000 rows (not 200,000), clustering kept |
| Two events at the same moment (one instance) | The second waited or got HTTP 429 and was delivered again within a second; none lost |
| `glamira_raw` during the tests | Unchanged |

## 10. Profiling, reconciliation and data rules (Phase 2)

Phase 2 step 2.6 (2026-12-06 / 07) tested the pipeline end to end, profiled the raw layer and checked it against MongoDB and against the export of the first project run. §10.1–§10.3 report what was measured; §10.4 and §10.5 are the rules decided from it, for the Phase 3 models and for keeping data.

### 10.1 Column profile: `glamira_audit.column_profile`

| Item | Value |
|---|---|
| Table | `glamira-elt-2026.glamira_audit.column_profile`, location `europe-west1`. One row per profile run, table, group and column; every column is described in `schemas/bigquery/glamira_audit/column_profile.json` |
| Made by | `scripts/13_profile_bigquery.py` (README step 13). Every query is dry-run first; a run stops before any query if it would read more than `--max-gib` (default 30). A run id that already has rows for a table is refused, so rows are never duplicated |
| Runs | `20261206T222424Z`: `product_names` (16 rows) and `ip_locations` (8 rows), 0.44 GiB read. `20261206T223522Z`: `summary`, 916 rows = 32 columns for each of 28 groups (27 event types and `__all__`) + the 5 fields inside `cart_products` for the 4 groups that have it; 21.93 GiB read in one scan per query (`GROUPING SETS`), 388 s |
| Measures | non-null / null, empty strings, exact distinct count, length, values that cast to `INT64` / `FLOAT64` / `BOOL`, pseudonym format, min / max, true / false, JSON types, array sizes, top 10 values |
| What may be published | Columns classified **sensitive** (pseudonyms, ids, URLs, user agent, search text, IP region and city) get counts only; a column missing from the classification counts as sensitive. Top values of **general** columns are kept only if seen in at least **100** rows of the group (small-cell suppression), filtered inside BigQuery. Rows written before this rule were cleaned on 2026-12-07 with `sql/maintenance/2.6c_suppress_small_top_values.sql` (98 rows changed) |
| Recovery window | Time travel of `glamira_audit` set to 48 hours (the minimum) |

Example: how `order_id` looks per event type.

```sql
SELECT
    collection_group
  , non_null_count
  , empty_string_count
  , int_castable_count
  , float_castable_count
FROM `glamira-elt-2026.glamira_audit.column_profile`
WHERE
    profile_run_id = '20261206T223522Z'
    AND table_name = 'summary'
    AND column_name = 'order_id'
    AND non_null_count > 0
ORDER BY collection_group
```

A later export can be profiled under a new run id and compared with these rows column by column (drift between runs).

### 10.2 Reconciliation

| Check | Method | Result |
|---|---|---|
| End to end: export → GCS → Cloud Function → BigQuery | The 42 `summary` parts of run `20261206` copied under run `sample-04`; the manifest triggered the function, which replaced the table in `glamira_sandbox` | 41,432,473 rows; `COUNT(DISTINCT _id)` and `BIT_XOR(FARM_FINGERPRINT(_id))` equal to `glamira_raw.summary`; load job 69 s |
| MongoDB (profile of §1–§5) ↔ BigQuery (§10.1) | Non-null count and types per event type and field | 28 / 28 groups with the same rows; 916 pairs: 857 equal, 59 differ as the export rules R1–R4 below say, 0 unexplained |
| Export of the first project run (December 2025) ↔ this export | Per event type and field: non-null count and a 60-bit checksum of MD5(`_id`, value), computed on each side; no row left its machine | Rows and `_id` sets equal; 1,522 of 1,539 cells equal (every comparable value, URLs after cutting the query string). The 17 others are all `option`: the first run held an **empty array** in 29,340,419 events, which lost the options of 22,208,495 events and added the field to 7,131,924 events that never had it. **This export matches the source dump.** The first run's files were deleted on 2026-12-07 |

Expected differences between MongoDB and BigQuery (what the export changes on purpose):

| Rule | Field | MongoDB | BigQuery | Records |
|---|---|---|---|---:|
| R1 | `email_address` | empty string | NULL (no pseudonym for a missing value, §6) | 39,443,524 |
| R2 | `user_id_db` | empty string | NULL | 39,440,191 |
| R3 | `ip` | `unknown` | NULL | 6 |
| R4 | `cart_products` | empty array | no elements: a `REPEATED` field cannot tell an empty array from a missing field. In `view_shopping_cart` an empty array means an empty cart | 92,714 (`view_shopping_cart`); elements 822,438 on both sides |

### 10.3 Data quality findings

Grouped by data quality dimension; the issues already listed in §5 are not repeated.

| Dimension | Finding | Handling in Phase 3 |
|---|---|---|
| Uniqueness | `product_names`: 18,750 SKUs but 18,725 distinct names: 25 names are shared by different products | `dim_product` keyed by `product_id`, never by name |
| Completeness | `product_names.category_name` in 242 of 19,511 products (1.2%); `gender` NULL in 27%. `ip_locations`: 38,242 IPs without a country (§7.3) | Do not build reports on `category_name`; show "unknown" countries as their own value |
| Validity | `price` casts to `FLOAT64` in 45,785 of 186,590 values (the rest use locale formats, §5 #3). `show_recommendation`: 159 events in 5 page-view event types hold 140 free-text values instead of `true` / `false`. `resolution`: 239 values are a bare number, not `WxH` | Parse `price` per store locale and test that every value parses; other `show_recommendation` values → NULL |
| Consistency | `order_id` is numeric in exactly the 26,079 `checkout_success` events, 9,963 of them written `….0` (§9.2). `product_id`, `store_id`, `viewing_product_id`, `recommendation_product_id` cast to `INT64` in 100% of values. `utm_source` / `utm_medium` hold the bool `false` about 10.85 million times | Cast in staging; `false` → NULL |
| Referential integrity | Product references → `product_names`: **0 missing in `checkout_success`** and in every single-value product column except `sorting_relevance_click_action` (2 references, 1 id). Cart lines miss in `view_shopping_cart` (663 references, 45 ids) and `checkout` (33, 9). 97.8–98.9% of references per event type have a product name | dbt `relationships` test on the order fact (expect 0); a missing name shows as "unknown product" |
| Representativeness | Test and other-shop traffic (§10.4) | Filter in facts |

### 10.4 Which events count: `host_class`

Each event is classified by the host of `current_url` (`LOWER(NET.HOST(current_url))`), with the first matching rule winning (`sql/analyses/2.6c_m2_current_host.sql`):

| Class | Rule | Hosts | Events | `checkout_success` |
|---|---|---:|---:|---:|
| `no_url` | no host | — | 1,178 | 2 |
| `dev_test` | `localhost`, `*.local`, an IPv4 address, or a label `test.`, `dev….`, `stage.`, `staging.`, `preprod.`, `uat.` | 9 | 72,061 | 83 |
| `other_shop` | a label `ring-paare.` | 1 | 232,556 | 241 |
| `production` | `….glamira.<tld>` | 93 | 41,125,528 | 25,753 |
| `other` | anything else (translated pages, pages saved on a device, intranet names) | 437 | 1,150 | 0 |
| Total | | 541 | 41,432,473 | 26,079 |

Test traffic is 0.17% of all events but 9.9% of `view_sorting_relevance`. Without a filter, order counts would be 1.25% too high (326 orders).

Rules (decided 2026-12-07):

- **Raw stays as loaded.** Staging adds `host_class` to every event (one dbt macro, Phase 3).
- **Facts keep only `production`** (an allow-list): a new test host is left out automatically. The price: an order on a new production host is left out too, so a dbt test warns when the share of `checkout_success` outside `production` goes above 2% (now 1.25%).
- **`ring-paare` is left out of the Glamira facts.** This is an assumption, not confirmed by a data owner: it is another shop on the same tracking system, and 317 products appear only there: they have no Glamira store URL and so no crawled name (§8). Changing it is one line in the macro.
- **Definition.** An order is a `checkout_success` event whose `current_url` host is in class `production`.
- **Limitation.** A test order placed on a production domain cannot be told apart by host.

### 10.5 Retention

Pseudonymized data is still personal data (§6), so every copy has an end date or a review date (GDPR Art. 5(1)(e), storage limitation). The bucket rules are kept in `config/gcs/raw_bucket_lifecycle.json`.

| Copy | Content | Kept until | How |
|---|---|---|---|
| Source dump `glamira_ubl_oct2019_nov2019.tar.gz` in the raw bucket | raw, personal data | 180 days after upload (about 2027-05-29) | bucket lifecycle rule, then 7 days of soft delete |
| Export parts and manifests `export/<run_id>/` | pseudonymized | 30 days after they are written (run `20261206`: about 2027-01-05) | bucket lifecycle rule, then 7 days of soft delete; also applies to later runs |
| MongoDB on the VM disk | raw, personal data | end of Phase 2 | VM and disk deleted by hand; MongoDB can be rebuilt from the dump in about 12 minutes |
| `glamira_raw` tables | pseudonymized | end of Phase 3; review on 2027-06-06 | dataset label `retention_review`; no automatic expiration |
| `glamira_sandbox` tables | samples, pseudonymized | 1 day | default table expiration |
| `glamira_audit.column_profile` | counts; top values seen in ≥ 100 rows | as long as the project | — |
| One offline copy of the source dump on the maintainer's encrypted laptop | raw, personal data | review on 2027-06-06 | for rerunning this pipeline only |

Deleted data stays recoverable for a while: BigQuery time travel (7 days; 48 hours for `glamira_audit`) and fail-safe (7 days), GCS soft delete (7 days). A request to erase data has to wait for or account for these windows.
