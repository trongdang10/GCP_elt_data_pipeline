# Data Dictionary: `glamira.summary`

Tracking events of the Glamira jewellery web shops (one record = one event in a visitor's session), restored from the course dump into MongoDB. This dictionary describes every field found in the data and the issues to handle in the BigQuery raw layer (Phase 2) and in dbt (Phase 3).

## 1. Overview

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

## 2. Event types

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

## 3. Fields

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
| `device_id` | string | 100% | 100% | all 27 | Identifier of the browser / device. | inferred | opaque string (values not shown); 7,691,556 distinct; up to 20,902 events per value | **personal data** (online identifier) | Pseudonymize before marts. |
| `user_id_db` | string | 100% | 100% | all 27 | Customer account id in the shop database. | inferred | string (values not shown); **95.2% empty string** (not logged in); 31,127 distinct non-empty | **personal data** | Treat `''` as NULL; pseudonymize before marts. |
| `email_address` | string (+ null) | 100% | >99.99% | all 27 | E-mail address of the visitor. | inferred | string (values not shown); null in 397 records | **personal data** | Share of empty strings not measured. Never expose in marts. |
| `ip` | string | 100% | 100% | all 27 | IP address of the visitor. | inferred | IPv4-style string (values not shown); 3,239,628 distinct; one IP has 63,448 events | **personal data** (GDPR) | Input of IP location (Phase 1 step 5); pseudonymize afterwards. Very frequent IPs: possible bots / proxies. |
| `user_agent` | string | 100% | 100% | all 27 | Browser user-agent string. | confirmed | e.g. `Mozilla/5.0 (iPhone; CPU iPhone OS 13_4_1 like Mac OS X) …` | quasi-identifier | Parse into device / OS / browser if needed. |
| `resolution` | string (+ null) | 100% | >99.99% | all 27 | Screen resolution of the device. | confirmed | `<width>x<height>`, e.g. `375x667` | — | — |
| `store_id` | string | 100% | 100% | all 27 | Id of the country shop (glamira.de, glamira.fr, …). | inferred | integer as string, e.g. `6`, `12`, `50` | — | Map to a store / country dimension; mapping table not in the data. |

### Page and navigation

| Field | BSON type | Present | Non-null | Appears in | Meaning | Confidence | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---:|---:|---|---|---|---|---|---|
| `current_url` | string | 100% | 100% | all 27 | URL of the page where the event happened. | confirmed | e.g. `https://www.glamira.fr/glamira-bagues-cool-breeze.html` | may hold personal data in the query string | Source of product URLs for crawling product names (Phase 1 step 6). Query strings were stripped in profiling outputs. |
| `referrer_url` | string | 100% | 100% | all 27 | URL of the previous page. | inferred | site URL, external URL (e.g. `https://www.paypal.com/…`) or empty | may hold personal data in the query string | Used with `viewing_product_id` for `product_view_all_recommend_clicked` (Phase 1 step 6). |
| `collect_id` | string | 29.07% | 29.07% | 4 event types (§2) | Id of the product collection / category shown on a listing page. | inferred | integer as string, e.g. `4380`; can be empty | — | Listing events only. |
| `cat_id` | string (+ null) | 29.07% | <0.01% | 4 event types (§2) | Category id. | inferred | integer as string, e.g. `455`; **null in all but 258 records** | — | Practically empty: drop or keep only for completeness. |
| `key_search` | string (+ null) | 0.58% | 0.18% | `search_box_action` | Text typed in the site search box. | inferred | free text (values not shown); null in 68.4% of `search_box_action` records | **may contain personal data** (free text) | Do not expose raw values; aggregate or drop. |

### Product and product options

| Field | BSON type | Present | Non-null | Appears in | Meaning | Confidence | Format / example | Sensitivity | Notes for Phase 2/3 |
|---|---|---:|---:|---|---|---|---|---|---|
| `product_id` | string | 53.68% | 53.68% | 6 event types (§2) | Catalog id of the product. | confirmed | integer as **string**, e.g. `89592`; 19,417 distinct in the 6 product events of step 6 | — | Natural key of `dim_product`; `cart_products.product_id` is **int** → cast one side before joining. |
| `viewing_product_id` | string | 4.80% | 4.80% | 4 event types (§2) | Product shown on the page when a recommendation event fires. | inferred | integer as string, e.g. `102107` | — | Fallback for `product_id` in step 6 (all 3,816 values in `product_view_all_recommend_clicked` are among the 19,417 product ids). |
| `option` | array / object | 82.79% | 82.79% | 10 event types (§2) | Product options. **Array** of `{option_id, option_label, value_id, value_label, quality, quality_label}` on product and add-to-cart events; **object** of filter values on listing / sorting / view-all events. | confirmed | see §4 | — | Two shapes under one name: model as two separate structures. |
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
| `order_id` | string / int / double | 0.28% | 0.28% | `checkout`, `checkout_success` | Order number. | inferred | integer-like number (values not shown); **string** in `checkout` (can be empty), **int / double** in `checkout_success` | record identifier | Cast to INT64 in `fact_sales_order`; check doubles have no fraction. |
| `cart_products` | array | 1.10% | 1.10% | `checkout`, `checkout_success`, `view_shopping_cart` | Products in the cart. | confirmed | array of objects | — | Unnest: one row per product line in `fact_sales_order`. |
| `cart_products.product_id` | int | 0.88% | 0.88% | `checkout`, `checkout_success`, `view_shopping_cart` | Catalog id of the product in the cart. | confirmed | **int**, e.g. `103324` | — | Type differs from `product_id` (string). |
| `cart_products.amount` | int | 0.28% | 0.28% | `checkout`, `checkout_success` | Quantity of the product line. | inferred | int, e.g. `1`, `2` | — | Only in `checkout` and `checkout_success`. |
| `cart_products.price` | string | 0.06% | 0.06% | `checkout_success` | Unit price of the product line. | inferred | string, **mixed formats**: `880.00`, `343,00` | — | Only in `checkout_success`. Parse into DECIMAL(18,2). |
| `cart_products.currency` | string | 0.06% | 0.06% | `checkout_success` | Currency of the product line. | confirmed | symbol: `£`, `€`, `CHF` | — | Only in `checkout_success`. Map to ISO 4217. |
| `cart_products.option` | array / string | 0.88% | 0.88% | `checkout`, `checkout_success`, `view_shopping_cart` | Options of the product line. | confirmed | array of `{option_id, option_label, value_id, value_label}`, or a string (148,509 values) | — | String values probably empty (to verify): treat as no options. |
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
| `utm_source` | bool / string (+ null) | 26.42% | 26.41% | `view_product_detail` | Campaign source. | inferred | **bool `false`** (no campaign) in 99.2%, otherwise string, e.g. `criteo`, `recommendation` | — | `false` → NULL; `view_product_detail` only. |
| `utm_medium` | bool / string (+ null) | 26.42% | 26.41% | `view_product_detail` | Campaign medium. | inferred | **bool `false`** in 99.2%, otherwise string, e.g. `retargeting`, `autocomplete` | — | Same as `utm_source`. |

## 4. Nested structures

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

## 5. Data quality issues

| # | Issue | Evidence | Handling (proposed) |
|---|---|---|---|
| 1 | Same field, different types per event type | `order_id`: string in `checkout`, int / double in `checkout_success`; `recommendation_product_position`: int vs string; `utm_source` / `utm_medium`: bool `false` vs string | Cast in staging models; test types in dbt |
| 2 | Same key, different types across structures | `product_id` string vs `cart_products.product_id` int; `option.option_id` string vs `cart_products.option.option_id` int | Cast both sides to one type before joins |
| 3 | Prices stored as text in several number formats | `1 278,00`, `364,00`, `880.00`, `2,496.00` | Parse per store locale into DECIMAL(18,2); test no row fails to parse |
| 4 | Currency stored as symbols | `€`, `£`, `zł`, `kr`, `CHF` | Map to ISO 4217; resolve `kr` with `store_id` |
| 5 | Booleans stored as text | `show_recommendation` = `"true"` / `"false"` | Cast to BOOL |
| 6 | Empty strings instead of NULL | `user_id_db` empty in 39,440,191 records (95.2%); many `option.*` values empty | `NULLIF(x, '')` in staging |
| 7 | Mostly empty fields | `cat_id` non-null in 258 of the 12,043,106 records that have it | Drop or document as unused |
| 8 | Field names that need renaming | `option.category id` (space), `option.Kollektion` (capital letter) | Rename on load |
| 9 | Very frequent visitors | one IP has 63,448 events; one `device_id` has 20,902 | Investigate bots before traffic metrics |
| 10 | No index on `collection` | every filter by event type is a full collection scan | Irrelevant after loading to BigQuery (partition / cluster there) |

## 6. Sensitive fields

| Field | Category | Planned handling |
|---|---|---|
| `email_address` | personal data | Not exposed beyond the raw layer; pseudonymize with keyed HMAC-SHA256 (planned) |
| `ip` | personal data (GDPR) | Used for IP location, then pseudonymized (planned) |
| `device_id` | personal data (online identifier) | Pseudonymize (planned) |
| `user_id_db` | personal data | Pseudonymize (planned) |
| `key_search` | free text, may contain personal data | Not exposed raw; aggregate or drop |
| `user_agent` | quasi-identifier | Keep parsed attributes (device, OS, browser) only in marts |
| `order_id`, `_id` | record identifiers | Values not published in documentation |
| `current_url`, `referrer_url` | query strings may contain personal data | Strip query strings where not needed |

A dbt test will check that no e-mail address or IPv4 address reaches the mart layer (planned for Phase 3).
