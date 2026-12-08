# Data model: core and mart layers

The core layer (`glamira_core`, built by dbt) is a **star schema**: one fact table at order-line grain and six dimensions that answer who, what, where, when and how. A separate intermediate table holds the one definition of "an order". The mart layer (`glamira_mart`) is one wide table for Looker Studio, built on top of this star without identifiers (see [Mart](#mart-for-dashboards)).

Row counts are from the dev build of 2026-12-07 and include the Unknown row (key `-1`) of each dimension. Decisions behind the model: [architecture_decisions.md](architecture_decisions.md); column definitions are also stored as BigQuery column descriptions (dbt `persist_docs`).

## Star schema

```mermaid
erDiagram
    fact_sales_order }o--|| dim_date : "order_date_key"
    fact_sales_order }o--|| dim_store : "store_key"
    fact_sales_order }o--|| dim_customer : "customer_key"
    fact_sales_order }o--|| dim_product : "product_key"
    fact_sales_order }o--|| dim_location : "location_key"
    fact_sales_order }o--|| dim_device : "device_key"

    fact_sales_order {
        INT64 sales_order_line_key PK "hash of order_id + line_number"
        STRING order_id "degenerate dimension"
        INT64 line_number
        INT64 order_date_key FK
        INT64 store_key FK
        INT64 customer_key FK
        INT64 product_key FK
        INT64 location_key FK
        INT64 device_key FK
        DATE order_date_local "partition, shop time zone"
        TIMESTAMP order_time_utc
        DATETIME order_time_local
        INT64 order_hour_local
        INT64 order_qty
        NUMERIC unit_price "store currency"
        NUMERIC sales_amount "store currency"
        STRING currency_code "ISO 4217"
        NUMERIC sales_amount_eur "ECB monthly rate, NULL if none"
        BOOL has_fx_rate
        BOOL is_first_order
        BOOL is_qty_outlier "qty above 10"
        BOOL is_price_parsed
    }

    dim_date {
        INT64 date_key PK "yyyymmdd"
        DATE full_date
        INT64 year_number
        INT64 quarter_number
        INT64 month_number
        STRING month_name
        STRING year_month
        INT64 iso_week_number
        INT64 iso_day_of_week "Monday = 1"
        STRING day_name
        BOOL is_weekend
    }

    dim_store {
        INT64 store_key PK
        STRING store_id "natural key"
        STRING shop_tld
        STRING shop_domain_name
        STRING shop_country_code
        STRING shop_country_name
        STRING currency_code
        STRING time_zone "IANA"
        INT64 tld_count
    }

    dim_customer {
        INT64 customer_key PK
        STRING customer_id "pseudonym of account or device"
        STRING customer_type "registered, guest"
        DATE first_order_date
    }

    dim_product {
        INT64 product_key PK
        STRING product_id "natural key"
        STRING product_name
        STRING sku
        STRING product_type
        STRING catalog_item_type
        STRING collection_name
        STRING target_gender
        STRING crawl_status
        BOOL has_product_name
        BOOL is_free_gift
        BOOL is_merchandise
    }

    dim_location {
        INT64 location_key PK "hash of country + region + city"
        STRING country_code
        STRING country_name
        STRING region_name
        STRING city_name
    }

    dim_device {
        INT64 device_key PK "junk dimension"
        STRING device_type
        STRING os_family
        STRING browser_family
        BOOL is_bot
    }
```

| Table | Grain | Rows | Personal data label |
|---|---|---:|---|
| `fact_sales_order` | one order line | 34,570 | pseudonymized (`customer_key`, `order_id`) |
| `dim_date` | one calendar day of 2020 | 367 | none |
| `dim_store` | one shop configuration (`store_id`) | 65 | none |
| `dim_customer` | one account, or one device for guests | 23,790 | pseudonymized |
| `dim_product` | one catalog product | 19,512 | none |
| `dim_location` | one country + region + city from the IP lookup | 54,577 | none |
| `dim_device` | one combination of device type, OS family, browser family | 41 | none |

Conventions used in every table:

- **Surrogate keys** are `FARM_FINGERPRINT` of the natural key (INT64): the same key on every rebuild, no lookup table.
- **Unknown member:** every dimension has a row with key `-1`; the fact never holds a NULL key, so inner joins keep every line.
- **Slowly changing dimensions:** type 1 everywhere (current values only); product names are from a 2026 crawl.
- **Additivity:** `order_qty` and `sales_amount_eur` add up across all dimensions; `sales_amount` only within one currency; orders are counted with `COUNT(DISTINCT order_id)`.

## How the tables are built

The lineage graph from `dbt docs` shows every source, reference table, model and test with its dependencies:

![dbt lineage graph](diagrams/dbt_lineage.png)

```mermaid
flowchart LR
    subgraph raw["glamira_raw"]
        summary[("summary")]
        ip[("ip_locations")]
        pn[("product_names")]
    end
    subgraph seeds["seeds"]
        sd["shop_domains"]
        fx["fx_rates_monthly"]
    end
    subgraph staging["glamira_staging (views)"]
        cs["stg_glamira__checkout_success"]
        ol["stg_glamira__order_lines"]
        sp["stg_glamira__products"]
        sl["stg_glamira__ip_locations"]
    end
    subgraph core["glamira_core (tables)"]
        io["int_glamira__orders<br/>one row per order"]
        f["fact_sales_order<br/>incremental, partitioned by day"]
        ds["dim_store"]
        dc["dim_customer"]
        dl["dim_location"]
        dv["dim_device"]
        dp["dim_product"]
        dd["dim_date<br/>generated"]
    end
    subgraph mart["glamira_mart (table, contract enforced)"]
        m["mart_sales_order_line<br/>no identifiers"]
    end

    summary --> cs
    summary --> ol
    pn --> sp
    ip --> sl
    cs -- "production hosts" --> ds
    sd --> ds
    cs --> dv
    cs -- "production hosts, earliest event per order_id" --> io
    ds -- "time zone" --> io
    sl -- "place of the IP" --> io
    sl --> dl
    sp --> dp
    io --> dc
    io --> f
    ol --> f
    dp --> f
    ds -- "currency" --> f
    fx -- "rate of the local month" --> f
    f --> m
    dd --> m
    ds --> m
    dl -- "region, city: 'Other' below 100 orders" --> m
    dv -- "'Other' below 100 orders" --> m
    dp --> m
    io -- "customer type, nth order" --> m
```

- **Staging** is source-conformed: one view per source table or record type; it renames, casts, cleans and flags (`host_class`, `is_price_parsed`) but neither joins nor filters.
- **`int_glamira__orders`** is the single place where an order is defined: a `checkout_success` event on a production host, repeated events of an `order_id` reduced to the earliest. It also resolves the shop's local time and the keys of store, customer, device and location, so the pseudonymized IP does not go beyond this table. It is a build step, not part of the star.
- **`fact_sales_order`** is incremental (`insert_overwrite` of whole days, 3-day lookback). After a change of a rule, a threshold or the FX seed it must be rebuilt with `--full-refresh`.

## Mart for dashboards

`mart_sales_order_line` is the only table Looker Studio reads: one row per order line (34,570), 40 columns, with the attributes of the six dimensions joined in. It is built for people who must not see personal data.

```mermaid
flowchart LR
    f["fact_sales_order<br/>+ 6 dimensions"] --> rm1["drop identifiers<br/>no order, customer or line id, no keys"]
    rm1 --> rm2["generalise<br/>region, city, device: 'Other' below 100 orders<br/>time to the hour"]
    rm2 --> rm3["define measures once<br/>counters, outliers excluded"]
    rm3 --> m["mart_sales_order_line<br/>contract enforced"]
    m --> l["Looker Studio"]
```

| What a dashboard needs | Column to use |
|---|---|
| Orders | `SUM(order_count)`: 1 on the first line of each order |
| New customers | `SUM(new_customer_count)`: 1 on the first line of a customer's first order in the data |
| Order lines | `SUM(line_count)` (also for "orders with product X", which `order_count` cannot give) |
| Revenue in EUR | `SUM(revenue_eur)`: quantity outliers count 0; NULL for currencies without an ECB rate (`has_fx_rate`) |
| Units sold | `SUM(units_sold)`: quantity outliers count 0 |
| What was left out | `excluded_outlier_units`, `excluded_outlier_revenue_eur`, flag `is_qty_outlier` |
| Jewellery orders only | filter `order_has_merchandise = true` (869 orders hold only virtual items) |

- **Generalisation:** 32 of 6,472 cities, 62 of 711 regions and 16 of 40 device combinations reach 100 orders and keep their names; the rest show as 'Other'. Time is kept to the hour of day.
- **Contract:** column names and types are fixed (`NUMERIC(18,2)` for money, 33 columns `NOT NULL`); a column added to the SQL without changing the contract stops the build, so the contract is also an allowlist of what may reach dashboards.
- **Privacy test** (`no_personal_identifiers`): no column named like an id, key, email, IP or user agent, and no value shaped like an email or IPv4 address in any text column.
- **Still personal data:** rows are order lines, so a rare product on a given day and hour can point to one order. The table is labelled `personal_data: deidentified` and is meant for private dashboards; a public dashboard needs aggregated tables first.

