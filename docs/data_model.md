# Data model: core layer

The core layer (`glamira_core`, built by dbt) is a **star schema**: one fact table at order-line grain and six dimensions that answer who, what, where, when and how. A separate intermediate table holds the one definition of "an order". The mart layer (one wide table for Looker Studio, without identifiers) is built on top of this star.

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
```

- **Staging** is source-conformed: one view per source table or record type; it renames, casts, cleans and flags (`host_class`, `is_price_parsed`) but neither joins nor filters.
- **`int_glamira__orders`** is the single place where an order is defined: a `checkout_success` event on a production host, repeated events of an `order_id` reduced to the earliest. It also resolves the shop's local time and the keys of store, customer, device and location, so the pseudonymized IP does not go beyond this table. It is a build step, not part of the star.
- **`fact_sales_order`** is incremental (`insert_overwrite` of whole days, 3-day lookback). After a change of a rule, a threshold or the FX seed it must be rebuilt with `--full-refresh`.
