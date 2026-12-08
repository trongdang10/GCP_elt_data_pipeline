# User guide: Glamira sales overview dashboard

For people who read the dashboard. How to run the pipeline is in the [README](../README.md); how the tables are built is in [data_model.md](data_model.md).

A PDF copy of the dashboard is in [Glamira_Sales_Dashboard.pdf](Glamira_Sales_Dashboard.pdf).

## What it shows

One page, "GLAMIRA SALES OVERVIEW", with the online orders of the Glamira jewellery shops from **31 March to 4 June 2020** (shop local dates). The date control at the top filters every chart.

| Part of the page | What it answers |
|---|---|
| Six KPI tiles: Revenue EUR, Orders, AOV EUR, Units per order, Daily avg revenue, Daily avg units | How much was sold, and how large an average order and an average day were |
| Orders by product type (bar chart) | Which kinds of jewellery are ordered most (read the limitation below) |
| Map: revenue by customer country | Where customers are |
| Shop country list with daily average revenue | Which shops sell most per day; tick or untick countries to filter the page |
| Orders by day, Revenue EUR by day (line charts) | How sales moved over time |

All numbers come from one table, `glamira_mart.mart_sales_order_line` (one row per order line, no personal identifiers). The data is a one-time snapshot: it is not refreshed.

## Metric definitions

Every metric is defined once in the dashboard's data source; report editors cannot change them.

| Metric | Definition | Whole period |
|---|---|---|
| **Orders** | Number of orders. One order is one order id on a production shop, counted once even when the checkout was sent several times; orders from test and development sites are left out. | 25,721 |
| **Revenue EUR** | Sum of the order-line amounts (unit price × quantity) converted to euro at the ECB monthly average rate of the order's month. Leaves out the 15 lines with a quantity above 10 and the orders in currencies without an ECB rate (see limitations). | 13.41 M€ |
| **AOV EUR** (average order value) | Revenue EUR divided by the orders that have a euro amount (25,345 of 25,721). | 529.08 € |
| **Units per order** | Items sold divided by orders. Free gifts count as items; the 15 quantity outliers do not. | 1.35 |
| **Daily avg revenue** | Revenue EUR divided by the number of days with orders in the selected period (66 days for the whole period). | 203.18k € |
| **Daily avg units** | Items sold divided by the number of days with orders. | 527.05 |

Other terms:

- **Shop country:** the country of the shop's web domain (for example `glamira.de` is Germany). `glamira.com` is treated as the United States shop.
- **Customer country:** the country of the customer's IP address, from an IP2Location database of November 2016. It is the location of the connection, not the delivery address, and is "Unknown" for 219 orders.
- **Dates and hours:** in the shop's local time zone, not UTC, so an order at 23:30 UTC on a German shop falls on the next day.
- **New customer:** a customer whose first order in this data is the order shown. The data starts on 1 April 2020 (UTC; still 31 March in the local time of American shops), so anyone who had bought before counts as new.
- **Registered / guest:** whether the order was placed while logged in. A guest is recognised by device, so a guest on two devices counts as two customers.
- **"Other":** a region, city or device combination with fewer than 100 orders in the whole period is shown as "Other", so that no small group points to a few people. "Other" is not one place: in the city column it joins thousands of small cities from every country.

## Known limitations

Read these before quoting a number.

1. **Quantity outliers are left out.** 15 order lines have a quantity above 10 (one line above 100). Counted at face value they would add 4.63 M€, about a quarter of all revenue, and the quantities are implausible for jewellery. They are kept in the data, flagged, and left out of Revenue EUR and units.
2. **376 orders (1.5%) have no euro amount.** Their shops use 12 currencies for which the ECB publishes no rate (for example the Chilean peso). They are counted in Orders but not in Revenue EUR; this is why AOV divides by 25,345 orders.
3. **Revenue peaks on three days in May** come from 5 order lines with a unit price above 50,000 €. They are not proven errors, so they are kept; a data test reports them on every build.
4. **Orders by product type counts each order once**, under the product type of its first order line. An order with a ring and a pendant shows only as a ring, so the bars add up to the number of orders and under-count mixed orders. Compare product types by revenue or units instead when the exact split matters.
5. **The map colours countries with very few orders.** 55 of the 87 customer countries have fewer than 100 orders. Do not read a small country's value as typical.
6. **"Other" is decided over the whole period.** A city with 150 orders keeps its name, but with a one-day filter it may show only 1 or 2 orders. Narrow filters can still produce small groups.
7. **Daily averages per shop country are not comparable** between large and small shops: each shop country is divided by its own number of days with orders.
8. **All orders are included.** 869 orders (3.4%) contain only virtual items such as shipping or fees and no jewellery; they lower AOV slightly.
9. **The footer mentions "page 5"**, which does not exist; the dashboard has one page.

## Questions this dashboard cannot answer

- How many different customers bought in a period (the table holds no customer identifier on purpose).
- How many orders contained a given product (use order lines or units for that).
- Anything after 4 June 2020, or about visitors who did not buy.
- Exact cities or regions for small places, which are shown as "Other".

## Access

The dashboard is private. It reads BigQuery with **the viewer's own Google account** (viewer's credentials), so a viewer needs read access to the dataset `glamira_mart` and permission to run BigQuery jobs in the project; without them the charts show an access error instead of data. Ask the project owner for access. When the project ends its Google Cloud resources are switched off; from then on only the PDF copy remains.
