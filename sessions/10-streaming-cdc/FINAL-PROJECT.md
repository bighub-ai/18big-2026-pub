# Final project — add a new data source end-to-end

> Assigned on **2 Dec 2026**, shown in Dagster on **16 Dec 2026**.

You have built the e-shop lakehouse step by step. Now a business team has filed a request and
you deliver it on your own, from a raw file to a Gold data product running in Dagster.

**Pick one ticket:** [ESHOP-101 Product reviews](#eshop-101--product-reviews) or
[ESHOP-102 Product returns](#eshop-102--product-returns). Both have the same
[Definition of Done](#definition-of-done-both-tickets) and the same weight. Each has one harder
part of its own.

The data is generated together with the rest: `uv run eshop datagen` writes
`data/raw/reviews.csv` and `data/raw/returns.csv`. You only need the one for your ticket.

---

## ESHOP-101 — Product reviews

**Requested by:** Category management · **Data owner:** marketing · **Priority:** P2

### Why we need it

Customers rate the products they bought, but nobody looks at the ratings together with sales. We
keep promoting some best-sellers that customers hate, and those are the products that bring
returns and lose customers. We want to see, per product, how it sells *and* how it is rated, and
which products are at risk.

### Source

`data/raw/reviews.csv`, a daily export from the web shop's review widget (CSV, full export).

| column | meaning |
|---|---|
| `review_id` | id of the review |
| `order_id` | the order the review belongs to |
| `product_id` | the reviewed product |
| `customer_id` | who wrote it |
| `rating` | 1–5 stars |
| `review_text` | free text |
| `review_ts` | when it was written (`YYYY-MM-DD HH:MM:SS`) |

Known problems, reported by the web team:

- the export sometimes contains the same review twice;
- an old version of the widget used a different scale, so some ratings are not 1–5;
- some reviews belong to a product that was not in that order (the customer picked the wrong item);
- some timestamps are wrong: the review was written before the order;
- **customers sometimes put their e-mail or phone number into the text.**

### Silver `reviews`

1. Remove duplicates (one row per `review_id`) and parse `review_ts` as a timestamp.
2. **The harder part — PII in free text.** Replace every e-mail address (`jane.doe@example.org`)
   and phone number (`+420 601 234 567`) in `review_text` with `[redacted]`, and keep the rest of
   the text. Think about why hashing the whole column (`mask_pii` from session 8) is not the right
   tool here.
3. Send rows that break a rule to quarantine. Write the rule's name into a `_reason` column, so you
   can say in the demo how many rows each rule caught.

   | rule | a valid review… | you need |
   |---|---|---|
   | `rating_out_of_range` | has `rating` between 1 and 5 | – |
   | `product_not_in_order` | reviews a product that is in that order | Silver `order_items` |
   | `review_before_order` | was written at or after the order time | Silver `orders` (`order_ts`) |

   And one question to decide on your own: what happens to a review whose order is **not in Silver
   `orders`** at all? Explain your choice in the demo.

### dbt

- **`stg_reviews`**: the Silver columns, one row per review.
- **Tests** in `schema.yml`: `review_id` unique and not null; `rating` only 1–5
  (`accepted_values`); `product_id` exists in `stg_products` (`relationships`).
- **One more test of your own:** no `@` (and no phone number) is left in `review_text`. A singular
  test in `dbt/eshop_dbt/tests/` is a `select` that returns the offending rows.
- **Gold `product_rating`**, written to `product_rating.parquet` like `product_performance`.
  **One row per product, all products** (also those without any review):

  | column | definition |
  |---|---|
  | `product_id`, `product_name`, `category` | from `stg_products` |
  | `review_count` | number of reviews of the product (0 when none) |
  | `avg_rating` | average rating, rounded to 2 decimals (empty when no reviews) |
  | `negative_share_pct` | % of the product's reviews with 1 or 2 stars, rounded to 1 decimal |
  | `revenue` | sum of `line_amount` of all its order lines (`stg_order_items`), as in `product_performance` |
  | `revenue_rank` | 1 = the highest revenue (`rank()` over all products) |
  | `at_risk` | `true` when `avg_rating` < 3 **and** `review_count` ≥ 5, otherwise `false` |

### Contract `contracts/reviews.yml`

Owner `marketing`. List the **Bronze** columns with their types (`review_ts` is still a string in
Bronze). Mark `review_text` as `pii: true`: even after redaction it is free text a customer wrote.

### The question you answer in the demo

*Which products are among the top 20 by revenue and at the same time at risk?*

---

## ESHOP-102 — Product returns

**Requested by:** Finance · **Data owner:** finance · **Priority:** P1

### Why we need it

Our revenue reports count every shipped order as revenue, but about 7 % of that money goes back
to customers as refunds. Finance needs **net revenue** (revenue minus refunds), and category
managers want to know what is returned, how often, and why. "Fashion comes back because of the
wrong size" calls for a size chart. "Electronics arrives damaged" calls for a talk with the
warehouse.

### Source

`data/raw/returns.csv`, a daily export from the returns portal (CSV, full export).

| column | meaning |
|---|---|
| `return_id` | id of the return |
| `order_id` | the original order |
| `product_id` | the returned product |
| `qty` | pieces returned |
| `reason` | `DAMAGED`, `WRONG_SIZE`, `NOT_AS_DESCRIBED`, `CHANGED_MIND` |
| `refund_amount` | CZK refunded (a 99 CZK fee is kept when the customer changed their mind) |
| `return_ts` | when the return was received (`YYYY-MM-DD HH:MM:SS`) |

Known problems, reported by the portal team:

- sometimes more pieces are returned than the customer bought;
- refund typos: a refund higher than what the customer paid for those items;
- some timestamps are wrong: the return was received before the order;
- the portal accepts returns of cancelled orders, which were never shipped or paid.

### Silver `returns`

1. Remove duplicates (one row per `return_id`) and parse `return_ts` as a timestamp.
2. **The harder part — validation across tables.** Every rule below needs the order or its items.
   Careful: **the same product can appear on more than one line of one order**, so first add up
   what was bought per (`order_id`, `product_id`): pieces = `sum(qty)`, paid = `sum(qty * unit_price)`.
3. Send rows that break a rule to quarantine. Write the rule's name into a `_reason` column, so you
   can say in the demo how many rows each rule caught.

   | rule | a valid return… | you need |
   |---|---|---|
   | `order_not_shipped` | belongs to an order with status `SHIPPED` | Silver `orders` |
   | `more_than_bought` | returns at most the pieces bought of that product in that order | Silver `order_items` |
   | `refund_over_paid` | refunds at most what was paid for that product in that order | Silver `order_items` |
   | `return_before_order` | was received at or after the order time | Silver `orders` (`order_ts`) |

   And one question to decide on your own: what happens to a return whose order is **not in Silver
   `orders`** at all? Explain your choice in the demo.

### dbt

- **`stg_returns`**: the Silver columns, one row per return.
- **Tests** in `schema.yml`: `return_id` unique and not null; `reason` only the four values
  (`accepted_values`); `order_id` exists in `stg_orders` (`relationships`).
- **Gold `product_returns`**, written to `product_returns.parquet` like `product_performance`.
  **One row per product, all products** (also those never sold or returned):

  | column | definition |
  |---|---|
  | `product_id`, `product_name`, `category` | from `stg_products` |
  | `units_sold` | `sum(qty)` of its order lines in **SHIPPED** orders (0 when none) |
  | `units_returned` | `sum(qty)` of its returns (0 when none) |
  | `return_rate_pct` | 100 × `units_returned` / `units_sold`, rounded to 1 decimal (empty when nothing sold) |
  | `gross_revenue` | `sum(line_amount)` of its order lines in **SHIPPED** orders (a cancelled order brought no money) |
  | `refunds` | `sum(refund_amount)` of its returns (0 when none) |
  | `net_revenue` | `gross_revenue` − `refunds` |
  | `top_reason` | the product's most frequent return reason (on a tie, the alphabetically first one; empty when no returns) |

  Money columns rounded to 2 decimals.

### Contract `contracts/returns.yml`

Owner `finance`. List the **Bronze** columns with their types (`return_ts` is still a string in
Bronze). Classify `refund_amount` as `confidential`.

### The question you answer in the demo

*What is the net revenue compared to the gross one, which category is returned the most, and why?*

---

## Definition of Done (both tickets)

Use what you built in sessions 2–9: every step has a pattern you already know. `<table>` is
`reviews` or `returns`.

| # | Layer | Where | Done when |
|---|---|---|---|
| 1 | **Bronze** | `src/eshop/ingestion/sources.yml` | a new source (csv, full load); it lands in `data/lake/bronze/<table>/` |
| 2 | **Silver** | `src/eshop/silver/build_silver.py`, `src/eshop/quality/contracts.py`, `src/eshop/dbt_runner.py` | a new section like the one for customers: the cleaning and the quarantine rules from your ticket (rows in `data/quarantine/<table>.parquet`), a Pandera model guarding the valid rows, `results["<table>"]` filled in, and the table added to `SILVER_TABLES` (that is what creates the `silver/<table>` asset in Dagster) |
| 3 | **dbt** | `dbt/eshop_dbt/models/staging/` (`_sources.yml`, `stg_<table>.sql`, `schema.yml`), `models/gold/` | the source, the staging model, the tests and the Gold mart from your ticket; `uv run eshop dbt-build` passes |
| 4 | **Contract** | `contracts/<table>.yml` | owner, classification, the Bronze columns and the PII flags. **No Python needed:** Dagster creates the blocking check `<table>_contract` from every file in `contracts/` |
| 5 | **Dagster** | – | `silver/<table>`, `stg_<table>` and your mart appear in the lineage, `<table>_contract` is there, **Materialize all** is green |
| 6 | **Demo** | – | see below |

Two quick self-checks before the demo:

- break your contract on purpose (rename a column in the YAML): `<table>_contract` fails and
  nothing after `bronze` runs. Then put it back;
- `data/quarantine/<table>.parquet` has rows for every rule from your ticket.

### Demo on 16 Dec (5 minutes, in Dagster)

1. **Lineage:** your source from `raw_data` all the way to your Gold mart.
2. **A green run** of *Materialize all*, with your contract check passed.
3. **Silver metadata:** row count and how many rows went to quarantine, and for which rule.
4. **The Gold mart:** its preview, and your answer to the ticket's question.
5. **One thing that surprised you** in the data, or one thing you would do next.

### Bonus (not required)

- A Streamlit page for your mart in `app/`.
- Incremental load instead of full (which column can be the watermark, and why?).
- Add your table to the masking or the access rules from session 8.
