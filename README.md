# ShopData ETL Pipeline

A small ETL pipeline that extracts raw customer/order data from `shopdata.db`,
cleans it, and loads it into `analytics.db` for CLV (Customer Lifetime Value)
reporting.

## Project structure

```
.
├── shopdata.db          # source SQLite database (provided)
├── analytics.db         # output of the pipeline (generated)
├── exploration.sql      # Part 1 - data quality exploration queries
├── pipeline.py           # Part 2 - Prefect ETL flow
├── test_pipeline.py      # Part 3 - unit tests for the cleaning logic
├── clv_report.sql        # Part 4 - CLV analytical query
├── requirements.txt
└── README.md
```

## Setup

1. Install Python 3.12+.
2. Create and activate a virtual environment:
   ```bash
   python3 -m venv venv
   source venv/bin/activate   # on Windows: venv\Scripts\activate
   ```
3. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
4. Make sure `shopdata.db` is in the project root (same folder as `pipeline.py`).

## How to run the pipeline

```bash
python pipeline.py
```

This will:
1. Extract data from `vw_raw_customers`, `vw_raw_orders`, and `vw_exchange_rates`.
2. Clean the data (dedupe customers, standardize phone numbers, fill missing
   emails, drop invalid orders, convert amounts to USD).
3. Write the result to `analytics.db` as two tables: `dim_customers` and
   `fct_orders`. If writing to SQLite fails for any reason, it falls back to
   writing `clean_customers.csv` and `clean_orders.csv` instead.

Logs are printed to the console (Prefect logs + standard Python logging),
showing row counts at each step and any errors encountered.

## How to run the tests

```bash
pytest test_pipeline.py -v
```

All tests exercise the transformation functions directly with dummy pandas
DataFrames — no database connection is required, so the business logic is
tested in isolation.

## How to run the exploration / CLV queries

```bash
sqlite3 shopdata.db < exploration.sql
sqlite3 analytics.db < clv_report.sql
```

(Or open the `.sql` files in any SQLite client such as DB Browser for
SQLite and run the queries manually.)

## Data exploration findings (Part 1)

Running `exploration.sql` against `shopdata.db` surfaced the following data
quality issues:

1. **Duplicate customer records.** Some `customer_id`s (e.g. `1` and `2`)
   appear twice in `vw_raw_customers` with different `signup_date` and
   `phone`/`email` values — the older row appears to be a stale copy that
   was later updated. The cleaning rule keeps only the row with the most
   recent `signup_date`.

2. **Inconsistent phone number formats.** Phone numbers are stored in many
   different formats: `+1 (555) 123-4567`, `555-987-6543`, plain digits,
   `"Ext 444"`, and even `"1-800-555-DINO"` (letters mixed into the number).
   Some customers have a `NULL` phone entirely. These are standardized by
   stripping every non-numeric character.

3. **Missing emails.** A few customers have a `NULL` email
   (e.g. `Bob Jones`, `Hannah Abbott`). These are replaced with
   `"unknown@domain.com"` during cleaning.

4. **Invalid / negative order amounts.** Some orders have `total_amount <= 0`
   (e.g. two rows with `status = 'SYSTEM_ERROR'` and negative amounts, and
   one row with `total_amount = 0`). These are filtered out before loading.

5. **Missing / inconsistent currency data.** A couple of orders have a
   `NULL` currency. Per the spec, these are assumed to already be in USD.

6. **Orders with no matching exchange rate.** `vw_exchange_rates` only
   covers a handful of dates (2023-05-01 through 2023-05-05), but orders
   exist on later dates in other currencies (e.g. GBP on `2023-05-08`,
   JPY on `2023-05-10`). For these, no exchange rate can be found, so — per
   the spec — the amount is assumed to already be in USD.

7. **Orphan orders (referential integrity issue).** Two orders reference
   `customer_id = 99`, which does not exist in `vw_raw_customers`. These
   orders are still loaded into `fct_orders` (the assignment does not ask
   for them to be dropped), but this is worth flagging to the BI team since
   they will not join to any customer in `dim_customers`.

8. **A missing `order_date`.** One order has a `NULL` order_date, which
   breaks the currency-to-date join. It is handled the same way as "no
   matching exchange rate" — the amount is assumed to already be USD.

## Design notes / assumptions

- The assignment only specifies filtering orders on `total_amount <= 0`; it
  does not say to filter by `status` (e.g. `CANCELLED`, `PENDING`), so those
  rows are kept in `fct_orders` as-is. This is called out here in case the
  BI team wants a different rule.
- Orphan orders (customer_id 99) are kept in `fct_orders` rather than
  dropped, since the assignment doesn't specify otherwise. `clv_report.sql`
  naturally excludes them since it's built from `dim_customers` outward
  with a `LEFT JOIN`.
- All cleaning logic lives in plain functions (`standardize_phone`,
  `dedupe_customers`, `convert_to_usd`, `filter_valid_orders`, etc.) that
  are wrapped by thin `@task`-decorated functions. This keeps the business
  logic fully testable without needing a live database or a running Prefect
  flow.
