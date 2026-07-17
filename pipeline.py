"""
pipeline.py
-----------
ETL pipeline for ShopData Inc.

Extracts raw customer/order/exchange-rate data from a SQLite database,
cleans it according to the business rules in the assignment, and loads
the result into a new analytics database (analytics.db) as two tables:
dim_customers and fct_orders.

Run directly:
    python pipeline.py
"""

import re
import sqlite3
import logging
from pathlib import Path

import pandas as pd
from prefect import flow, task

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SOURCE_DB = "shopdata.db"
TARGET_DB = "analytics.db"
DEFAULT_MISSING_EMAIL = "unknown@domain.com"


# ---------------------------------------------------------------------------
# EXTRACT
# ---------------------------------------------------------------------------
@task(name="extract_table", retries=2, retry_delay_seconds=5)
def extract_table(db_path: str, view_name: str) -> pd.DataFrame:
    """Read an entire view/table from the SQLite source database into a DataFrame."""
    logger.info("Extracting data from %s (%s)", view_name, db_path)
    try:
        with sqlite3.connect(db_path) as conn:
            df = pd.read_sql_query(f"SELECT * FROM {view_name}", conn)
        logger.info("Extracted %d rows from %s", len(df), view_name)
        return df
    except Exception:
        logger.exception("Failed to extract data from %s", view_name)
        raise


# ---------------------------------------------------------------------------
# TRANSFORM - pure functions (no Prefect / DB dependency, easy to unit test)
# ---------------------------------------------------------------------------
def standardize_phone(phone) -> str | None:
    """Strip every non-numeric character from a phone number.

    '+1 (555) 123-4567' -> '15551234567'
    None / NaN          -> None
    """
    if phone is None or (isinstance(phone, float) and pd.isna(phone)):
        return None
    digits = re.sub(r"\D", "", str(phone))
    return digits if digits else None


def dedupe_customers(df: pd.DataFrame) -> pd.DataFrame:
    """Keep only the most recent record (by signup_date) for each customer_id."""
    df = df.copy()
    df["signup_date"] = pd.to_datetime(df["signup_date"])
    df = df.sort_values("signup_date").drop_duplicates(subset="customer_id", keep="last")
    return df.reset_index(drop=True)


def clean_customers_df(df: pd.DataFrame) -> pd.DataFrame:
    """Apply all customer cleaning rules: dedupe, phone standardization, email fallback."""
    df = dedupe_customers(df)
    df["phone"] = df["phone"].apply(standardize_phone)
    df["email"] = df["email"].apply(
        lambda e: DEFAULT_MISSING_EMAIL if e is None or (isinstance(e, float) and pd.isna(e)) or str(e).strip() == "" else e
    )
    df["signup_date"] = df["signup_date"].dt.strftime("%Y-%m-%d")
    return df


def convert_to_usd(orders: pd.DataFrame, rates: pd.DataFrame) -> pd.DataFrame:
    """Convert total_amount to usd_amount using the exchange rate matching
    (currency, order_date). If currency is missing/null, or no matching rate
    exists for that currency/date, assume the amount is already in USD.
    """
    orders = orders.copy()

    merged = orders.merge(
        rates,
        how="left",
        left_on=["currency", "order_date"],
        right_on=["currency", "date"],
    )

    def compute_usd(row):
        currency = row.get("currency")
        rate = row.get("rate_to_usd")
        if currency is None or (isinstance(currency, float) and pd.isna(currency)):
            return row["total_amount"]
        if currency == "USD":
            return row["total_amount"]
        if pd.isna(rate):
            # No matching exchange rate found -> assume already USD
            return row["total_amount"]
        return row["total_amount"] * rate

    merged["usd_amount"] = merged.apply(compute_usd, axis=1)
    return merged.drop(columns=["date", "rate_to_usd"], errors="ignore")


def filter_valid_orders(df: pd.DataFrame) -> pd.DataFrame:
    """Remove orders with total_amount <= 0 (system errors)."""
    return df[df["total_amount"] > 0].reset_index(drop=True)


def clean_orders_df(orders: pd.DataFrame, rates: pd.DataFrame) -> pd.DataFrame:
    """Apply all order cleaning rules: filter invalid amounts, convert to USD."""
    orders = filter_valid_orders(orders)
    orders = convert_to_usd(orders, rates)
    return orders


# ---------------------------------------------------------------------------
# TRANSFORM - Prefect task wrappers
# ---------------------------------------------------------------------------
@task(name="clean_customers")
def clean_customers(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Cleaning %d raw customer records", len(df))
    try:
        cleaned = clean_customers_df(df)
        logger.info("Customer cleaning complete: %d unique customers", len(cleaned))
        return cleaned
    except Exception:
        logger.exception("Customer cleaning failed")
        raise


@task(name="clean_orders")
def clean_orders(orders: pd.DataFrame, rates: pd.DataFrame) -> pd.DataFrame:
    logger.info("Cleaning %d raw order records", len(orders))
    try:
        cleaned = clean_orders_df(orders, rates)
        logger.info("Order cleaning complete: %d valid orders remain", len(cleaned))
        return cleaned
    except Exception:
        logger.exception("Order cleaning failed")
        raise


# ---------------------------------------------------------------------------
# LOAD
# ---------------------------------------------------------------------------
@task(name="load_to_analytics_db", retries=2, retry_delay_seconds=5)
def load_to_analytics_db(customers: pd.DataFrame, orders: pd.DataFrame, db_path: str = TARGET_DB) -> None:
    """Write cleaned data into analytics.db as dim_customers and fct_orders.
    Falls back to CSV output if the SQLite write fails for any reason.
    """
    try:
        with sqlite3.connect(db_path) as conn:
            customers.to_sql("dim_customers", conn, if_exists="replace", index=False)
            orders.to_sql("fct_orders", conn, if_exists="replace", index=False)
        logger.info("Loaded %d customers and %d orders into %s", len(customers), len(orders), db_path)
    except Exception:
        logger.exception("Failed to write to %s, falling back to CSV output", db_path)
        customers.to_csv("clean_customers.csv", index=False)
        orders.to_csv("clean_orders.csv", index=False)
        logger.info("Fallback CSV files written: clean_customers.csv, clean_orders.csv")


# ---------------------------------------------------------------------------
# FLOW
# ---------------------------------------------------------------------------
@flow(name="shopdata-etl-pipeline")
def etl_flow(source_db: str = SOURCE_DB, target_db: str = TARGET_DB) -> None:
    logger.info("Starting ShopData ETL pipeline")

    raw_customers = extract_table(source_db, "vw_raw_customers")
    raw_orders = extract_table(source_db, "vw_raw_orders")
    exchange_rates = extract_table(source_db, "vw_exchange_rates")

    clean_cust = clean_customers(raw_customers)
    clean_ord = clean_orders(raw_orders, exchange_rates)

    load_to_analytics_db(clean_cust, clean_ord, target_db)

    logger.info("ETL pipeline finished successfully")


if __name__ == "__main__":
    etl_flow()
