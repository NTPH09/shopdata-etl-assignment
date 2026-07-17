"""
test_pipeline.py
-----------------
Unit tests for the data transformation logic in pipeline.py.

All tests use dummy pandas DataFrames / plain Python values -- none of
them touch a real SQLite database, so the business logic is verified
in isolation, as required by the assignment.

Run with:
    pytest test_pipeline.py -v
"""

import pandas as pd
import pytest

from pipeline import (
    standardize_phone,
    dedupe_customers,
    clean_customers_df,
    convert_to_usd,
    filter_valid_orders,
    clean_orders_df,
    DEFAULT_MISSING_EMAIL,
)


# ---------------------------------------------------------------------------
# standardize_phone
# ---------------------------------------------------------------------------
class TestStandardizePhone:
    def test_removes_symbols_and_spaces(self):
        assert standardize_phone("+1 (555) 123-4567") == "15551234567"

    def test_removes_letters(self):
        assert standardize_phone("1-800-555-DINO") == "1800555"
        assert standardize_phone("Ext 444") == "444"

    def test_already_clean_number_unchanged(self):
        assert standardize_phone("1234567890") == "1234567890"

    def test_none_returns_none(self):
        assert standardize_phone(None) is None

    def test_nan_returns_none(self):
        assert standardize_phone(float("nan")) is None

    def test_empty_after_stripping_returns_none(self):
        assert standardize_phone("Ext") is None


# ---------------------------------------------------------------------------
# dedupe_customers / clean_customers_df
# ---------------------------------------------------------------------------
class TestCleanCustomers:
    def _sample_df(self):
        return pd.DataFrame(
            [
                {"customer_id": 1, "full_name": "Alice", "email": "old@example.com",
                 "phone": "555-000-0000", "signup_date": "2023-01-15"},
                {"customer_id": 1, "full_name": "Alice", "email": "new@example.com",
                 "phone": "5550001111", "signup_date": "2023-06-01"},
                {"customer_id": 2, "full_name": "Bob", "email": None,
                 "phone": "555-222-3333", "signup_date": "2023-02-20"},
            ]
        )

    def test_dedupe_keeps_most_recent_signup_date(self):
        result = dedupe_customers(self._sample_df())
        alice = result[result["customer_id"] == 1].iloc[0]
        assert alice["email"] == "new@example.com"
        assert len(result) == 2  # one row per customer_id

    def test_clean_customers_standardizes_phone_and_fills_email(self):
        result = clean_customers_df(self._sample_df())
        bob = result[result["customer_id"] == 2].iloc[0]
        assert bob["email"] == DEFAULT_MISSING_EMAIL
        alice = result[result["customer_id"] == 1].iloc[0]
        assert alice["phone"] == "5550001111"


# ---------------------------------------------------------------------------
# filter_valid_orders
# ---------------------------------------------------------------------------
class TestFilterValidOrders:
    def test_filters_out_zero_and_negative_amounts(self):
        df = pd.DataFrame(
            [
                {"order_id": 1, "total_amount": 100.0},
                {"order_id": 2, "total_amount": -50.0},
                {"order_id": 3, "total_amount": 0.0},
                {"order_id": 4, "total_amount": 25.5},
            ]
        )
        result = filter_valid_orders(df)
        assert set(result["order_id"]) == {1, 4}
        assert len(result) == 2


# ---------------------------------------------------------------------------
# convert_to_usd
# ---------------------------------------------------------------------------
class TestConvertToUsd:
    def _rates(self):
        return pd.DataFrame(
            [
                {"currency": "EUR", "rate_to_usd": 1.1, "date": "2023-05-01"},
                {"currency": "GBP", "rate_to_usd": 1.25, "date": "2023-05-01"},
            ]
        )

    def test_converts_using_matching_rate(self):
        orders = pd.DataFrame(
            [{"order_id": 1, "customer_id": 1, "order_date": "2023-05-01",
              "total_amount": 100.0, "currency": "EUR"}]
        )
        result = convert_to_usd(orders, self._rates())
        assert result.loc[0, "usd_amount"] == pytest.approx(110.0)

    def test_usd_currency_passes_through_unchanged(self):
        orders = pd.DataFrame(
            [{"order_id": 2, "customer_id": 1, "order_date": "2023-05-01",
              "total_amount": 50.0, "currency": "USD"}]
        )
        result = convert_to_usd(orders, self._rates())
        assert result.loc[0, "usd_amount"] == 50.0

    def test_missing_currency_assumed_usd(self):
        orders = pd.DataFrame(
            [{"order_id": 3, "customer_id": 1, "order_date": "2023-05-01",
              "total_amount": 75.0, "currency": None}]
        )
        result = convert_to_usd(orders, self._rates())
        assert result.loc[0, "usd_amount"] == 75.0

    def test_no_matching_rate_assumed_usd(self):
        # currency exists but no rate exists for this specific date
        orders = pd.DataFrame(
            [{"order_id": 4, "customer_id": 1, "order_date": "2099-01-01",
              "total_amount": 40.0, "currency": "GBP"}]
        )
        result = convert_to_usd(orders, self._rates())
        assert result.loc[0, "usd_amount"] == 40.0


# ---------------------------------------------------------------------------
# clean_orders_df (integration of filter + convert)
# ---------------------------------------------------------------------------
class TestCleanOrdersDf:
    def test_filters_then_converts(self):
        orders = pd.DataFrame(
            [
                {"order_id": 1, "customer_id": 1, "order_date": "2023-05-01",
                 "total_amount": 100.0, "currency": "EUR", "status": "COMPLETED"},
                {"order_id": 2, "customer_id": 1, "order_date": "2023-05-01",
                 "total_amount": -20.0, "currency": "USD", "status": "SYSTEM_ERROR"},
            ]
        )
        rates = pd.DataFrame(
            [{"currency": "EUR", "rate_to_usd": 1.1, "date": "2023-05-01"}]
        )
        result = clean_orders_df(orders, rates)
        assert len(result) == 1
        assert result.loc[0, "usd_amount"] == pytest.approx(110.0)
