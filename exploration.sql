-- ============================================================
-- exploration.sql
-- Purpose: Discover data quality issues in vw_raw_customers and
--          vw_raw_orders before building the ETL pipeline.
-- ============================================================

-- 1. Duplicate customer records (same customer_id appears more than once)
--    e.g. customer_id 1 and 2 each have two rows with different signup_date
SELECT customer_id, COUNT(*) AS record_count
FROM vw_raw_customers
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- 2. Customers with missing / null email
SELECT customer_id, full_name, email
FROM vw_raw_customers
WHERE email IS NULL OR TRIM(email) = '';

-- 3. Customers with missing phone, or phone in inconsistent formats
--    (mixes of +1 (555) 123-4567, 555-987-6543, plain digits, "Ext 444",
--     "1-800-555-DINO", NULL, etc.)
SELECT customer_id, full_name, phone
FROM vw_raw_customers
WHERE phone IS NULL
   OR phone NOT GLOB '[0-9]*'          -- doesn't start with a digit
   OR phone LIKE '%[A-Za-z]%' ESCAPE '\'; -- contains letters

-- 4. Orders with total_amount <= 0 (system errors that should be filtered)
SELECT order_id, customer_id, total_amount, status
FROM vw_raw_orders
WHERE total_amount <= 0;

-- 5. Orders with missing / null currency (should default to USD)
SELECT order_id, customer_id, total_amount, currency
FROM vw_raw_orders
WHERE currency IS NULL OR TRIM(currency) = '';

-- 6. Orders with missing order_date (breaks the exchange-rate join)
SELECT order_id, customer_id, order_date, total_amount
FROM vw_raw_orders
WHERE order_date IS NULL OR TRIM(order_date) = '';

-- 7. Orphan orders: orders referencing a customer_id that does not
--    exist in vw_raw_customers (referential integrity issue)
SELECT o.order_id, o.customer_id
FROM vw_raw_orders o
LEFT JOIN vw_raw_customers c ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;

-- 8. Orders whose (currency, order_date) combination has no matching
--    row in vw_exchange_rates -- these cannot be converted to USD
--    unless we fall back to "assume already USD"
SELECT o.order_id, o.currency, o.order_date
FROM vw_raw_orders o
WHERE o.currency IS NOT NULL
  AND o.currency <> 'USD'
  AND NOT EXISTS (
      SELECT 1 FROM vw_exchange_rates r
      WHERE r.currency = o.currency AND r.date = o.order_date
  );

-- 9. Non-COMPLETED orders still present in the raw data
--    (CANCELLED, PENDING, SYSTEM_ERROR) -- worth flagging for BI,
--    even though the cleaning spec only asks us to filter on amount
SELECT status, COUNT(*) AS order_count
FROM vw_raw_orders
GROUP BY status;
