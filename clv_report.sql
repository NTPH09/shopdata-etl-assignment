-- ============================================================
-- clv_report.sql
-- Purpose: Calculate Customer Lifetime Value (CLV) using the
--          cleaned dim_customers / fct_orders tables in analytics.db
-- ============================================================

SELECT
    c.customer_id,
    c.full_name,
    COUNT(o.order_id)                          AS total_orders_placed,
    COALESCE(SUM(o.usd_amount), 0)             AS lifetime_value_usd,
    strftime('%Y-%m', c.signup_date)           AS customer_cohort
FROM dim_customers c
LEFT JOIN fct_orders o
    ON o.customer_id = c.customer_id
GROUP BY c.customer_id, c.full_name, customer_cohort
ORDER BY lifetime_value_usd DESC;
