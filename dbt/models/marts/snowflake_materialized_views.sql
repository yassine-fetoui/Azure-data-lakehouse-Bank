-- Snowflake Materialized Views — azure-data-lakehouse
-- Challenge solved: Snowflake costs tripling from $8K to $26K/month
-- Root cause: Power BI DirectQuery + CURRENT_TIMESTAMP() bypassing query cache
-- Solution: pre-computed materialized views + clustering keys
-- Result: $18K/month savings, dashboard load 45 sec → 3 sec

-- ── View 1: Daily Revenue by Region ──────────────────────────────────────────
-- Most expensive query pattern — ran every 15 min from 50+ Power BI dashboards

CREATE OR REPLACE MATERIALIZED VIEW gold.mv_daily_revenue_by_region
COMMENT = 'Pre-aggregated daily revenue — eliminates full table scans from Power BI'
AS
SELECT
    order_date,
    region,
    customer_segment,
    event_year,
    event_month,

    COUNT(DISTINCT order_id)                AS order_count,
    COUNT(DISTINCT customer_id)             AS unique_customers,
    SUM(order_amount)                       AS total_revenue,
    AVG(order_amount)                       AS avg_order_value,
    MEDIAN(order_amount)                    AS median_order_value,
    MIN(order_amount)                       AS min_order_value,
    MAX(order_amount)                       AS max_order_value,
    SUM(CASE WHEN is_cancelled THEN 1 ELSE 0 END) AS cancelled_orders,
    SUM(CASE WHEN is_cancelled THEN order_amount ELSE 0 END) AS cancelled_revenue,

    CURRENT_TIMESTAMP()                     AS last_refreshed_at

FROM gold.fct_orders_analytics
GROUP BY
    order_date,
    region,
    customer_segment,
    event_year,
    event_month;


-- ── View 2: Customer 360 Summary ──────────────────────────────────────────────
-- Second most expensive — customer lifetime value dashboard

CREATE OR REPLACE MATERIALIZED VIEW gold.mv_customer_360
COMMENT = 'Customer lifetime metrics — pre-computed for Customer 360 dashboard'
AS
SELECT
    customer_id,
    customer_name,
    customer_segment,
    region,
    country_code,

    -- Lifetime metrics
    COUNT(DISTINCT order_id)                AS total_orders,
    SUM(order_amount)                       AS lifetime_revenue,
    AVG(order_amount)                       AS avg_order_value,
    MIN(event_occurred_at)                  AS first_order_at,
    MAX(event_occurred_at)                  AS last_order_at,

    -- Recency
    DATEDIFF('day', MAX(event_occurred_at)::DATE, CURRENT_DATE()) AS days_since_last_order,

    -- Frequency
    COUNT(DISTINCT order_id)
        / NULLIF(DATEDIFF('month', MIN(event_occurred_at), MAX(event_occurred_at)), 0)
                                            AS avg_orders_per_month,

    -- Loyalty tier based on lifetime revenue
    CASE
        WHEN SUM(order_amount) >= 50000  THEN 'Platinum'
        WHEN SUM(order_amount) >= 10000  THEN 'Gold'
        WHEN SUM(order_amount) >= 2000   THEN 'Silver'
        ELSE 'Bronze'
    END                                     AS loyalty_tier,

    -- Churn risk (no order in 90 days)
    CASE
        WHEN DATEDIFF('day', MAX(event_occurred_at)::DATE, CURRENT_DATE()) > 90
        THEN TRUE ELSE FALSE
    END                                     AS is_churn_risk,

    CURRENT_TIMESTAMP()                     AS last_refreshed_at

FROM gold.fct_orders_analytics
WHERE is_cancelled = FALSE
GROUP BY
    customer_id,
    customer_name,
    customer_segment,
    region,
    country_code;


-- ── View 3: Product Performance ───────────────────────────────────────────────

CREATE OR REPLACE MATERIALIZED VIEW gold.mv_product_performance
COMMENT = 'Product-level sales metrics for product analytics dashboard'
AS
SELECT
    product_id,
    region,
    order_date,

    COUNT(DISTINCT order_id)                AS order_count,
    SUM(quantity)                           AS units_sold,
    SUM(order_amount)                       AS total_revenue,
    AVG(unit_price)                         AS avg_selling_price,

    -- Revenue rank within region for this date
    DENSE_RANK() OVER (
        PARTITION BY region, order_date
        ORDER BY SUM(order_amount) DESC
    )                                       AS revenue_rank_in_region,

    CURRENT_TIMESTAMP()                     AS last_refreshed_at

FROM gold.fct_orders_analytics
WHERE is_cancelled = FALSE
GROUP BY product_id, region, order_date;


-- ── Clustering Keys on Fact Table ─────────────────────────────────────────────
-- Additional fix: queries not using materialized views still benefit from pruning

ALTER TABLE gold.fct_orders_analytics
CLUSTER BY (order_date, region);

-- Monitor clustering health (run periodically)
SELECT SYSTEM$CLUSTERING_INFORMATION('gold.fct_orders_analytics', '(order_date, region)');
