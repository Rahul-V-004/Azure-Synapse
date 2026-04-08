-- ============================================
-- Sample Analytics Queries
-- ============================================
-- Run these in Synapse Studio → Develop → SQL script
-- against the "Built-in" serverless SQL pool.
-- Make sure you've created the views first (create_views.sql).
-- ============================================

USE ecommerce_analytics;
GO

-- Top 5 products by revenue
SELECT TOP 5
    product_name, category, price_tier,
    COUNT(*) AS orders,
    CAST(SUM(total_amount) AS DECIMAL(12,2)) AS revenue
FROM enriched_orders
WHERE order_status = 'completed'
GROUP BY product_name, category, price_tier
ORDER BY revenue DESC;

-- Revenue by day of week
SELECT
    day_name,
    COUNT(*) AS orders,
    CAST(SUM(total_amount) AS DECIMAL(12,2)) AS revenue,
    CAST(AVG(total_amount) AS DECIMAL(12,2)) AS avg_order_value
FROM enriched_orders
WHERE order_status = 'completed'
GROUP BY day_name
ORDER BY revenue DESC;

-- Category return rates
SELECT
    category,
    COUNT(*) AS total_orders,
    SUM(CASE WHEN order_status = 'returned' THEN 1 ELSE 0 END) AS returns,
    CAST(100.0 * SUM(CASE WHEN order_status = 'returned' THEN 1 ELSE 0 END)
         / COUNT(*) AS DECIMAL(5,1)) AS return_rate_pct
FROM enriched_orders
GROUP BY category
ORDER BY return_rate_pct DESC;

-- Daily revenue trend
SELECT
    order_date,
    SUM(total_orders) AS orders,
    CAST(SUM(total_revenue) AS DECIMAL(14,2)) AS revenue
FROM daily_summary
GROUP BY order_date
ORDER BY order_date;

-- Discount impact on revenue
SELECT
    has_discount,
    COUNT(*) AS orders,
    CAST(AVG(total_amount) AS DECIMAL(12,2)) AS avg_order_value,
    CAST(SUM(total_amount) AS DECIMAL(14,2)) AS total_revenue
FROM enriched_orders
WHERE order_status = 'completed'
GROUP BY has_discount;

-- Price tier breakdown
SELECT
    price_tier,
    COUNT(*) AS orders,
    CAST(SUM(total_amount) AS DECIMAL(14,2)) AS revenue,
    CAST(AVG(total_amount) AS DECIMAL(12,2)) AS avg_order_value
FROM enriched_orders
WHERE order_status = 'completed'
GROUP BY price_tier
ORDER BY revenue DESC;

-- Top categories by profit estimate
SELECT
    category,
    total_orders,
    total_revenue,
    CAST(total_revenue * 0.30 AS DECIMAL(14,2)) AS estimated_profit,
    unique_customers,
    unique_products
FROM category_summary
ORDER BY total_revenue DESC;

-- Top 10 rated products with revenue
SELECT TOP 10
    product_name,
    category,
    brand,
    rating_tier,
    api_rating,
    times_ordered,
    total_revenue
FROM product_summary
ORDER BY api_rating DESC, total_revenue DESC;
