-- Revenue = net_revenue (after discount). Amounts are in INR.

-- 1. KPI overview
SELECT COUNT(*) AS order_lines,
       COUNT(DISTINCT order_id) AS orders,
       COUNT(DISTINCT customer_id) AS customers,
       SUM(quantity) AS units,
       ROUND(SUM(gross_sales), 2) AS gross_sales,
       ROUND(SUM(discount_amount), 2) AS discounts,
       ROUND(SUM(net_revenue), 2) AS net_revenue,
       ROUND(SUM(net_revenue) / COUNT(DISTINCT order_id), 2) AS avg_order_value
FROM fact_sales;

-- 2. Monthly revenue trend with month-on-month change (window: LAG)
WITH monthly AS (
    SELECT substr(order_date, 1, 7) AS sales_month, SUM(net_revenue) AS revenue
    FROM fact_sales GROUP BY sales_month
)
SELECT sales_month,
       ROUND(revenue, 2) AS revenue,
       ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY sales_month))
             / LAG(revenue) OVER (ORDER BY sales_month), 1) AS mom_change_pct
FROM monthly ORDER BY sales_month;

-- 3. Top 5 products by net revenue
SELECT product_id, MAX(product_name) AS product_name, SUM(quantity) AS units,
       ROUND(SUM(net_revenue), 2) AS revenue
FROM fact_sales GROUP BY product_id
ORDER BY revenue DESC LIMIT 5;

-- 4. Revenue by category with share of total (window: SUM OVER)
SELECT category, ROUND(SUM(net_revenue), 2) AS revenue,
       ROUND(100.0 * SUM(net_revenue) / SUM(SUM(net_revenue)) OVER (), 1) AS share_pct
FROM fact_sales GROUP BY category ORDER BY revenue DESC;

-- 5. Regional performance
SELECT region, COUNT(DISTINCT order_id) AS orders,
       COUNT(DISTINCT customer_id) AS customers,
       ROUND(SUM(net_revenue), 2) AS revenue
FROM fact_sales GROUP BY region ORDER BY revenue DESC;

-- 6. Best category in each region (window: RANK)
WITH ranked AS (
    SELECT region, category, SUM(net_revenue) AS revenue,
           RANK() OVER (PARTITION BY region ORDER BY SUM(net_revenue) DESC) AS rnk
    FROM fact_sales GROUP BY region, category
)
SELECT region, category, ROUND(revenue, 2) AS revenue
FROM ranked WHERE rnk = 1 ORDER BY revenue DESC;

-- 7. Customer lifetime value to date (historical, not a forecast), top 10
SELECT customer_id, COUNT(DISTINCT order_id) AS orders,
       MIN(order_date) AS first_order, MAX(order_date) AS last_order,
       ROUND(SUM(net_revenue), 2) AS lifetime_revenue
FROM fact_sales GROUP BY customer_id
ORDER BY lifetime_revenue DESC LIMIT 10;

-- 8. Repeat vs one-time customers (join back to the sales lines)
WITH customer_orders AS (
    SELECT customer_id, COUNT(DISTINCT order_id) AS orders
    FROM fact_sales GROUP BY customer_id
)
SELECT CASE WHEN c.orders > 1 THEN 'Repeat' ELSE 'One-time' END AS customer_type,
       COUNT(DISTINCT f.customer_id) AS customers,
       ROUND(SUM(f.net_revenue), 2) AS revenue
FROM fact_sales AS f
JOIN customer_orders AS c ON c.customer_id = f.customer_id
GROUP BY customer_type;

-- 9. Sales channel performance
SELECT sales_channel, COUNT(DISTINCT order_id) AS orders,
       ROUND(SUM(net_revenue), 2) AS revenue,
       ROUND(SUM(net_revenue) / COUNT(DISTINCT order_id), 2) AS avg_order_value
FROM fact_sales GROUP BY sales_channel ORDER BY revenue DESC;

-- 10. Discount impact (descriptive only: it does not show discounts CAUSE sales)
SELECT CASE WHEN discount_pct = 0 THEN '0 none'
            WHEN discount_pct <= 10 THEN '1 up to 10%'
            WHEN discount_pct <= 20 THEN '2 over 10 to 20%'
            ELSE '3 over 20%' END AS discount_band,
       COUNT(*) AS order_lines,
       ROUND(AVG(quantity), 2) AS avg_units_per_line,
       ROUND(SUM(discount_amount), 2) AS discount_given,
       ROUND(SUM(net_revenue), 2) AS revenue
FROM fact_sales GROUP BY discount_band ORDER BY discount_band;

-- 11. Rejection reasons for the current quarantine (one row can break several rules)
WITH RECURSIVE split(reason, rest) AS (
    SELECT '', rejection_reason || ';' FROM rejected_records
    UNION ALL
    SELECT substr(rest, 1, instr(rest, ';') - 1), substr(rest, instr(rest, ';') + 1)
    FROM split WHERE rest <> ''
)
SELECT reason, COUNT(*) AS records
FROM split WHERE reason <> ''
GROUP BY reason ORDER BY records DESC, reason;

-- 12. Run history: audit log joined to the quarantine
SELECT l.run_id, l.status, l.source_rows, l.loaded_rows, l.rejected_rows,
       l.duplicate_rows_removed, l.rows_inserted, l.rows_updated,
       COUNT(q.source_record) AS current_quarantine_rows
FROM etl_run_log AS l
LEFT JOIN rejected_records AS q ON q.run_id = l.run_id
GROUP BY l.run_id ORDER BY l.run_id;
