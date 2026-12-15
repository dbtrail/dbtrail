SELECT country, COUNT(DISTINCT customer_id) AS buyers
FROM orders WHERE created_at >= '2026-01-01'
GROUP BY country ORDER BY buyers DESC;
