SELECT country, COUNT(DISTINCT customer_id) AS buyers
FROM orders WHERE created_at >= TIMESTAMP '2026-01-01 00:00:00'
GROUP BY country ORDER BY buyers DESC;
