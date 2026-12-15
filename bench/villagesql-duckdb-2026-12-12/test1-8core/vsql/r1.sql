SELECT c.tier, c.country, COUNT(*) AS orders, SUM(o.amount) AS revenue
FROM orders o JOIN customers c ON c.id = o.customer_id
GROUP BY c.tier, c.country ORDER BY revenue DESC;
