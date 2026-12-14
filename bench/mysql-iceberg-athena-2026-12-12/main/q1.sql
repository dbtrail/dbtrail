SELECT c.tier, COUNT(*) AS refunds, SUM(o.amount) AS refunded
FROM orders o JOIN customers c ON c.id = o.customer_id
WHERE o.status = 'refunded'
GROUP BY c.tier ORDER BY refunded DESC;
