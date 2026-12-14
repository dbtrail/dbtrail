SELECT customer_id, SUM(amount) AS spent
FROM orders GROUP BY customer_id ORDER BY spent DESC LIMIT 20;
