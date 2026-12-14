SELECT DATE(created_at) AS day, COUNT(*) AS orders, AVG(amount) AS average
FROM orders WHERE note LIKE '%gift%'
GROUP BY day ORDER BY day DESC LIMIT 30;
