SELECT t.* FROM JSON_TABLE(duckdb_query("
  SELECT c.tier, c.country, count(*) AS orders, sum(o.amount) AS revenue
  FROM read_parquet('/home/ubuntu/export/orders.parquet') o
  JOIN read_parquet('/home/ubuntu/export/customers.parquet') c ON c.id = o.customer_id
  GROUP BY c.tier, c.country ORDER BY revenue DESC"),
 '$[*]' COLUMNS (tier VARCHAR(10) PATH '$.tier', country CHAR(2) PATH '$.country', orders BIGINT PATH '$.orders', revenue DECIMAL(14,2) PATH '$.revenue')) AS t;
