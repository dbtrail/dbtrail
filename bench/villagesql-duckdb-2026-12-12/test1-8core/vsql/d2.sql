SELECT t.* FROM JSON_TABLE(duckdb_query("
  SELECT country, count(DISTINCT customer_id) AS buyers
  FROM read_parquet('/home/ubuntu/export/orders.parquet') WHERE created_at >= '2026-01-01'
  GROUP BY country ORDER BY buyers DESC"),
 '$[*]' COLUMNS (country CHAR(2) PATH '$.country', buyers BIGINT PATH '$.buyers')) AS t;
