#!/bin/bash
# load.sh <schema> <groups>: same loader as ../main/load.sh (kept here as load_l2_original.sh), on a self-managed MySQL (root by socket).
# 800,000 customers; orders in chunks of 2,000,000, four chunks at a time; <groups> groups of four (5 = 40,000,000; 0 = one chunk only = 2,000,000).
cd /root/c; export HOME=/root; S=$1; G=$2
M="mysql $S"
{ date -u; mysql -e "CREATE DATABASE IF NOT EXISTS $S"
$M <<'SQL'
CREATE TABLE seq (n INT PRIMARY KEY);
INSERT INTO seq WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM s WHERE n < 999) SELECT n FROM s;
CREATE TABLE customers (
  id INT NOT NULL PRIMARY KEY, name VARCHAR(40) NOT NULL, country CHAR(2) NOT NULL,
  tier VARCHAR(10) NOT NULL, signed_up DATE NOT NULL);
INSERT INTO customers SELECT i, CONCAT('customer ', i), ELT(1 + (i * 17) % 8, 'US','BR','CO','MX','DE','FR','ES','AR'),
  ELT(1 + (i * 13) % 4, 'free','basic','pro','business'), DATE('2020-01-01') + INTERVAL (i % 2000) DAY
  FROM (SELECT a.n * 1000 + b.n + 1 AS i FROM seq a, seq b WHERE a.n < 800) t;
CREATE TABLE orders (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, customer_id INT NOT NULL, created_at DATETIME NOT NULL,
  status VARCHAR(12) NOT NULL, country CHAR(2) NOT NULL, amount DECIMAL(10,2) NOT NULL, note VARCHAR(60) NULL,
  KEY (customer_id), KEY (created_at));
SQL
chunk() { $M -e "INSERT INTO orders (id, customer_id, created_at, status, country, amount, note)
 SELECT i, 1 + (i * 7919) % 800000, TIMESTAMP('2025-01-01') + INTERVAL (i * 1.5) SECOND,
        ELT(1 + (i * 31) % 5, 'paid','shipped','paid','refunded','pending'),
        ELT(1 + (i * 17) % 8, 'US','BR','CO','MX','DE','FR','ES','AR'),
        ROUND(5 + ((i * 7907) % 49500) / 100, 2), IF(i % 9 = 0, CONCAT('gift wrap, order ', i), NULL)
 FROM (SELECT $1 * 2000000 + a.n * 2000 + b.n * 2 + c.n + 1 AS i FROM seq a, seq b, seq c WHERE c.n < 2) t"; }
if [ "$G" = 0 ]; then chunk 0; else
for g in $(seq 0 $((G-1))); do for k in 0 1 2 3; do chunk $((g*4+k)) & done; wait; echo "$(date -u +%T) group $g done"; done; fi
$M -e "ANALYZE TABLE orders, customers; SELECT COUNT(*) FROM orders; SELECT COUNT(*) FROM customers"
date -u; echo LOAD_DONE; } > logs/load_$S.log 2>&1
