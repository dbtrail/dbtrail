#!/bin/bash
# small.sh: the small end-to-end test first. One table of 1,000,000 rows in its own schema (lakesmall).
cd /root/l2; export HOME=/root
mysql <<'SQL'
CREATE DATABASE IF NOT EXISTS lakesmall;
USE lakesmall;
CREATE TABLE seq (n INT PRIMARY KEY);
INSERT INTO seq WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM s WHERE n < 999) SELECT n FROM s;
CREATE TABLE orders (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, customer_id INT NOT NULL, created_at DATETIME NOT NULL,
  status VARCHAR(12) NOT NULL, country CHAR(2) NOT NULL, amount DECIMAL(10,2) NOT NULL, note VARCHAR(60) NULL);
INSERT INTO orders (id, customer_id, created_at, status, country, amount, note)
 SELECT i, 1 + (i * 7919) % 800000, TIMESTAMP('2025-01-01') + INTERVAL (i * 1.5) SECOND,
        ELT(1 + (i * 31) % 5, 'paid','shipped','paid','refunded','pending'),
        ELT(1 + (i * 17) % 8, 'US','BR','CO','MX','DE','FR','ES','AR'),
        ROUND(5 + ((i * 7907) % 49500) / 100, 2), IF(i % 9 = 0, CONCAT('gift wrap, order ', i), NULL)
 FROM (SELECT a.n * 1000 + b.n + 1 AS i FROM seq a, seq b WHERE a.n < 1000) t;
SELECT COUNT(*), SUM(amount) FROM orders;
SQL
