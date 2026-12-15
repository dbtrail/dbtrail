#!/bin/bash
# load.sh <database> <thousands_of_customers> <chunks> <a_max>: the data loader.
# orders = chunks * a_max * 1000, customers = thousands_of_customers * 1000.
# Runs: ./load.sh small 200 1 100  (small test, 100,000 orders)   and   ./load.sh shop 200 20 250  (5,000,000 orders, 200,000 customers)
cd /root/v4; export HOME=/root
DB=$1; CK=$2; CH=$3; AM=$4; CUST=$((CK*1000))
M="mysql $DB"
{ date -u; s=$(date +%s)
mysql -e "CREATE DATABASE IF NOT EXISTS $DB"
$M <<SQL
CREATE TABLE seq (n INT PRIMARY KEY);
INSERT INTO seq WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n+1 FROM s WHERE n < 999) SELECT n FROM s;
CREATE TABLE customers (
  id INT NOT NULL PRIMARY KEY, name VARCHAR(40) NOT NULL, country CHAR(2) NOT NULL,
  tier VARCHAR(10) NOT NULL, signed_up DATE NOT NULL);
INSERT INTO customers SELECT i, CONCAT('customer ', i), ELT(1 + (i * 17) % 8, 'US','BR','CO','MX','DE','FR','ES','AR'),
  ELT(1 + (i * 13) % 4, 'free','basic','pro','business'), DATE('2020-01-01') + INTERVAL (i % 2000) DAY
  FROM (SELECT a.n * 1000 + b.n + 1 AS i FROM seq a, seq b WHERE a.n < $CK) t;
CREATE TABLE orders (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, customer_id INT NOT NULL, created_at DATETIME NOT NULL,
  status VARCHAR(12) NOT NULL, country CHAR(2) NOT NULL, amount DECIMAL(10,2) NOT NULL, note VARCHAR(60) NULL,
  KEY (customer_id), KEY (created_at));
SQL
chunk() { $M -e "INSERT INTO orders (id, customer_id, created_at, status, country, amount, note)
 SELECT i, 1 + (i * 7919) % $CUST, TIMESTAMP('2025-01-01') + INTERVAL (i * 12) SECOND,
        ELT(1 + (i * 31) % 5, 'paid','shipped','paid','refunded','pending'),
        ELT(1 + (i * 17) % 8, 'US','BR','CO','MX','DE','FR','ES','AR'),
        ROUND(5 + ((i * 7907) % 49500) / 100, 2), IF(i % 9 = 0, CONCAT('gift wrap, order ', i), NULL)
 FROM (SELECT $1 * $AM * 1000 + a.n * 1000 + b.n + 1 AS i FROM seq a, seq b WHERE a.n < $AM) t"; }
k=0; while [ $k -lt $CH ]; do for j in 0 1 2 3; do [ $k -lt $CH ] && { chunk $k & k=$((k+1)); }; done; wait; echo "$(date +%T) $k chunks done"; done
$M -e "ANALYZE TABLE orders, customers; SELECT COUNT(*), MIN(created_at), MAX(created_at) FROM orders; SELECT COUNT(*) FROM customers"
echo "load took $(( $(date +%s) - s )) s"; date -u; echo LOAD_DONE; } > load_$DB.log 2>&1
