#!/bin/bash
# smalldelta.sh: 500 UPDATE, 50 DELETE and 20 INSERT on the small table
cd /root/l2; export HOME=/root
echo "== $(date -u +%T) UPDATE 500, DELETE 50, INSERT 20 on lakesmall.orders"
mysql lakesmall -vv -e "UPDATE orders SET status='cancelled', amount=amount+1 WHERE id BETWEEN 1001 AND 1500;
DELETE FROM orders WHERE id BETWEEN 2001 AND 2050;
INSERT INTO orders (customer_id, created_at, status, country, amount) SELECT 1+n, NOW(), 'pending', 'CO', 19.90 FROM seq WHERE n < 20;" | grep -E "Query OK|Rows matched"
