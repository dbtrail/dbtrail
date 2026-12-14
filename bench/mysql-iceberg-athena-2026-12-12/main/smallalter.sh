#!/bin/bash
# smallalter.sh: ALTER TABLE ... ADD COLUMN on the source, then one INSERT that uses the new column
cd /root/l2; export HOME=/root
echo "== $(date -u +%T) ALTER TABLE orders ADD COLUMN coupon VARCHAR(20) NULL; then one INSERT with a coupon"
mysql lakesmall -vv -e "ALTER TABLE orders ADD COLUMN coupon VARCHAR(20) NULL;
INSERT INTO orders (customer_id, created_at, status, country, amount, coupon) VALUES (7, NOW(), 'pending', 'CO', 19.90, 'WELCOME');" | grep -E "Query OK|Records"
