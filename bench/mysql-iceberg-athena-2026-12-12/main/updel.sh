#!/bin/bash
# updel.sh change | check: an UPDATE of 1,000 orders and a DELETE of 100 customers on the source; then the same counts in MySQL and Athena.
cd /root/l2; export HOME=/root
Q1="SELECT 'orders 1000001-1001000', COUNT(*), SUM(amount), SUM(IF(status='cancelled',1,0)) FROM orders WHERE id BETWEEN 1000001 AND 1001000"
Q2="SELECT 'customers', COUNT(*), SUM(IF(id BETWEEN 700001 AND 700100,1,0)) FROM customers"
if [ "$1" = change ]; then
  { echo "== $(date -u +%T) before"; mysql lakeshop -N -e "$Q1; $Q2"
  echo "== $(date -u +%T) UPDATE 1,000 orders, DELETE 100 customers on the source"
  mysql lakeshop -vv -e "UPDATE orders SET status='cancelled', amount=amount+1 WHERE id BETWEEN 1000001 AND 1001000; DELETE FROM customers WHERE id BETWEEN 700001 AND 700100;" | grep -E "Query OK|Rows matched"
  echo "== $(date -u +%T) MySQL after"; mysql lakeshop -N -e "$Q1; $Q2"
  echo "== Athena before the next export"; python3 scripts/athena.py lakeshop -e "$Q1"; python3 scripts/athena.py lakeshop -e "$Q2"; } > logs/updel.log 2>&1
else
  { echo "== $(date -u +%T) Athena after the next export"; python3 scripts/athena.py lakeshop -e "$Q1"; python3 scripts/athena.py lakeshop -e "$Q2"
  echo "== MySQL now"; mysql lakeshop -N -e "$Q1; $Q2"; } >> logs/updel.log 2>&1
fi
