#!/bin/bash
# delta.sh <schema> <round>: one round of writes on the source, like a busy app between two exports:
#   INSERT 150,000 new orders; UPDATE ~1/40,000 of all orders (about 1,000, spread over the whole table); DELETE ~1/400,000 (about 100).
# Each round touches different rows (the remainder changes with the round).
cd /root/c; export HOME=/root; S=$1; R=$2
{ echo "== $(date -u +%FT%TZ) round $R on $S"
mysql $S -vv -e "
INSERT INTO orders (customer_id, created_at, status, country, amount, note)
  SELECT 1 + ((a.n * 1000 + b.n + $R * 7) * 7919) % 800000, NOW(), 'pending', 'CO', ROUND(5 + ((a.n * 1000 + b.n) % 49500) / 100, 2), NULL
  FROM seq a, seq b WHERE a.n < 150;
UPDATE orders SET status = 'cancelled', amount = amount + 1 WHERE id % 40000 = $R;
DELETE FROM orders WHERE id % 400000 = $((R + 1000));" | grep -E 'Query OK|Rows matched'
echo "== $(date -u +%T) done"; } >> logs/delta_$S.log 2>&1
