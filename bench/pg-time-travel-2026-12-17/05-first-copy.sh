#!/bin/bash
# Quickstart step 3: the first copy.
set -u
OUT=${OUT:-/root/pgtt}
export PGDATABASE=shop
s=$(date +%s.%N)
sudo DO_NOT_TRACK=1 dbtrail snapshot run "$PGDATABASE" > "$OUT/05-snapshot.log" 2>&1
rc=$?
e=$(date +%s.%N)
echo "exit=$rc elapsed_s=$(echo "$e - $s" | bc) end=$(date -u +%FT%TZ)" > "$OUT/05-snapshot.time"

# A first look through the port (quickstart step 4 style).
sudo DO_NOT_TRACK=1 dbtrail port connect "$PGDATABASE" -e -c '\timing on' \
  -c 'SELECT count(*) FROM orders' \
  -c 'SELECT id, customer, amount, status, created_at FROM orders WHERE id = 9001' \
  > "$OUT/05-port-first-look.log" 2>&1
echo "exit=$?" >> "$OUT/05-port-first-look.log"
