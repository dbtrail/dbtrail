#!/bin/bash
# The accident (a refund script with a WHERE that is too broad) on the source,
# then the row as it was, read through DBTrail's PostgreSQL port.
# Needs in the environment: PGHOST (the RDS endpoint) and PGPASSWORD (master).
set -u
OUT=${OUT:-/root/pgtt}
export PGDATABASE=shop PGUSER=postgres DO_NOT_TRACK=1
port() { sudo DO_NOT_TRACK=1 dbtrail port connect shop "$@"; }
utc() { psql -XAtc "SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')"; }

# 1. The moment before, from the source's own clock.
T_BEFORE_FULL=$(utc)
T_BEFORE=${T_BEFORE_FULL%.*}            # whole second, rounded down: still before
echo "t_before_utc=$T_BEFORE_FULL" > "$OUT/06-times.txt"
sleep 5

# 2. The accident.
psql -X -e > "$OUT/06-accident.log" 2>&1 <<'SQL'
\timing on
SELECT id, customer, amount, status FROM orders WHERE id = 9001;
UPDATE orders SET status = 'refunded', amount = 0
 WHERE status = 'paid' AND created_at > now() - interval '1 day';
SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') AS committed_utc;
SELECT id, customer, amount, status FROM orders WHERE id = 9001;
SQL
T_COMMIT_FULL=$(sed -n 's/^ *\(20[0-9-]* [0-9:.]*\) *$/\1/p' "$OUT/06-accident.log" | head -1)
T_COMMIT_EPOCH=$(date -u -d "$T_COMMIT_FULL" +%s.%N)
# A moment after: the commit's second plus 2 seconds.
T_AFTER=$(date -u -d "@$(( ${T_COMMIT_EPOCH%.*} + 2 ))" +'%Y-%m-%d %H:%M:%S')
echo "t_commit_utc=$T_COMMIT_FULL" >> "$OUT/06-times.txt"
echo "as_of_before=$T_BEFORE" >> "$OUT/06-times.txt"
echo "as_of_after=$T_AFTER" >> "$OUT/06-times.txt"

# 3. How long until DBTrail answers the AS OF after with the new value:
#    ask once a second, up to 5 minutes, and keep every answer.
: > "$OUT/06-wait-for-answer.log"
for i in $(seq 1 300); do
  now=$(date -u +%s.%N)
  ans=$(port -XAt -c "SET TimeZone = 'UTC'" \
        -c "SELECT id, customer, amount, status FROM _flashback.orders AS OF '$T_AFTER' WHERE id = 9001" 2>&1)
  echo "$(date -u -d "@$now" +%T.%N | cut -c1-12) +$(echo "$now - $T_COMMIT_EPOCH" | bc)s | $(echo "$ans" | tr '\n' ' ')" >> "$OUT/06-wait-for-answer.log"
  if echo "$ans" | grep -q refunded; then
    echo "answer_with_refunded_after_s=$(echo "$now - $T_COMMIT_EPOCH" | bc)" >> "$OUT/06-times.txt"
    break
  fi
  sleep 1
done

# 4. The sessions to show, with psql's clock.
cat > "$OUT/06-as-of.sql" <<SQL
\\timing on
SET TimeZone = 'UTC';
SELECT id, customer, amount, status FROM _flashback.orders AS OF '$T_BEFORE' WHERE id = 9001;
SELECT id, customer, amount, status FROM _flashback.orders AS OF '$T_AFTER' WHERE id = 9001;
SELECT id, customer, amount, status FROM _snapshot.orders AS OF '$T_BEFORE' WHERE id = 9001;
SELECT id, customer, amount, status FROM _snapshot.orders AS OF '$T_AFTER' WHERE id = 9001;
SELECT id, customer, amount, status FROM orders AS OF '$T_BEFORE' WHERE id = 9001;
SELECT id, customer, amount, status FROM orders WHERE id = 9001;
SELECT id, customer, amount, status FROM _flashback.orders AS OF '$T_BEFORE';
SELECT id, customer, amount, status FROM _snapshot.orders AS OF '$T_BEFORE';
SELECT id, customer, amount, status FROM _flashback.orders AS OF '$T_BEFORE' WHERE status = 'refunded';
SQL
port -X -e -f "$OUT/06-as-of.sql" > "$OUT/06-as-of-session.log" 2>&1
echo "exit=$?" >> "$OUT/06-as-of-session.log"
