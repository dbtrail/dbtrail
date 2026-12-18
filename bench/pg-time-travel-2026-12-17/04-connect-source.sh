#!/bin/bash
# Quickstart step 2, "Amazon RDS or Aurora" tab, on the DBTrail machine.
# Needs in the environment: PGHOST (the RDS endpoint) and PGPASSWORD (the
# master user's password). Nothing here prints either of them.
set -u
OUT=${OUT:-/root/pgtt}
export PGDATABASE=shop
export PGUSER=postgres
export DO_NOT_TRACK=1
export DBTRAIL_PW=$(openssl rand -hex 16)

# The dbtrail login, as the quickstart's RDS tab writes it.
psql -v pw="$DBTRAIL_PW" > "$OUT/04-create-role.log" 2>&1 <<'SQL'
CREATE ROLE dbtrail WITH LOGIN PASSWORD :'pw';
GRANT CONNECT ON DATABASE :"DBNAME" TO dbtrail;
GRANT rds_replication TO dbtrail;
SQL
echo "exit=$?" >> "$OUT/04-create-role.log"

add() {
  local n=$1 s e
  s=$(date +%s.%N)
  echo "$DBTRAIL_PW" | sudo DO_NOT_TRACK=1 dbtrail server add --flavor postgres -h "$PGHOST" -u dbtrail \
    --password-stdin -d "$PGDATABASE" --publication bintrail_pub --name "$PGDATABASE" --capture-account \
    > "$OUT/04-server-add-$n.log" 2>&1
  local rc=$?
  e=$(date +%s.%N)
  echo "exit=$rc elapsed_s=$(echo "$e - $s" | bc) at=$(date -u +%FT%TZ)" > "$OUT/04-server-add-$n.time"
  return $rc
}

# First run: it stops and prints the block to paste.
add 1
# The block, exactly as printed, from "env -u PGSERVICE" to the DBTRAIL_FIX line.
sed -n '/^env -u PGSERVICE/,/^DBTRAIL_FIX$/p' "$OUT/04-server-add-1.log" > "$OUT/04-fix-block.sh"
if [ -s "$OUT/04-fix-block.sh" ]; then
  bash "$OUT/04-fix-block.sh" > "$OUT/04-fix-block.log" 2>&1
  echo "exit=$?" >> "$OUT/04-fix-block.log"
  # Second run, the same command.
  add 2
fi
