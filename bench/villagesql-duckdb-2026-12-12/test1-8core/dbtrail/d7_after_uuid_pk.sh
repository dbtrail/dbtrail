#!/bin/bash
# d7_after_uuid_pk.sh <label> <since>: after a table with a UUID primary key is created on the source, does capture keep going, and do changes to the ordinary table and to shop reach the replica?
cd /root/v4; export HOME=/root
{ date -u; echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-200
for U in ext@copy ext; do echo "################ port user: $U"; mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $U ext -t --show-warnings -f -vv 2>&1 <<'SQL' | grep -v -E '^(Bye|--------------)$' | cut -c1-400
SHOW TABLES;
SELECT * FROM plain ORDER BY id;
SELECT * FROM events;
SQL
done
echo "################ port user: shop@copy"
mysql --defaults-file=/root/.config/dbtrail/port.cnf -u shop@copy shop -t --show-warnings -e "SELECT MAX(id), COUNT(*) FROM orders" 2>&1
echo "== service log (warnings and errors since $2, and lines that name ext.events)"
journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso --since "$2" 2>&1 | grep -E 'level=(WARN|ERROR)|xtension|left out|LEFT OUT|events`|ext\.events|table=events' | grep -v -i -E 'passw|bfp_|token|secret|dsn' | cut -c1-1800 | tail -40
date -u; } > d7_after_uuid_pk_$1.log 2>&1
