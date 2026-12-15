#!/bin/bash
# y_age.sh <label> <b|p> <database> <seconds> [every]: new in test 2. Age of the data a report sees, measured the SAME way for every method, from the "build" machine. Every 10 s:
# the newest order on the source and the source clock, against the newest order seen by whatever answers the reports
# (b = the Parquet file vsql_duckdb reads, p = the DBTrail replica, through the port as <database>@copy). age = source clock - created_at of the newest order seen.
cd /root/v4; export HOME=/root; T=$1; K=$2; DB=$3; end=$(( $(date +%s) + $4 )); EV=${5:-10}
echo "time src_max_id seen_max_id rows_behind seen_newest age_s note" > age_$T.txt
while [ $(date +%s) -lt $end ]; do
  src=$(mysql --defaults-file=app.cnf $DB -N -e "SELECT MAX(id), UNIX_TIMESTAMP() FROM orders" 2>>age_$T.err); nt=""
  if [ $K = b ]; then
    seen=$(mysql --defaults-file=app.cnf $DB -N -e "SELECT t.i, t.t FROM JSON_TABLE(duckdb_query(\"SELECT max(id) AS i, max(created_at) AS t FROM read_parquet('/home/ubuntu/export/orders.parquet')\"), '\$[*]' COLUMNS (i BIGINT PATH '\$.i', t VARCHAR(40) PATH '\$.t')) AS t" 2>>age_$T.err)
  else
    o=$(mysql --defaults-file=port.cnf -u $DB@copy $DB -N --show-warnings -e "SELECT MAX(id), MAX(created_at) FROM orders" 2>>age_$T.err)
    seen=$(echo "$o" | head -1); nt=$(echo "$o" | grep -E '^(Note|Warning)' | sed -E 's/ \(Code [0-9]+\)//' | cut -c1-150 | tr '\n' ' ')
  fi
  sm=$(echo "$src" | cut -f1); su=$(echo "$src" | cut -f2); si=$(echo "$seen" | cut -f1); st=$(echo "$seen" | cut -f2 | cut -c1-19)
  if [ -n "$sm" ] && [ -n "$si" ] && [ -n "$st" ]; then echo "$(date -u +%T) $sm $si $(( sm - si )) ${st/ /T} $(( su - $(date -u -d "${st/T/ } UTC" +%s) )) $nt" >> age_$T.txt
  else echo "$(date -u +%T) ERR src=[$src] seen=[$seen] $nt" >> age_$T.txt; fi
  sleep $EV; done
