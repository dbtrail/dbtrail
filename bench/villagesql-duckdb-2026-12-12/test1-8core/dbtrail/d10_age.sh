#!/bin/bash
# d10_age.sh <label> [database] [samples]: age of the data a report sees through the DBTrail port while the application writes. One sample every 3 s.
# Per sample: the newest order on VillageSQL, the newest order the port returns when it reads only the replica, and the note the port itself returns.
cd /root/v4; export HOME=/root; DB=${2:-shop}; N=${3:-10}
{ n=0; while [ $n -lt $N ]; do n=$((n+1))
  src=$(mysql --defaults-file=bench.cnf $DB -N -e "SELECT MAX(id), DATE_FORMAT(NOW(3),'%T.%f') FROM orders")
  cp=$(mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $DB@copy $DB -N --show-warnings -e "SELECT MAX(id), MAX(created_at), COUNT(*) FROM orders" | tr '\n' ' ')
  echo "$(date -u +%T) source max_id,now: $src | copy max_id,newest,count: $cp"; sleep 3; done; } > d10_age_$1.log 2>&1
