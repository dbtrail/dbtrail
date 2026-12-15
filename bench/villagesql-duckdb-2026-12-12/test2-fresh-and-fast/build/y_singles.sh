#!/bin/bash
# y_singles.sh <label> [database]: new in test 2. The two reports, one at a time, through the DBTrail port from the "build" machine (over the network), 3 times each,
# as <database> (default routing) and as <database>@copy (replica only). It saves the time, the note or warning the port returns, and the md5 of the result (as is and sorted) to compare with InnoDB.
cd /root/v4; export HOME=/root; L=$1; DB=${2:-shop}
{ date -u; for u in $DB $DB@copy; do for q in r1 r2; do for n in 1 2 3; do s=$(date +%s.%N); mysql --defaults-file=port.cnf -u $u $DB -N --show-warnings < $q.sql > y1.out 2> y1.err; d=$(echo "$(date +%s.%N) - $s" | bc | cut -c1-6)
  grep -v -E '^(Note|Warning) \(Code' y1.out > y1.rows
  echo "$q as $u run $n: $d s ($(wc -l < y1.rows) rows) md5 $(md5sum < y1.rows | cut -c1-32) md5-sorted $(sort y1.rows | md5sum | cut -c1-32) | $(grep -E '^(Note|Warning) \(Code' y1.out | tr '\n' ' ' | cut -c1-500) $(head -c 300 y1.err)"; done; done; done
date -u; } > y_singles_$L.log 2>&1
