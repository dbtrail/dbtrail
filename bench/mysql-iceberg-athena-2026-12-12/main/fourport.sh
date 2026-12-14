#!/bin/bash
# fourport.sh <tag>: the four questions on DBTrail's MySQL port (3309) with `sudo dbtrail port connect lakeshop`, each alone, two passes.
# Runs on the DBTrail box. Rows saved to out/<q>.<tag>.port.tsv (warnings of the port, if any, are printed in the log and kept out of the md5).
cd /root/l2; tag=$1; export HOME=/root
{ date -u; mysql --version
for pass in 1 2; do echo "== pass $pass: sudo dbtrail port connect lakeshop -N --show-warnings < scripts/<q>.sql"
  for q in q1 q2 q3 q4; do s=$(date +%s.%N)
    sudo DO_NOT_TRACK=1 dbtrail port connect lakeshop -N --show-warnings < scripts/$q.sql > out/$q.$tag.port.raw 2> out/$q.$tag.port.err; rc=$?
    echo "-- $q: exit $rc, $(grep -c -v -E '^(Warning|Note) \(Code' out/$q.$tag.port.raw) rows in $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s (client wall time)"
    grep -E '^(Warning|Note) \(Code' out/$q.$tag.port.raw | cut -c1-400
    grep -v -i -E 'passw|token|secret|bfp_|dsn' out/$q.$tag.port.err | head -5 | cut -c1-400
    grep -v -E '^(Warning|Note) \(Code' out/$q.$tag.port.raw > out/$q.$tag.port.tsv
  done; done
echo "== md5 of the rows as printed, and of the rows sorted"
for q in q1 q2 q3 q4; do echo "$q port: $(md5sum < out/$q.$tag.port.tsv | cut -c1-32) sorted $(sort out/$q.$tag.port.tsv | md5sum | cut -c1-32) rows $(wc -l < out/$q.$tag.port.tsv)"; done
date -u; echo FOURPORT_DONE; } > logs/fourport_$tag.log 2>&1
