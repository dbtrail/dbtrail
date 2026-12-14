#!/bin/bash
# four.sh <tag> <athena database> [mysql]: the four questions in Athena (and, with "mysql", in MySQL too), then compare the rows.
# Saves out/<q>.<tag>.mysql.tsv, out/<q>.<tag>.athena.tsv and logs/four_<tag>.log
cd /root/l2; export HOME=/root
tag=$1; db=$2
{ date -u
if [ "$3" = mysql ] && [ "$4" != compare ]; then
  echo "== MySQL (RDS), each question alone"
  if [ "$4" = once ]; then   # one run per question: wall time of the mysql client, rows saved from that same run
    for q in q1 q2 q3 q4; do s=$(date +%s.%N); mysql lakeshop -N < scripts/$q.sql > out/$q.$tag.mysql.tsv
      echo "-- $q: $(wc -l < out/$q.$tag.mysql.tsv) rows in $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s (client wall time)"; done
  else                       # as in m11: one run for MySQL's own "rows in set" time, a second one to save the rows
    for q in q1 q2 q3 q4; do echo "-- $q"; mysql lakeshop -vvv < scripts/$q.sql | grep -E 'rows? in set|^ERROR'; mysql lakeshop -N < scripts/$q.sql > out/$q.$tag.mysql.tsv; done
  fi
fi
echo "== Athena on $db, each question alone"
for q in q1 q2 q3 q4; do f=scripts/$q.sql; [ -f scripts/$q.athena.sql ] && f=scripts/$q.athena.sql
  echo "-- $q ($f)"; python3 scripts/athena.py $db $f out/$q.$tag.athena.tsv; done
echo "== second pass in Athena (same statements again)"
for q in q1 q2 q3 q4; do f=scripts/$q.sql; [ -f scripts/$q.athena.sql ] && f=scripts/$q.athena.sql
  echo "-- $q"; python3 scripts/athena.py $db $f /dev/null; done
if [ "$3" = mysql ]; then
  echo "== same rows? (diff of MySQL output against Athena output, as printed)"
  for q in q1 q2 q3 q4; do echo "$q: $(diff out/$q.$tag.mysql.tsv out/$q.$tag.athena.tsv | grep -c '^[<>]') lines differ of $(wc -l < out/$q.$tag.mysql.tsv)"; done
  echo "== same rows after sorting both outputs (ties in ORDER BY may come in another order)"
  for q in q1 q2 q3 q4; do echo "$q sorted: $(diff <(sort out/$q.$tag.mysql.tsv) <(sort out/$q.$tag.athena.tsv) | grep -c '^[<>]') lines differ"; done
  echo "-- q3 again with MySQL's average rounded to 2 decimals (Athena returns AVG of a DECIMAL(10,2) as DECIMAL(10,2))"
  awk -F'\t' '{printf "%s\t%s\t%.2f\n", $1, $2, $3}' out/q3.$tag.mysql.tsv > out/q3.$tag.mysql.r2.tsv
  echo "q3 rounded: $(diff out/q3.$tag.mysql.r2.tsv out/q3.$tag.athena.tsv | grep -c '^[<>]') lines differ"
  head -3 out/q3.$tag.mysql.tsv out/q3.$tag.athena.tsv
fi
date -u; echo FOUR_DONE; } > logs/four_$tag.log 2>&1
