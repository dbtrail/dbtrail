#!/bin/bash
# sessions.sh <seconds> <label> <report1_file> <report2_file> <client command...>: four sessions, each runs the two reports over and over (the same script as on the "build" machine, plus a '+warning' mark when the answer carries a warning).
cd /root/v4; export HOME=/root
S=$1; T=$2; Q1=$3; Q2=$4; shift 4
for i in 1 2 3 4; do ( end=$(( $(date +%s) + S )); n=$i
  while [ $(date +%s) -lt $end ]; do if [ $((n % 2)) = 1 ]; then q=$Q1; else q=$Q2; fi; n=$((n+1)); s=$(date +%s.%N)
    if "$@" < $q > sess_$T.$i.out 2>>sess_$T.err; then echo "$(date -u +%T) session $i $q $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s $(grep -o -E 'indexed through [^)]*\)|answered by [a-zA-Z: _]*' sess_$T.$i.out | head -1)$(grep -q '^Warning' sess_$T.$i.out && echo ' +warning')"; else echo "$(date -u +%T) session $i $q FAILED $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s"; fi
  done ) >> sess_$T.log & done; wait
