#!/bin/bash
# y_sessions.sh <seconds> <label> <report1_file> <report2_file> <client command...>: new in test 2. The same four sessions as sessions.sh (tests 1 and 3), with a shorter log:
# "time session report seconds [who answered] [+W if the answer carried a warning]". It also saves the exact text of each warning (sess_<label>.warn) and each note (sess_<label>.notes) that the port returns.
cd /root/v4; export HOME=/root
S=$1; T=$2; Q1=$3; Q2=$4; shift 4
for i in 1 2 3 4; do ( end=$(( $(date +%s) + S )); n=$i
  while [ $(date +%s) -lt $end ]; do if [ $((n % 2)) = 1 ]; then q=$Q1; else q=$Q2; fi; n=$((n+1)); s=$(date +%s.%N)
    if "$@" < $q > sess_$T.$i.out 2>>sess_$T.err; then
      d=$(echo "$(date +%s.%N) - $s" | bc | cut -c1-6); h=$(date -u +%T); w=""
      grep -q '^Warning' sess_$T.$i.out && { w=" +W"; grep '^Warning' sess_$T.$i.out | sed "s/^/$h $i ${q%.sql} /" >> sess_$T.warn; }
      grep '^Note' sess_$T.$i.out >> sess_$T.notes
      nt=$(grep -m1 '^Note' sess_$T.$i.out | sed -E 's/^Note \(Code [0-9]+\): //; s/answered by the copy, data indexed through [^ ]+ \(([0-9]+) seconds? old\)/copy \1s/; s/answered by MySQL: /mysql:/' | cut -c1-60)
      echo "$h $i ${q%.sql} $d $nt$w"
    else echo "$(date -u +%T) $i ${q%.sql} FAILED $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6)"; fi
  done ) >> sess_$T.log & done; wait
