#!/bin/bash
# x_app.sh <label> [<hh:mm:ss of the first report> <hh:mm:ss of the last report>]: new in test 3. It does not measure. It summarizes app_<label>.log the same way for every batch.
cd /root/v4; T=$1; A=${2:-00:00:00}; B=${3:-99:99:99}
echo "batch $T: $(grep -c ' round ' app_$T.log) rounds in the log; lines that are not a round (errors): $(grep -v -c ' round ' app_$T.log)"
grep -v ' round ' app_$T.log | sort | uniq -c | head -20
awk '$2=="round" {s+=$3; n++; if($3>m)m=$3; if(mn==""||$3<mn)mn=$3} END {printf "all rounds: %d, avg %.3f s, fastest %.3f s, slowest %.3f s\n", n, s/n, mn, m}' app_$T.log
awk '$2=="round" && ++k>6 {s+=$3; n++; if($3>m)m=$3} END {printf "like test 1 (first 6 skipped): %d rounds, avg %.3f s, slowest %.3f s\n", n, s/n, m}' app_$T.log
[ -n "$2" ] && awk -v a=$A -v b=$B '$2=="round" && $1>=a && $1<=b {print $3}' app_$T.log | sort -n | awk -v a=$A -v b=$B '{v[NR]=$1; s+=$1} END {printf "rounds that ended between the first and the last report (%s to %s): %d, avg %.3f s, fastest %.3f s, median %.3f s, slowest %.3f s\n", a, b, NR, s/NR, v[1], v[int((NR+1)/2)], v[NR]}'
[ -f sess_$T.log ] && { echo "reports: first line $(head -1 sess_$T.log | cut -c1-8), last line $(sort sess_$T.log | tail -1 | cut -c1-8), FAILED $(grep -c FAILED sess_$T.log), lines in sess_$T.err $(wc -l < sess_$T.err)"; sort sess_$T.err | uniq -c | sort -rn | head -10 | cut -c1-400; }
