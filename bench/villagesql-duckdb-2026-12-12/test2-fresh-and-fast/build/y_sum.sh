#!/bin/bash
# y_sum.sh <label>: new in test 2. It does not measure. It summarizes a batch the same way for every batch (as x_app.sh does in test 3): reports by type, and the application only between the first and the last report.
cd /root/v4; T=$1
echo "batch $T: $(grep -c ' round ' app_$T.log) rounds in the log; lines that are not a round (errors): $(grep -v -c ' round ' app_$T.log)"
grep -v ' round ' app_$T.log | sort | uniq -c | head -20
awk '$2=="round" {s+=$3; n++; if($3>m)m=$3; if(mn==""||$3<mn)mn=$3} END {printf "all rounds: %d, avg %.3f s, fastest %.3f s, slowest %.3f s\n", n, s/n, mn, m}' app_$T.log
[ -f sess_$T.log ] || exit 0
A=$(head -1 sess_$T.log | cut -c1-8); B=$(sort sess_$T.log | tail -1 | cut -c1-8)
echo "reports: first line $A, last line $B UTC"
awk -v a=$A -v b=$B '$2=="round" && $1>=a && $1<=b {print $3}' app_$T.log | sort -n | awk '{v[NR]=$1; s+=$1} END {printf "rounds that ended between the first and the last report: %d, avg %.3f s, fastest %.3f s, median %.3f s, slowest %.3f s\n", NR, s/NR, v[1], v[int((NR+1)/2)], v[NR]}'
awk '$4!="FAILED" {k=$3; c[k]++; s[k]+=$4; if($4>mx[k])mx[k]=$4; if(mn[k]==""||$4<mn[k])mn[k]=$4; t++} $4=="FAILED"{f++} END {for(k in c) printf "reports %s: %d done, avg %.3f s, min %.3f s, max %.3f s\n", k, c[k], s[k]/c[k], mn[k], mx[k]; printf "reports total: %d done, %d failed\n", t, f+0}' sess_$T.log
echo "lines in sess_$T.err: $(wc -l < sess_$T.err)"; sort sess_$T.err | uniq -c | sort -rn | head -10 | cut -c1-400
echo "who answered (what follows the seconds in each report line, numbers replaced by N), with count:"; awk '$4!="FAILED" {$1=$2=$3=$4=""; print}' sess_$T.log | sed -E 's/[0-9]+/N/g; s/^ +//' | sort | uniq -c | sort -rn | head -20
echo "answers with a warning: $(grep -c ' +W' sess_$T.log)"
[ -f sess_$T.warn ] && { echo "warning texts (numbers replaced by N), with count:"; cut -d' ' -f4- sess_$T.warn | sed -E 's/[0-9]+/N/g' | sort | uniq -c | sort -rn | head -20 | cut -c1-700; echo "first 3 warnings as they came:"; head -3 sess_$T.warn | cut -c1-700; }
[ -f sess_$T.notes ] && { echo "note texts (numbers replaced by N), with count:"; sed -E 's/[0-9]+/N/g' sess_$T.notes | sort | uniq -c | sort -rn | head -20 | cut -c1-500; echo "first 3 and last 3 notes as they came:"; head -3 sess_$T.notes | cut -c1-500; tail -3 sess_$T.notes | cut -c1-500; }
[ -f age_$T.txt ] && { echo "age of the data (age_$T.txt): first sample, oldest sample, last sample"; sed -n 2p age_$T.txt | cut -c1-200; grep -v ERR age_$T.txt | sort -k6 -n | tail -1 | cut -c1-200; tail -1 age_$T.txt | cut -c1-200; echo "samples with ERR: $(grep -c ERR age_$T.txt)"
echo "age the port itself wrote in the report answers (copy Ns): $(grep -o 'copy [0-9]*s' sess_$T.log | awk '{v=$2+0; s+=v; n++; if(v>m)m=v; if(mn==""||v<mn)mn=v} END {if(n) printf "%d answers, min %d s, avg %.1f s, max %d s", n, mn, s/n, m; else print "none"}')"; }
