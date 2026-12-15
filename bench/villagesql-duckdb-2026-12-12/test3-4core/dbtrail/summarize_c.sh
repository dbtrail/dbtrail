#!/bin/bash
# summarize_c.sh <label>: summary of batch c on the DBTrail machine: reports by type, who answered, and the machine's CPU (vmstat; the first 10 samples, the 20 s before the sessions, are skipped).
cd /root/v4; T=$1
awk '$5!="FAILED" {k=$4; c[k]++; s[k]+=$5; if($5>mx[k])mx[k]=$5; if(mn[k]==""||$5<mn[k])mn[k]=$5; t++} $5=="FAILED"{f++} END {for(k in c) printf "reports %s: %d done, avg %.3f s, min %.3f s, max %.3f s\n", k, c[k], s[k]/c[k], mn[k], mx[k]; printf "reports total: %d done, %d failed\n", t, f+0}' sess_$T.log
grep -o -E 'answered by [a-zA-Z: _]*' sess_$T.log | sed 's/ *$//' | sort | uniq -c
awk 'NR>12 && $1 ~ /^[0-9]+$/ { c=$13+$14; s+=c; n++; if(c>m)m=c; if(mf==""||$4<mf)mf=$4 } END { printf "dbtrail box cpu (user+sys of 8 cores): avg %d%%, peak %d%%, %d samples\ndbtrail box least free memory (vmstat free column): %d MB\n", s/n, m, n, mf/1024 }' vmstat_$T.txt
