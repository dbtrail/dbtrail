#!/bin/bash
# summarize.sh <label> [sessions file]: summary of one batch (application rounds after the sessions started, and reports by type).
cd /root/v4; T=$1; S=${2:-sess_$T.log}
[ -f app_$T.log ] && awk 'NR>6 {s+=$3; n++; if($3>m)m=$3} END {printf "app: %d rounds counted (first 6 skipped), avg %.2f s per round, slowest %.2f s\n", n, s/n, m}' app_$T.log
[ -f $S ] && awk '$5!="FAILED" {k=$4; c[k]++; s[k]+=$5; if($5>mx[k])mx[k]=$5; if(mn[k]==""||$5<mn[k])mn[k]=$5; t++} $5=="FAILED"{f++} END {for(k in c) printf "reports %s: %d done, avg %.3f s, min %.3f s, max %.3f s\n", k, c[k], s[k]/c[k], mn[k], mx[k]; printf "reports total: %d done, %d failed\n", t, f+0}' $S
