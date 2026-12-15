#!/bin/bash
# x_win_d.sh <label>: new in test 3. It does not measure. CPU and free memory of the DBTrail machine ONLY between the first and the last report of batch c, and the warnings in the answers.
cd /root/v4; T=$1; A=$(head -1 sess_$T.log | cut -c1-8); B=$(sort sess_$T.log | tail -1 | cut -c1-8)
echo "batch $T: window $A to $B UTC (first and last report line); FAILED $(grep -c FAILED sess_$T.log); answers with a warning $(grep -c '+warning' sess_$T.log); lines in sess_$T.err $(wc -l < sess_$T.err)"
sort sess_$T.err | uniq -c | sort -rn | head -10 | cut -c1-400
grep -o -E 'answered by [a-zA-Z: _]*' sess_$T.log | sed 's/ *$//' | sort | uniq -c
awk -v a=$A -v b=$B '$1 ~ /^[0-9]+$/ && $NF>=a && $NF<=b { u=$13+$14; s+=u; n++; if(u>m)m=u; if(mf==""||$4<mf)mf=$4; if($7+$8>sw)sw=$7+$8 } END { printf "dbtrail box cpu in window (vmstat, percent of all 8 cores): user+sys avg %.1f%% peak %d%% (= %.2f cores avg, %.2f cores peak); least free memory %d MB; swap in+out max %d; %d samples\n", s/n, m, s/n*8/100, m*8/100, mf/1024, sw, n }' vmstat_$T.txt
