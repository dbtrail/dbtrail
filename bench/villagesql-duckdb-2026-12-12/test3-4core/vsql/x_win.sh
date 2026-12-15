#!/bin/bash
# x_win.sh <label> <hh:mm:ss of the first report> <hh:mm:ss of the last report> <vmstat file>: new in test 3. It does not measure. It reads sample_<label>.txt and the source's vmstat
# and averages ONLY between the first and the last report of the batch. 100 % = one core. The machine has 4.
cd /root/v4; T=$1; A=$2; B=$3; VM=$4
echo "batch $T: window $A to $B UTC (first and last report line of the batch)"
awk 'NR==2{print "mysqld rss at the first sample of the batch: " $3 " MB (" $1 ")"}' sample_$T.txt
awk -v a=$A -v b=$B 'NR>1 && $1 ~ /^[0-9][0-9]:/ && $1>=a && $1<=b { s+=$2; n++; if($2>m)m=$2; if(r0=="")r0=$3; if($3>rm)rm=$3; rl=$3 } END { printf "mysqld cpu in window: avg %.0f%% peak %d%% (100%% = one core of 4), %d samples; mysqld rss in window: first %d MB, peak %d MB, last %d MB\n", s/n, m, n, r0, rm, rl }' sample_$T.txt
tail -1 sample_$T.txt
awk -v a=$A -v b=$B '$1 ~ /^[0-9]+$/ && $NF>=a && $NF<=b { u=$13+$14; s+=u; us+=$13; sy+=$14; id+=$15; w+=$16; n++; if(u>m)m=u; if($1>rq)rq=$1; r+=$1; if($7+$8>sw)sw=$7+$8; if(mf==""||$4<mf)mf=$4 } END { printf "origin box cpu in window (vmstat, percent of all 4 cores): user+sys avg %.1f%% peak %d%% (= %.2f cores avg, %.2f cores peak); user %.1f%% sys %.1f%% idle %.1f%% iowait %.1f%%; run queue avg %.1f max %d; swap in+out max %d; least free memory %d MB; %d samples\n", s/n, m, s/n*4/100, m*4/100, us/n, sy/n, id/n, w/n, r/n, rq, sw, mf/1024, n }' $VM
