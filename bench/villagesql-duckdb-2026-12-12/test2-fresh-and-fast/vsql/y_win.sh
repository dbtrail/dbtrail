#!/bin/bash
# y_win.sh <label> <hh:mm:ss of the first report> <hh:mm:ss of the last report>: new in test 2 (x_win.sh from test 3, with the core count read from the machine and the short log of y_vm.sh).
# It does not measure. It averages ONLY between the first and the last report of the batch. It works on the VillageSQL machine (mysqld and the machine) and on the DBTrail machine (the machine).
cd /root/v4; T=$1; A=$2; B=$3; NC=$(nproc)
echo "batch $T: window $A to $B UTC (first and last report line of the batch); this box has $NC cores"
[ -f sample_$T.txt ] && { awk 'NR==2{print "mysqld rss at the first sample of the batch: " $3 " MB (" $1 ")"}' sample_$T.txt
awk -v a=$A -v b=$B -v nc=$NC 'NR>1 && $1 ~ /^[0-9][0-9]:/ && $1>=a && $1<=b { s+=$2; n++; if($2>m)m=$2; if(r0=="")r0=$3; if($3>rm)rm=$3; rl=$3 } END { printf "mysqld cpu in window: avg %.2f cores, peak %.2f cores (of %d), %d samples; mysqld rss in window: first %d MB, peak %d MB, last %d MB\n", s/n/100, m/100, nc, n, r0, rm, rl }' sample_$T.txt
awk 'NR>1 && $1 ~ /^[0-9][0-9]:/ { if($3>rm)rm=$3; rl=$3 } END { printf "mysqld rss over the whole batch: peak %d MB, last sample %d MB\n", rm, rl }' sample_$T.txt; tail -1 sample_$T.txt; }
for f in vm_origin_$T.txt vm_dbtrail_$T.txt; do [ -f $f ] && awk -v a=$A -v b=$B -v nc=$NC -v f=$f 'NR>1 && $1>=a && $1<=b { u=$5+$6; s+=u; id+=$7; w+=$8; n++; if(u>m)m=u; if($2>rq)rq=$2; r+=$2; if($4>sw)sw=$4; if(mf==""||$3<mf)mf=$3 } END { printf "%s, box cpu in window: user+sys avg %.1f%% peak %d%% of %d cores (= %.2f cores avg, %.2f cores peak); idle %.1f%% iowait %.1f%%; run queue avg %.1f max %d; swap in+out max %d; least free memory %d MB; %d samples\n", f, s/n, m, nc, s/n*nc/100, m*nc/100, id/n, w/n, r/n, rq, sw, mf, n }' $f; done
exit 0
