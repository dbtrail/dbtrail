#!/bin/bash
# drv_build.sh <T0> <database> <label> <AL> <AA> <SS>: the run schedule on the "build" machine (the application, and the report sessions of batches a and b). Same numbers as drv_vsql.sh.
cd /root/v4; export HOME=/root
T0=$1; export DB=$2; L=$3; AL=$4; AA=$5; SS=$6; AB=$((SS+65))
wu() { while [ $(date +%s) -lt $(( T0 + $1 )) ]; do sleep 0.2; done; echo "$(date -u +%T) +$1 $2" >> drv_build$L.log; }
o_exp=$((AL+10)); o_a=$((o_exp+60)); o_b=$((o_a+AA+20)); o_age=$((o_b+AB+20)); o_c=$((o_age+10)); o_mem=$((o_c+AA+20)); o_dmem=$((o_mem+160))
wu 0 "app alone"; ./app.sh $AL alone$L
awk '{s+=$3; n++; if($3>m)m=$3; if(mn==""||$3<mn)mn=$3} END {printf "app alone: avg %.2f s over %d rounds (between %.3f and %.3f s)\n", s/n, n, mn, m}' app_alone$L.log > summary_alone$L.txt
wu $o_a "batch a"; ./batch.sh a a$L $AA $SS; ./summarize.sh a$L > summary_a$L.txt
wu $o_b "batch b"; ./batch_b.sh b$L $AB $SS; ./summarize.sh b$L > summary_b$L.txt
wu $o_c "batch c (only the application; the sessions run on the DBTrail machine)"; ./batch.sh c c$L $AA $SS; ./summarize.sh c$L > summary_c_app$L.txt
echo "$(date -u +%T) done" >> drv_build$L.log; date -u > drv_build$L.done
