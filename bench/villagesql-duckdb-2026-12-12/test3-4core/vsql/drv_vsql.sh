#!/bin/bash
# drv_vsql.sh <T0> <database> <label> <AL> <AA> <SS>: the run schedule on the VillageSQL machine. T0 = start time in Unix seconds, shared by the three machines.
# AL = seconds of the application alone. AA = seconds of the application in batches a and c. SS = seconds of the report sessions. Long run in test 1: 60 340 300.
cd /root/v4; export HOME=/root
T0=$1; DB=$2; L=$3; AL=$4; AA=$5; SS=$6; AB=$((SS+65))
wu() { while [ $(date +%s) -lt $(( T0 + $1 )) ]; do sleep 0.2; done; echo "$(date -u +%T) +$1 $2" >> drv_vsql$L.log; }
o_exp=$((AL+10)); o_a=$((o_exp+60)); o_b=$((o_a+AA+20)); o_age=$((o_b+AB+20)); o_c=$((o_age+10)); o_mem=$((o_c+AA+20)); o_dmem=$((o_mem+160))
wu 0 "sample app_alone"; ./sample.sh $AL app_alone$L
wu $o_exp "export test + reports duckdb"; ./10_export.sh test$L $DB; ./11_reports_duckdb.sh $DB $L
wu $o_a "sample a"; ./sample.sh $AA a$L
wu $o_b "sample b + export b at +15"; ./sample.sh $AB b$L & sleep 15; ./10_export.sh b$L $DB; wait
wu $o_age "age b"; ./12_age_b.sh $DB $L
wu $o_c "sample c"; ./sample.sh $AA c$L
wu $o_mem "memory"; ./13_memory.sh $L
wu $o_dmem "sample during dbtrail mem"; ./sample.sh 90 during_dbtrail_mem$L
echo "$(date -u +%T) done" >> drv_vsql$L.log; date -u > drv_vsql$L.done
