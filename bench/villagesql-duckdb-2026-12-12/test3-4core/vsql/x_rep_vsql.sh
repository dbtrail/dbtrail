#!/bin/bash
# x_rep_vsql.sh <T0> <label>: new in test 3. Repeats ONLY batches b and c with the same scripts and the same time offsets as drv_vsql.sh (b, +385 age of b, +395 c).
cd /root/v4; export HOME=/root
T0=$1; L=$2; DB=shop; AA=340; SS=300; AB=$((SS+65))
wu() { while [ $(date +%s) -lt $(( T0 + $1 )) ]; do sleep 0.2; done; echo "$(date -u +%T) +$1 $2" >> x_rep_vsql$L.log; }
wu 0 "sample b + export b at +15"; ./x_mem.sh mem_origin_start$L.txt; vmstat -t 2 $(( (AB+30+AA+6)/2 )) > vmstat_origin$L.txt &
./sample.sh $AB b$L & SP=$!; sleep 15; ./10_export.sh b$L $DB; wait $SP
wu $((AB+20)) "age b"; ./12_age_b.sh $DB $L
wu $((AB+30)) "sample c"; ./sample.sh $AA c$L
wait; ./x_mem.sh mem_origin_end$L.txt
tail -200 /home/ubuntu/.villagesql/mysql.log | cut -c1-300 > mysqld_error_log_tail$L.txt
echo "$(date -u +%T) done" >> x_rep_vsql$L.log; date -u > x_rep_vsql$L.done
