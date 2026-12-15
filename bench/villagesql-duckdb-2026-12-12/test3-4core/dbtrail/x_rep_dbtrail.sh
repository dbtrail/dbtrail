#!/bin/bash
# x_rep_dbtrail.sh <T0> <label>: new in test 3. Repeats ONLY batch c on the DBTrail machine, with the same scripts and time offsets as drv_dbtrail.sh.
cd /root/v4; export HOME=/root
T0=$1; L=$2; DB=shop; AA=340; SS=300; AB=$((SS+65)); o_c=$((AB+30))
wu() { while [ $(date +%s) -lt $(( T0 + $1 )) ]; do sleep 0.2; done; echo "$(date -u +%T) +$1 $2" >> x_rep_dbtrail$L.log; }
wu $o_c "batch c"; ./batch_c.sh c$L $SS $DB &
wu $((o_c+25)) "age start (5 samples)"; ./d10_age.sh c_start$L $DB 5
wu $((o_c+87)) "age mid (10 samples)"; ./d10_age.sh c$L $DB 10
wu $((o_c+SS-25)) "age end (5 samples)"; ./d10_age.sh c_end$L $DB 5
wait
mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $DB $DB -t -e "SHOW ROUTER STATUS" > router_status_after_c$L.txt 2>&1
./summarize_c.sh c$L > summary_c$L.txt 2>&1
./x_fin_dbtrail.sh $L
echo "$(date -u +%T) done" >> x_rep_dbtrail$L.log; date -u > x_rep_dbtrail$L.done
