#!/bin/bash
# drv_dbtrail.sh <T0> <database> <label> <AL> <AA> <SS>: the run schedule on the DBTrail machine (same numbers as drv_vsql.sh and drv_build.sh).
cd /root/v4; export HOME=/root
T0=$1; DB=$2; L=$3; AL=$4; AA=$5; SS=$6; AB=$((SS+65))
wu() { while [ $(date +%s) -lt $(( T0 + $1 )) ]; do sleep 0.2; done; echo "$(date -u +%T) +$1 $2" >> drv_dbtrail$L.log; }
o_exp=$((AL+10)); o_a=$((o_exp+60)); o_b=$((o_a+AA+20)); o_age=$((o_b+AB+20)); o_c=$((o_age+10)); o_mem=$((o_c+AA+20)); o_dmem=$((o_mem+160))
wu $((o_a+24)) "d9 copy only (during batch a)"; ./d9_reports_copy_only.sh $DB $L
wu $o_c "batch c"; ./batch_c.sh c$L $SS $DB &
if [ $SS -ge 300 ]; then
  wu $((o_c+25)) "age start (5 samples)"; ./d10_age.sh c_start$L $DB 5
  wu $((o_c+87)) "age mid (10 samples)"; ./d10_age.sh c$L $DB 10
  wu $((o_c+SS-25)) "age end (5 samples)"; ./d10_age.sh c_end$L $DB 5
else
  wu $((o_c+25)) "age (3 samples)"; ./d10_age.sh c$L $DB 3
fi
wait
mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $DB $DB -t -e "SHOW ROUTER STATUS" > router_status_after_c$L.txt 2>&1
./summarize_c.sh c$L > summary_c$L.txt 2>&1
wu $o_dmem "d11 memory"; ./d11_memory.sh $DB $L
{ echo "== journalctl -u bintrail-console -u bintrail-router: number of level=WARN or level=ERROR lines, and the last 40"
journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso 2>&1 | grep -E 'level=(WARN|ERROR)' | grep -v -i -E 'passw|token|secret|bfp_|dsn' | cut -c1-400 > /tmp/w.txt; wc -l < /tmp/w.txt; tail -40 /tmp/w.txt; } > dbtrail_service_warnings$L.txt 2>&1
echo "$(date -u +%T) done" >> drv_dbtrail$L.log; date -u > drv_dbtrail$L.done
