#!/bin/bash
# x_guard.sh <T0> <label> <AL> <AA> <SS>: new in test 3. It changes no measurement. It runs next to drv_vsql.sh.
# It samples the TOTAL CPU of the source machine (vmstat every 2 s, from the application-alone step to the end of batch c) and takes the memory snapshot before and after,
# and stops drv_vsql.sh when batch c ends (test 3 left out the memory test of test 1).
cd /root/v4; export HOME=/root
T0=$1; L=$2; AL=$3; AA=$4; SS=$5; AB=$((SS+65)); END=$(( AL+10+60+AA+20+AB+20+10+AA ))
while [ $(date +%s) -lt $T0 ]; do sleep 0.2; done
./x_mem.sh mem_origin_start$L.txt
vmstat -t 2 $(( (END+6)/2 )) > vmstat_origin$L.txt
pkill -f drv_vsql.sh; echo "$(date -u +%T) drv_vsql.sh stopped before the memory test (not part of test 3)" >> drv_vsql$L.log
./x_mem.sh mem_origin_end$L.txt
tail -200 /home/ubuntu/.villagesql/mysql.log | cut -c1-300 > mysqld_error_log_tail$L.txt
date -u > x_guard$L.done
