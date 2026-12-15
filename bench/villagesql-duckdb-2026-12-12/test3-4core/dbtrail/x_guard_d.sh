#!/bin/bash
# x_guard_d.sh <T0> <label> <AL> <AA> <SS>: new in test 3. Stops drv_dbtrail.sh after the batch c summary (test 3 left out the memory test of test 1) and saves the service warnings.
cd /root/v4; export HOME=/root
T0=$1; L=$2; AL=$3; AA=$4; SS=$5; AB=$((SS+65)); END=$(( AL+10+60+AA+20+AB+20+10+AA ))
while [ $(date +%s) -lt $(( T0 + END + 60 )) ]; do sleep 1; done
pkill -f drv_dbtrail.sh; echo "$(date -u +%T) drv_dbtrail.sh stopped before the memory test (not part of test 3)" >> drv_dbtrail$L.log
./x_fin_dbtrail.sh $L
date -u > x_guard_d$L.done
