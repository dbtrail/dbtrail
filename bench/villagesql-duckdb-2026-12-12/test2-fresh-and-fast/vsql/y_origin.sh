#!/bin/bash
# y_origin.sh <T0> <label> <alone|b|c> <seconds> [database]: new in test 2. What the VillageSQL machine records during a batch that starts at Unix second T0:
# the mysqld process every 2 s (sample.sh, unchanged), the machine's CPU (y_vm.sh), and a memory snapshot before and after (x_mem.sh).
# In batch b it also exports the database to Parquet at 15 s (10_export.sh; with the 45 s wait in y_batch.sh this lands 30 s before the first report) and at the end compares file and table (12_age_b.sh).
cd /root/v4; export HOME=/root; T0=$1; T=$2; K=$3; D=$4; DB=${5:-shop}
while [ $(date +%s) -lt $T0 ]; do sleep 0.2; done
./x_mem.sh mem_origin_start_$T.txt
./y_vm.sh $D vm_origin_$T.txt & ./sample.sh $D $T &
[ $K = b ] && { sleep 15; ./10_export.sh $T $DB; }
wait
[ $K = b ] && ./12_age_b.sh $DB _$T
./x_mem.sh mem_origin_end_$T.txt
date -u > y_origin_$T.done
