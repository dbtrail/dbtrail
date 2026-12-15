#!/bin/bash
# y_vm.sh <seconds> <file>: new in test 2. The same vmstat every 2 s as in test 3, but it keeps only the columns that are used (the log is 4 times smaller):
# time, processes waiting for CPU (r), free memory in MB, swap in+out, and CPU in % of all cores: user, system, idle, waiting for disk.
cd /root/v4
echo "time runq free_mb swap us sy id wa" > $2
vmstat -t -n 2 $(( $1/2 + 1 )) | awk '$1 ~ /^[0-9]+$/ && NR>3 { printf "%s %d %d %d %d %d %d %d\n", $NF, $1, $4/1024, $7+$8, $13, $14, $15, $16; fflush() }' >> $2
