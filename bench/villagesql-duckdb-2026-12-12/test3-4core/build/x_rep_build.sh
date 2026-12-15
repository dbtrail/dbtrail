#!/bin/bash
# x_rep_build.sh <T0> <label>: new in test 3. Repeats ONLY batches b and c (the application, and the sessions of b) with the same scripts and time offsets as drv_build.sh.
cd /root/v4; export HOME=/root
T0=$1; L=$2; export DB=shop; AA=340; SS=300; AB=$((SS+65))
wu() { while [ $(date +%s) -lt $(( T0 + $1 )) ]; do sleep 0.2; done; echo "$(date -u +%T) +$1 $2" >> x_rep_build$L.log; }
wu 0 "batch b"; ./batch_b.sh b$L $AB $SS; ./summarize.sh b$L > summary_b$L.txt
wu $((AB+30)) "batch c (only the application)"; ./batch.sh c c$L $AA $SS; ./summarize.sh c$L > summary_c_app$L.txt
echo "$(date -u +%T) done" >> x_rep_build$L.log; date -u > x_rep_build$L.done
