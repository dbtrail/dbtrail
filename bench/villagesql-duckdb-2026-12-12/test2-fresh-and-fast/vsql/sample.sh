#!/bin/bash
# sample.sh <seconds> <label> [pattern]: every 2 s, the CPU (% of one core) and resident memory (MB) of the process.
cd /root/v4; PAT=${3:-prebuilt/bin/mysqld}; PID=$(pgrep -f "$PAT" | head -1); T=$(getconf CLK_TCK); end=$(( $(date +%s) + $1 ))
p=$(awk '{print $14+$15}' /proc/$PID/stat); echo "time cpu_pct rss_mb" > sample_$2.txt
while [ $(date +%s) -lt $end ]; do sleep 2; c=$(awk '{print $14+$15}' /proc/$PID/stat); r=$(awk '/VmRSS/{printf "%d", $2/1024}' /proc/$PID/status)
  echo "$(date -u +%T) $(( (c - p) * 100 / T / 2 )) $r" >> sample_$2.txt; p=$c; done
awk 'NR>1{ if($2>mc)mc=$2; if($3>mr)mr=$3; s+=$2; n++ } END { printf "summary: cpu avg %d%% peak %d%% (100%% = one core), rss peak %d MB, %d samples\n", s/n, mc, mr, n }' sample_$2.txt >> sample_$2.txt
