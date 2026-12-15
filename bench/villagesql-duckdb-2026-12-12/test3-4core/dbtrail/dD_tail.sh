#!/bin/bash
# dD_tail.sh <label>: part D. The service log lines that say why a table is read without its recent changes ("has no tail"), the lines of the
# replica rewrite plan, and the replica state of each server, to place the warning "cannot all be laid over the snapshot now" in time.
cd /root/v4; export HOME=/root
F="grep -v -i -E passw|bfp_|token|secret|dsn"
{ date -u; dbtrail --version; echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-200
echo "== log: number of 'has no tail' lines, and each distinct reason with its first and last time"
journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso 2>&1 | grep 'has no tail' | $F > /tmp/nt.txt; wc -l < /tmp/nt.txt
awk '{ t=$1; tb=""; r=""; for(i=1;i<=NF;i++){ if($i ~ /^table=/) tb=$i } ; p=index($0,"reason="); r=substr($0,p,140); k=tb" "r; if(!(k in f)) f[k]=t; l[k]=t; c[k]++ } END { for(k in c) print c[k], f[k], l[k], k }' /tmp/nt.txt | sort -k2 | cut -c1-400
echo "== first 6 and last 6 'has no tail' lines"; head -6 /tmp/nt.txt | cut -c1-600; tail -6 /tmp/nt.txt | cut -c1-600
echo "== rewrite plan lines (snapshot schedule), last 30"
journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso 2>&1 | grep -E 'snapshot schedule' | $F | cut -c1-500 | tail -30
date -u; } > dD_tail_$1.log 2>&1
