#!/bin/bash
# c_run.sh: part C. Rounds every 65 s (or as soon as the previous one ends, if it took longer). In odd rounds it first WRITES to the left-out table
# (ext.devices: one insert and one update) and measures 5 s later. In even rounds it measures without writing to that table again. Each round: c_m.sh with the servers ext
# (it has the left-out table) and ctl (control, no left-out table). It stops after 7 or more rounds and at least 400 s. Hard limit: 25 minutes.
cd /root/v4; export HOME=/root DO_NOT_TRACK=1
W="mysql --defaults-file=bench.cnf -vv -t"
G() { grep -v -E '^(Bye|--------------)$'; }
T0=$(date +%s); k=0
{ echo "== part C, start $(date -u +%T)"; dbtrail --version; dbtrail server list 2>&1 | cut -c1-200; } > c_run.log 2>&1
while :; do k=$((k+1)); el=$(( $(date +%s) - T0 ))
  if [ $((k % 2)) = 1 ]; then { echo "== round $k (+$el s): write to the left-out table ext.devices"; date -u +%T.%3N
     $W -e "INSERT INTO ext.devices VALUES ($((100+k)),UUID_V7(),'10.9.0.$k','c$k'); UPDATE ext.devices SET label='core $k' WHERE id=2" 2>&1 | G; date -u +%T.%3N; } > c_w_$k.log 2>&1; sleep 5
  else echo "== round $k (+$el s, $(date -u +%T)): no write to the left-out table" > c_w_$k.log; fi
  echo "$(date -u +%T) +$(( $(date +%s) - T0 )) round $k measures" >> c_run.log
  ./c_m.sh c$k 330 ext ctl
  el=$(( $(date +%s) - T0 ))
  [ $k -ge 7 ] && [ $el -ge 400 ] && break
  [ $el -ge 1500 ] && break
  nxt=$(( k * 65 )); while [ $(( $(date +%s) - T0 )) -lt $nxt ]; do sleep 1; done
done
echo "$(date -u +%T) end, $k rounds" >> c_run.log
grep -h -E '^(== |inserts|SEEN|NOT YET|NOT SEEN)' c_m_c*.log > c_summary.txt
date -u > c_run.done
