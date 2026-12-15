#!/bin/bash
# c_m.sh <label> <max_seconds> <server...>: THE MEASUREMENT of part C (replica lag).
# One insert into the ordinary table "plain" of each server (on the source, as user app). Then, every 2 s, the replica of each one is asked
# (as user <server>@copy on port 3309) whether it has the row yet. It records the seconds until the row shows up, and the warnings (SHOW WARNINGS) in the answer.
cd /root/v4; export HOME=/root
L=$1; MAX=$2; shift 2; ID=$(( $(date +%s) % 1000000 + 1000 ))
PORT="mysql --defaults-file=/root/.config/dbtrail/port.cnf"
{ echo "== $L: insert into plain (id=$ID) of: $*"
for S in "$@"; do mysql --defaults-file=bench.cnf -e "INSERT INTO $S.plain VALUES ($ID,'$L',1)"; done
T0=$(date +%s.%N); echo "inserts done $(date -u +%T.%3N)"
declare -A snap
pending="$*"
while [ -n "$pending" ]; do
  el=$(echo "$(date +%s.%N) - $T0" | bc); eli=${el%.*}; eli=${eli:-0}
  [ $eli -ge $MAX ] && break
  np=""
  for S in $pending; do
    out=$($PORT -u $S@copy $S -N --show-warnings -e "SELECT COUNT(*) FROM plain WHERE id=$ID" 2>&1)
    n=$(echo "$out" | head -1)
    if [ "$n" = "1" ]; then echo "SEEN $S after $(echo "$(date +%s.%N) - $T0" | bc | cut -c1-6) s ($(date -u +%T)) | $(echo "$out" | tail -n +2 | tr '\n' ' ' | cut -c1-600)"
    else np="$np $S"
      for mark in 0 12 60 180 300; do k="$S$mark"; if [ $eli -ge $mark ] && [ -z "${snap[$k]}" ]; then snap[$k]=1; echo "NOT YET $S after $eli s ($(date -u +%T)) | $(echo "$out" | tail -n +2 | tr '\n' ' ' | cut -c1-700)"; fi; done
    fi
  done
  pending=$(echo $np); [ -n "$pending" ] && sleep 2
done
for S in $pending; do echo "NOT SEEN $S in $MAX s"; done
echo "end $(date -u +%T)"; echo M_DONE; } > c_m_$L.log 2>&1
