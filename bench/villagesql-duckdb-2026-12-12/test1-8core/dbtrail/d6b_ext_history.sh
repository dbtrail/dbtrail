#!/bin/bash
# d6b_ext_history.sh: the history of the ordinary table through the port again, with the window starting at 14:00:00 (in d6 the 20-minute window reached into the hour before the server was added, and the port refused it).
cd /root/v4; export HOME=/root
W1='2026-12-12 14:00:00'; W2=$(date -u -d '+1 min' '+%F %T')
{ date -u
P="mysql --defaults-file=/root/.config/dbtrail/port.cnf -u ext ext -t --show-warnings -f -vv"
for q in "SELECT * FROM _diff.plain BETWEEN '$W1' AND '$W2' WHERE id = 2" "SELECT * FROM _diff.plain BETWEEN '$W1' AND '$W2' WHERE id = 3" "SELECT * FROM _diff.plain BETWEEN '$W1' AND '$W2' WHERE id = 4" "SELECT * FROM _diff.devices BETWEEN '$W1' AND '$W2' WHERE id = 4"; do
$P -e "$q" 2>&1 | grep -v -E '^(Bye|--------------)$' | cut -c1-700; done
date -u; } > d6b_ext_history.log 2>&1
