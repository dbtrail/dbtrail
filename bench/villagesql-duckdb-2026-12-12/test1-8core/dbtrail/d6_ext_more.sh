#!/bin/bash
# d6_ext_more.sh: history (_diff, _flashback, _snapshot) of the left-out table and of the ordinary table, one statement at a time. Then a heavy report and a light query with extension functions, as shop and as shop@copy.
cd /root/v4; export HOME=/root
W1=$(date -u -d '-20 min' '+%F %T'); W2=$(date -u -d '+1 min' '+%F %T')
{ date -u
P="mysql --defaults-file=/root/.config/dbtrail/port.cnf -u ext ext -t --show-warnings -f -vv"
for q in "SELECT * FROM _diff.devices BETWEEN '$W1' AND '$W2' WHERE id = 1" "SELECT * FROM _diff.devices BETWEEN '$W1' AND '$W2' WHERE id = 4" "SELECT * FROM _diff.plain BETWEEN '$W1' AND '$W2' WHERE id = 2" "SELECT * FROM _diff.plain BETWEEN '$W1' AND '$W2' WHERE id = 3" "SELECT * FROM _diff.plain BETWEEN '$W1' AND '$W2' WHERE id = 4" "SELECT * FROM _flashback.devices AS OF '$W1'" "SELECT * FROM _snapshot.devices AS OF '$W1'"; do
$P -e "$q" 2>&1 | grep -v -E '^(Bye|--------------)$' | cut -c1-700; done
for U in shop shop@copy; do
P="mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $U shop -t --show-warnings -f -vv"
echo "== heavy report with an extension function, port user: $U"
s=$(date +%s.%N)
$P -e "SELECT c.tier, COUNT(*) AS orders, MAX(uuid_version(UUID_V7())) AS v FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.tier ORDER BY 1" 2>&1 | grep -v -E '^(Bye|--------------)$'
echo "took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s"
echo "== light query with an extension function, port user: $U"
$P -e "SELECT UUID_V7() AS new_uuid; SELECT uuid_version(UUID_V7()) AS v" 2>&1 | grep -v -E '^(Bye|--------------)$'
done
echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-200
for S in ext ctl; do echo "== dbtrail snapshot status $S"; dbtrail snapshot status $S 2>&1 | head -12; done
date -u; } > d6_ext_more.log 2>&1
