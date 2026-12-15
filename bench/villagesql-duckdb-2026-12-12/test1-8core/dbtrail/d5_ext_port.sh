#!/bin/bash
# d5_ext_port.sh <label>: what the port shows for the "ext" database, with normal routing (user ext) and replica only (user ext@copy). Labels: 1_first_copy, 2_after_dml.
cd /root/v4; export HOME=/root
{ date -u
for U in ext ext@copy; do P="mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $U ext -t --show-warnings -f"
echo "################ port user: $U"
$P -vv 2>&1 <<'SQL' | grep -v -E '^(Bye|--------------)$' | cut -c1-260
SHOW TABLES;
DESCRIBE devices;
SELECT * FROM devices ORDER BY id;
SELECT id, HEX(u) AS hex_u, LENGTH(u) AS len_u, HEX(ip) AS hex_ip FROM devices ORDER BY id;
SELECT id, label FROM devices WHERE u = 'c0c1c2c3-d4d5-46d7-98d9-dadbdcdddedf';
SELECT id, uuid_version(u) FROM devices ORDER BY id;
SELECT UUID_V7() AS new_uuid;
SELECT * FROM plain ORDER BY id;
SQL
done; date -u; } > d5_ext_port_$1.log 2>&1
