#!/bin/bash
# e07_ext_dml.sh: changes after the first copy, in the table with extension types and in the ordinary table, and what ends up in the binlog.
cd /root/v4; export HOME=/root
{ date -u; mysql -N -e "SHOW BINARY LOG STATUS" | cut -f1,2 > binpos_before.txt; cat binpos_before.txt
mysql ext -t -vv <<'SQL' | grep -v -E '^(Bye|--------------)$'
INSERT INTO devices VALUES (4,'ffffffff-eeee-4ddd-8ccc-bbbbbbbbbbbb','172.16.5.4','printer');
UPDATE devices SET label = 'core switch' WHERE id = 2;
UPDATE devices SET u = '11111111-2222-4333-8444-555555555555' WHERE id = 1;
DELETE FROM devices WHERE id = 3;
INSERT INTO plain VALUES (4,'four',40);
UPDATE plain SET n = 21 WHERE id = 2;
DELETE FROM plain WHERE id = 3;
SELECT * FROM devices ORDER BY id;
SELECT * FROM plain ORDER BY id;
SQL
F=$(cut -f1 binpos_before.txt); POS=$(cut -f2 binpos_before.txt)
echo "== mysqlbinlog --start-position=$POS -vv --print-table-metadata $F (ext.devices only)"
mysqlbinlog --start-position=$POS -vv --print-table-metadata --base64-output=DECODE-ROWS /home/ubuntu/.villagesql/data/$F > binlog_ext.txt 2>&1
grep -n -A28 'Table_map: `ext`.`devices`' binlog_ext.txt | grep -v -E '^[0-9]+-(# at|#26|SET|/\*)' | head -75
date -u; } > e07_ext_dml.log 2>&1
