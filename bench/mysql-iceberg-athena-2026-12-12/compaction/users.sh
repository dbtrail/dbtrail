#!/bin/bash
# users.sh <schema>: DBTrail's account on the source (same grants as ../main/addserver.sh minus the RDS-only ones). Password from /root/c/dbtrailpw, never printed.
cd /root/c; export HOME=/root; S=$1
mysql <<SQL
CREATE USER IF NOT EXISTS 'dbtrail'@'%' IDENTIFIED BY '$(cat dbtrailpw)';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';
GRANT SELECT, SHOW VIEW ON $S.* TO 'dbtrail'@'%';
GRANT LOCK TABLES, PROCESS ON *.* TO 'dbtrail'@'%';
SQL
echo "users exit $?" >> logs/users.log; mysql -N -e "SELECT VERSION(), @@log_bin, @@binlog_format, @@binlog_row_image, @@server_id, @@gtid_mode" >> logs/users.log
