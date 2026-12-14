#!/bin/bash
# addserver.sh <schema>: DBTrail's account on MySQL, add the server (copy only, no forwarding), first copy. Runs on the DBTrail box.
cd /root/l2; export HOME=/root DO_NOT_TRACK=1
S=$1; HOST=$(awk -F= '/^host/{print $2}' /root/.my.cnf)
[ -f dbtrailpw ] || ( umask 077; openssl rand -hex 16 > dbtrailpw )
{ date -u
mysql -e "CALL mysql.rds_set_configuration('binlog retention hours', 48)"
mysql <<SQL
CREATE USER IF NOT EXISTS 'dbtrail'@'%' IDENTIFIED BY '$(cat dbtrailpw)';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';
GRANT SELECT, SHOW VIEW ON $S.* TO 'dbtrail'@'%';
GRANT LOCK TABLES, PROCESS ON *.* TO 'dbtrail'@'%';
GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';
SQL
echo "== dbtrail server add -h <rds host> -u dbtrail --password-stdin --name $S --schemas $S --no-forward"
dbtrail server add -h $HOST -u dbtrail --password-stdin --name $S --schemas $S --no-forward < dbtrailpw 2>&1 | sed 's/bfp_[A-Za-z0-9_-]*/bfp_XXXX/g' | grep -v -i passw
echo "exit ${PIPESTATUS[0]}"; dbtrail server list 2>&1 | cut -c1-200
echo "== dbtrail snapshot run $S"; date -u +%T
time dbtrail snapshot run $S 2>&1
date -u; echo ADD_DONE; } > logs/addserver_$S.log 2>&1
