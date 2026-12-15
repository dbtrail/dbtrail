#!/bin/bash
# Test 3 (4-core, 8 GB source): innodb_buffer_pool_size 4G instead of 8G. The rest as in test 1 (innodb_redo_log_capacity 4G, secure_file_priv), root access through a mode 600 file, and the users.
# The passwords are generated here and never printed.
export HOME=/root; cd /root/v4
B=/home/ubuntu/.villagesql/prebuilt/bin
for p in mysql mysqladmin mysqlbinlog; do ln -sf $B/$p /usr/local/bin/$p; done
umask 077
printf '[client]\nuser=root\npassword=%s\nsocket=/home/ubuntu/.villagesql/mysql.sock\n' "$(awk -F': *' '/^Root Password:/{print $2; exit}' /home/ubuntu/.villagesql/credentials.txt)" > /root/.my.cnf
openssl rand -hex 16 > dbtrailpw; openssl rand -hex 16 > fwdpw; openssl rand -hex 16 > apppw; cat dbtrailpw fwdpw apppw > pws; chmod 600 dbtrailpw fwdpw apppw pws /root/.my.cnf
umask 022
{ date -u
mkdir -p /home/ubuntu/export; chown ubuntu:ubuntu /home/ubuntu/export
cat > /home/ubuntu/.my.cnf <<'CNF'
[mysqld]
innodb_buffer_pool_size=4G
innodb_redo_log_capacity=4G
secure_file_priv=/home/ubuntu/export
CNF
chown ubuntu:ubuntu /home/ubuntu/.my.cnf
mysqladmin shutdown; sleep 5
sudo -u ubuntu -H $B/mysqld --datadir=/home/ubuntu/.villagesql/data --socket=/home/ubuntu/.villagesql/mysql.sock --port=3306 --pid-file=/home/ubuntu/.villagesql/mysql.pid --log-error=/home/ubuntu/.villagesql/mysql.log --vsql_allow_preview_extensions=ON --daemonize
sleep 8
mysql -e "select version(), @@innodb_buffer_pool_size, @@innodb_redo_log_capacity, @@secure_file_priv, @@log_bin, @@gtid_mode, @@binlog_row_metadata"
mysql <<SQL
CREATE USER 'dbtrail'@'%' IDENTIFIED BY '$(cat dbtrailpw)';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';
GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'%';
GRANT SELECT, SHOW VIEW ON shop.* TO 'dbtrail'@'%';
GRANT SELECT, SHOW VIEW ON small.* TO 'dbtrail'@'%';
CREATE USER 'shop_fwd'@'%' IDENTIFIED BY '$(cat fwdpw)';
GRANT SELECT ON shop.* TO 'shop_fwd'@'%';
GRANT SELECT ON small.* TO 'shop_fwd'@'%';
CREATE USER 'app'@'%' IDENTIFIED BY '$(cat apppw)';
GRANT ALL ON shop.* TO 'app'@'%';
GRANT ALL ON small.* TO 'app'@'%';
SQL
echo "users exit $?"
echo RESTART_DONE; } > 02_restart_tuned.log 2>&1
