#!/bin/bash
# e06_ext_setup.sh: installs the two type extensions and builds the "ext" database and the "ctl" database (control: one ordinary table only).
# Both databases are created BEFORE either server is added to DBTrail, so that no later CREATE TABLE names "plain".
cd /root/v4; export HOME=/root
{ date -u
mysql -t -vv <<'SQL' 2>&1 | grep -v -E '^(Bye|--------------)$'
INSTALL EXTENSION vsql_uuid;
INSTALL EXTENSION vsql_network_address;
SELECT * FROM INFORMATION_SCHEMA.EXTENSIONS;
CREATE DATABASE ext;
USE ext;
CREATE TABLE plain (id INT PRIMARY KEY, label VARCHAR(40), n INT);
INSERT INTO plain VALUES (1,'one',10),(2,'two',20),(3,'three',30);
CREATE TABLE devices (id INT PRIMARY KEY, u UUID, ip INET, label VARCHAR(40));
INSERT INTO devices VALUES
 (1,'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11','192.168.1.10','router'),
 (2,'c0c1c2c3-d4d5-46d7-98d9-dadbdcdddedf','10.0.0.7','switch'),
 (3,'01234567-89ab-7def-8123-456789abcdef','::1','laptop');
SELECT * FROM devices;
SELECT id, uuid_version(u) FROM devices;
SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='ext' AND TABLE_NAME='devices';
SHOW CREATE TABLE devices;
CREATE DATABASE ctl;
CREATE TABLE ctl.plain (id INT PRIMARY KEY, label VARCHAR(40), n INT);
INSERT INTO ctl.plain VALUES (1,'one',10),(2,'two',20),(3,'three',30);
SQL
mysql <<'SQL'
GRANT SELECT, SHOW VIEW ON ext.* TO 'dbtrail'@'%';
GRANT SELECT, SHOW VIEW ON ctl.* TO 'dbtrail'@'%';
GRANT SELECT ON ext.* TO 'shop_fwd'@'%';
GRANT SELECT ON ctl.* TO 'shop_fwd'@'%';
GRANT ALL ON ext.* TO 'app'@'%';
GRANT ALL ON ctl.* TO 'app'@'%';
SQL
echo "grants exit $?"
date -u; echo EXT_SETUP_DONE; } > e06_ext_setup.log 2>&1
