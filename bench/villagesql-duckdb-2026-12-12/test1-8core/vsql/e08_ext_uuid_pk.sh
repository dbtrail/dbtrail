#!/bin/bash
# e08_ext_uuid_pk.sh: a table whose PRIMARY KEY is of type UUID, created while capture is running, plus one more change in the ordinary table and in shop.
cd /root/v4; export HOME=/root
{ date -u
mysql ext -t -vv <<'SQL' | grep -v -E '^(Bye|--------------)$'
CREATE TABLE events (id UUID PRIMARY KEY, label VARCHAR(50));
INSERT INTO events VALUES ('ffffffff-eeee-4ddd-8ccc-bbbbbbbbbbbb','signup'), (UUID_V7(),'login');
UPDATE events SET label = 'signup!' WHERE id = 'ffffffff-eeee-4ddd-8ccc-bbbbbbbbbbbb';
INSERT INTO plain VALUES (5,'five',50);
INSERT INTO shop.orders (customer_id, created_at, status, country, amount) VALUES (1, NOW(), 'pending', 'CO', 1.23);
SELECT * FROM events;
SELECT * FROM plain ORDER BY id;
SELECT MAX(id), COUNT(*) FROM shop.orders;
SQL
date -u; } > e08_ext_uuid_pk.log 2>&1
