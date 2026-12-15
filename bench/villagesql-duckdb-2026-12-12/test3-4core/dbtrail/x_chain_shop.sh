#!/bin/bash
# x_chain_shop.sh: new in test 3 (does what chain3.sh did in test 1, without waiting for the small test, which had already ended): add shop and take its first copy,
# the part D log of the small server, remove the small server, and the two shop reports through the port.
cd /root/v4; export HOME=/root DO_NOT_TRACK=1
./d2_add.sh shop shop
./dD_tail.sh small
{ date -u; echo "== dbtrail server remove small --yes"; dbtrail server remove small --yes 2>&1 | grep -v -i -E 'passw|token|secret|bfp_|dsn'; echo "exit ${PIPESTATUS[0]}"; echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-220; date -u; } > d8_remove_small.log 2>&1
./d3_reports_port.sh shop
date -u > x_chain_shop.done
