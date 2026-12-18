#!/bin/bash
# After the test, on the DBTrail machine: the port's status and the services' log.
set -u
OUT=${OUT:-/root/pgtt}
sudo DO_NOT_TRACK=1 dbtrail port connect shop -X -e -c '\timing on' -c 'SHOW dbtrail.router_status' > "$OUT/08-router-status.log" 2>&1
journalctl -u bintrail-console -u bintrail-pg-router --since '<start of the test, UTC>' --no-pager -o short-iso > "$OUT/08-journal.log" 2>&1
