#!/bin/bash
# dj_journal.sh <since>: warnings and errors of the DBTrail services since the extension-types part began, the lines that say "left out", the lines of the replica rewrite plan,
# the lines that say why a table is read without its recent changes ("tail"), and the per-minute status lines of capture.
cd /root/v4; export HOME=/root
F="grep -v -i -E passw|bfp_|token|secret|dsn"
{ date -u; echo "== journalctl -u bintrail-console -u bintrail-router since $1: level=WARN or level=ERROR lines, and the lines that say 'left out'"
journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso --since "$1" 2>&1 | grep -E 'level=(WARN|ERROR)|left out' | grep -v -E 'how far behind' | $F | cut -c1-1300
echo "== lines about 'tail' (why a table is read without its recent changes) and the rewrite plan (snapshot schedule)"
journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso --since "$1" 2>&1 | grep -E 'has no tail|snapshot schedule' | grep -v 'table deltas are ON' | $F | cut -c1-700 | tail -80
echo "== per-minute status lines of capture (msg=status)"
journalctl -u bintrail-console --no-pager -o short-iso --since "$1" 2>&1 | grep 'msg=status' | grep 'service=capture' | $F | cut -c1-500
date -u; } > dj_journal.log 2>&1
