#!/bin/bash
# x_fin_dbtrail.sh <label>: new in test 3. The final block of drv_dbtrail.sh (service warnings and errors) without the memory test, plus the machine's memory.
cd /root/v4; export HOME=/root; L=$1
{ echo "== journalctl -u bintrail-console -u bintrail-router: number of level=WARN or level=ERROR lines, and the last 40"
journalctl -u bintrail-console -u bintrail-router --no-pager -o short-iso 2>&1 | grep -E 'level=(WARN|ERROR)' | grep -v -i -E 'passw|token|secret|bfp_|dsn' | cut -c1-400 > /tmp/w.txt; wc -l < /tmp/w.txt; tail -40 /tmp/w.txt
echo "== free -m"; free -m; echo "oom lines in dmesg: $(dmesg | grep -c -i -E 'out of memory|oom-kill|killed process')"; echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-220; date -u; } > dbtrail_service_warnings$L.txt 2>&1
