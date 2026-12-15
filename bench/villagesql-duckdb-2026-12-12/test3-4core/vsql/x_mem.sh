#!/bin/bash
# x_mem.sh <file>: new in test 3. A snapshot of the source's memory: machine memory, swap, mysqld memory, and whether the system killed anything.
cd /root/v4; PID=$(pgrep -f prebuilt/bin/mysqld | head -1)
{ date -u; echo "nproc $(nproc)"; free -m; echo "swap devices: $(swapon --show --noheadings | wc -l)"; grep -E 'SwapTotal|SwapFree' /proc/meminfo
echo "mysqld pid $PID"; grep -E 'VmHWM|VmRSS|VmSwap' /proc/$PID/status; ps -o etimes= -p $PID | awk '{print "mysqld running for " $1 " s"}'
echo "oom lines in dmesg: $(dmesg | grep -c -i -E 'out of memory|oom-kill|killed process')"; dmesg | grep -i -E 'out of memory|oom-kill|killed process' | tail -5; } > $1 2>&1
