#!/bin/bash
# pscheck.sh <tag>: what `ps` shows while the --every loop runs. Lines that name a password, token, secret or DSN are NOT printed, only counted.
cd /root/l2
{ echo "== $(date -u +%FT%TZ) ps -eo pid,ppid,user,args | grep -E 'bintrail|dbtrail'  (the daemon's own lines included)"
ps -eo pid,ppid,user,args | grep -E 'bintrail|dbtrail' | grep -v -E 'grep|pscheck|exportloop.sh' > /tmp/ps.$$
grep -v -i -E 'passw|token|secret|bfp_|dsn' /tmp/ps.$$ | cut -c1-400
echo "lines hidden by the secrets filter (passw|token|secret|bfp_|dsn): $(grep -c -i -E 'passw|token|secret|bfp_|dsn' /tmp/ps.$$)"
echo "lines with '@tcp(' or 'mysql://' (the shape of a connection string): $(grep -c -E '@tcp\(|mysql://' /tmp/ps.$$)"
rm -f /tmp/ps.$$
for p in $(pgrep -x bintrail); do echo "-- pid $p ($(cat /proc/$p/comm)): names (only names) of BINTRAIL_/AWS_ variables in its environment:"
  tr '\0' '\n' < /proc/$p/environ | cut -d= -f1 | grep -E '^(BINTRAIL_|AWS_|DO_NOT)' | tr '\n' ' '; echo; done; } >> logs/ps_$1.log 2>&1
