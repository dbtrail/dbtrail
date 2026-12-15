#!/bin/bash
# c_x.sh <label>: for each server, what capture recorded as skipped changes (stream_state.capture_skips in the history store), what the history store holds,
# the left-out tables and the state of the replica. The history store password is used without showing it (mode 600 file) and the output is filtered.
cd /root/v4; export HOME=/root
F="grep -v -i -E passw|bfp_|token|secret|dsn"
umask 077
python3 - <<'PY' 2>/dev/null
import re
t=open('/var/lib/bintrail/console-servers.yaml').read()
m=re.search(r'index_dsn:\s*([^:\s]+):([^@]*)@tcp\(([^:]+):(\d+)\)/(\S+)',t)
open('/root/v4/idx.cnf','w').write('[client]\nuser=%s\npassword=%s\nhost=%s\nport=%s\nprotocol=tcp\n'%m.groups()[:4])
PY
umask 022
{ date -u; dbtrail --version
echo "== dbtrail server list"; dbtrail server list 2>&1 | cut -c1-160
awk '/- id:/{id=$3} $1=="name:" {print id, $2}' /var/lib/bintrail/console-servers.yaml | while read SID N; do
[ "$N" = ext ] || [ "$N" = ctl ] || continue
echo "######## $N"
mysql --defaults-file=/root/v4/idx.cnf bintrail_idx_$SID -N -e "SELECT 'capture_skips', capture_skips FROM stream_state; SELECT 'events', schema_name, table_name, COUNT(*), MAX(event_timestamp) FROM binlog_events GROUP BY 2,3; SELECT 'left out', schema_name, table_name, LEFT(reason,90) FROM snapshot_exclusions; SELECT 'ddl', id, schema_name, table_name, LEFT(ddl_query,70) FROM schema_changes" 2>&1 | cut -c1-700
dbtrail snapshot status $N 2>&1 | head -6
done
date -u; } 2>&1 | $F > c_x_$1.log
