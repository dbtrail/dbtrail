#!/bin/bash
# dx_index_web.sh <label>: what the history store (index) of "ext" holds, a search for unreadable values (EFBFBD), what the web console reports (its API), and what the service logs say.
# The history store password and the console token are used without showing them (mode 600 file and a variable). All output goes through the filter.
cd /root/v4; export HOME=/root
F="grep -v -i -E passw|bfp_|token|secret|dsn"
SID=$(awk '/- id:/{id=$3} $1=="name:" && $2=="ext" {print id}' /var/lib/bintrail/console-servers.yaml)
umask 077
python3 - <<'PY' 2>/dev/null
import re
t=open('/var/lib/bintrail/console-servers.yaml').read()
m=re.search(r'index_dsn:\s*([^:\s]+):([^@]*)@tcp\(([^:]+):(\d+)\)/(\S+)',t)
open('/root/v4/idx.cnf','w').write('[client]\nuser=%s\npassword=%s\nhost=%s\nport=%s\nprotocol=tcp\n'%m.groups()[:4])
PY
umask 022
I="mysql --defaults-file=/root/v4/idx.cnf bintrail_idx_$SID -t"
{ date -u; echo "== server ext = $SID ; index bintrail_idx_$SID"
$I -e "SELECT schema_name, table_name, event_type, COUNT(*) AS events FROM binlog_events GROUP BY 1,2,3 ORDER BY 1,2,3" 2>&1
$I -e "SELECT COUNT(*) AS rows_with_EFBFBD FROM binlog_events WHERE HEX(CAST(row_after AS CHAR)) LIKE '%EFBFBD%' OR HEX(CAST(row_before AS CHAR)) LIKE '%EFBFBD%' OR HEX(pk_values) LIKE '%EFBFBD%'" 2>&1
$I -e "SELECT COUNT(*) AS rows_total FROM binlog_events" 2>&1
$I -e "SELECT * FROM snapshot_exclusions" 2>&1
$I -e "SELECT snapshot_id, schema_name, table_name, column_name, data_type FROM schema_snapshots ORDER BY snapshot_id, table_name, ordinal_position" 2>&1 | head -40
$I -e "SELECT * FROM stream_state\G" 2>&1 | grep -v -i gtid | cut -c1-400
echo "== the replica: SELECT from plain with HEX (user ext@copy)"
mysql --defaults-file=/root/.config/dbtrail/port.cnf -u ext@copy ext -t --show-warnings -e "SELECT id, label, HEX(label) AS hex_label, n FROM plain ORDER BY id" 2>&1
} 2>&1 | $F > dx_index_$1.log
TOK=$(python3 -c "import json;print(json.load(open('/var/lib/bintrail/console-cli.json'))['token'])" 2>/dev/null)
{ date -u
for path in /api/uncaptured-tables /api/capture-status /api/servers/$SID/schema-snapshot /api/servers/$SID/baseline /api/servers/$SID/first-run /api/status; do
echo "== GET $path  (server ext)"
curl -s -m 20 -H "Authorization: Bearer $TOK" -H "X-Bintrail-Server: $SID" http://127.0.0.1:8090$path | python3 -m json.tool 2>&1 | $F | cut -c1-700 | head -150
done; } > dx_web_$1.log 2>&1
