#!/bin/bash
# 13_memory.sh [label]: a report that asks for more memory than allowed, with vsql_duckdb (it runs INSIDE mysqld). Controlled: the goal is not to bring mysqld down.
# The report sorts N generated numbers (it reads no file): SELECT max(rn + i) FROM (SELECT i, row_number() OVER (ORDER BY hash(i)) AS rn FROM range(N))
cd /root/v4; export HOME=/root; L=${1:-}
PID=$(pgrep -f prebuilt/bin/mysqld | head -1); rss() { awk '/VmRSS/{printf "%d MB", $2/1024}' /proc/$PID/status; }
run() { echo "---- $1"; mysql -e "$2"; mysql -N -e "select concat('allow_local_files=', @@vsql_duckdb.allow_local_files, ' memory_limit_mb=', @@vsql_duckdb.memory_limit_mb, ' threads=', @@vsql_duckdb.threads, ' timeout_ms=', @@vsql_duckdb.timeout_ms, ' temp_directory=', @@vsql_duckdb.temp_directory)"
  echo "mysqld rss before: $(rss)"; s=$(date +%s.%N)
  mysql -N -e "SELECT duckdb_scalar('SELECT max(rn + i) FROM (SELECT i, row_number() OVER (ORDER BY hash(i)) AS rn FROM range($3) t(i))')" 2>&1 | cut -c1-700
  echo "took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s; mysqld rss after: $(rss); mysqld pid $PID alive: $(kill -0 $PID 2>/dev/null && echo yes || echo NO); uptime_s $(mysql -N -e "show global status like 'Uptime'" | cut -f2)"; }
{ date -u; (./sample.sh 150 mem$L >/dev/null 2>&1 &)
run "A: no local files (the default: it cannot spill to disk), 1024 MB, 60 million rows" "SET PERSIST vsql_duckdb.allow_local_files = OFF; SET PERSIST vsql_duckdb.memory_limit_mb = 1024; SET PERSIST vsql_duckdb.threads = 2" 60000000
run "B: the same with the minimum, 64 MB, 5 million rows" "SET PERSIST vsql_duckdb.memory_limit_mb = 64" 5000000
run "C: local files allowed (it can spill to disk), 1024 MB, 60 million rows" "SET PERSIST vsql_duckdb.allow_local_files = ON; SET PERSIST vsql_duckdb.memory_limit_mb = 1024" 60000000
ls -la /home/ubuntu/.villagesql/data/ | grep -i -E 'tmp|duck' ; find / -xdev -newer /root/v4/13_memory.sh \( -name '*.tmp' -o -name 'duckdb_temp*' \) 2>/dev/null | head -5
run "D: limit raised to 4096 MB, 60 million rows (the memory is taken by the mysqld process)" "SET PERSIST vsql_duckdb.memory_limit_mb = 4096" 60000000
mysql -e "SET PERSIST vsql_duckdb.memory_limit_mb = 1024; SHOW STATUS LIKE 'vsql_duckdb%'"
sleep 3; echo "mysqld rss at the end: $(rss)"; tail -3 /home/ubuntu/.villagesql/mysql.log | cut -c1-300
date -u; echo MEM_DONE; } > 13_memory$L.log 2>&1
