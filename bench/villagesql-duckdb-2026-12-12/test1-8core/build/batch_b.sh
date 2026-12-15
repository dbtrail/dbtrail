#!/bin/bash
# batch_b.sh [label] [app_seconds] [session_seconds]: the application writes for 365 s. At 15 s, VillageSQL exports the database to Parquet (10_export.sh b, on the other machine). At 45 s the four sessions start with vsql_duckdb, for 300 s.
cd /root/v4; export HOME=/root; T=${1:-b}; A=${2:-365}; S=${3:-300}; DB=${DB:-shop}
./app.sh $A $T & sleep 45
./sessions.sh $S $T d1.sql d2.sql mysql --defaults-file=app.cnf $DB -N
wait; date -u > batch_$T.done
