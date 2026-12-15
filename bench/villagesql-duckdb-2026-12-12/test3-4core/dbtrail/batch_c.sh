#!/bin/bash
# batch_c.sh [label] [seconds] [database]: four report sessions through the DBTrail port (user = server name, default routing) for 300 s. The application writes to VillageSQL from the "build" machine.
cd /root/v4; export HOME=/root; T=${1:-c}; SS=${2:-300}; DB=${3:-shop}
vmstat -t 2 $(( (SS+40)/2 )) > vmstat_$T.txt &
sleep 20
./sessions.sh $SS $T r1.sql r2.sql mysql --defaults-file=/root/.config/dbtrail/port.cnf -u $DB $DB -N --show-warnings
wait; date -u > batch_$T.done
