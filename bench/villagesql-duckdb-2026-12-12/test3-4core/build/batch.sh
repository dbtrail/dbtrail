#!/bin/bash
# batch.sh <a|c> [label] [app_seconds] [session_seconds]: the application writes for 340 s. At 20 s, four report sessions start, for 300 s.
#  a = reports directly on VillageSQL (InnoDB). c = only the application from here (the sessions run on the DBTrail machine).
cd /root/v4; export HOME=/root; K=$1; T=${2:-$K}; A=${3:-340}; S=${4:-300}; DB=${DB:-shop}
./app.sh $A $T & sleep 20
case $K in
 a) ./sessions.sh $S $T r1.sql r2.sql mysql --defaults-file=app.cnf $DB -N ;;
esac
wait; date -u > batch_$T.done
