#!/bin/bash
# y_batch.sh <alone|b|c|e> <label> <app_seconds> <wait> <session_seconds>: new in test 2. One batch from the "build" machine: the application writes for <app_seconds> s (app.sh, unchanged).
# After <wait> s the four report sessions start, for <session_seconds> s, and next to them the data-age sampling (y_age.sh). ALL sessions run from this machine, over the network.
#  alone = no reports. b = vsql_duckdb (d1/d2 against VillageSQL). c = through the DBTrail port as <database> (default routing; the fresh or fast mode set in DBTrail applies).
#  e = through the port as <database>@copy (replica only, no routing).
cd /root/v4; export HOME=/root; K=$1; T=$2; A=$3; W=$4; S=$5; export DB=${DB:-shop}
./app.sh $A $T & sleep $W
case $K in
 b) ./y_age.sh $T b $DB $((S+12)) & ./y_sessions.sh $S $T d1.sql d2.sql mysql --defaults-file=app.cnf $DB -N ;;
 c) ./y_age.sh $T p $DB $((S+12)) & ./y_sessions.sh $S $T r1.sql r2.sql mysql --defaults-file=port.cnf -u $DB $DB -N --show-warnings ;;
 e) ./y_age.sh $T p $DB $((S+12)) & ./y_sessions.sh $S $T r1.sql r2.sql mysql --defaults-file=port.cnf -u $DB@copy $DB -N --show-warnings ;;
esac
wait; ./y_sum.sh $T > y_sum_$T.txt 2>&1; date -u > batch_$T.done
