#!/bin/bash
# NOTE: this is how we passed passwords between our test machines, inside a private
# network whose security group only let the three test machines in. The passwords are
# generated on the VillageSQL machine by vsql/02_restart_tuned.sh and are not in this
# repository. Use your own method to share credentials.
# Receives the application user's password and stores it in a mode 600 file. Nothing is printed.
SOURCE_HOST=${SOURCE_HOST:?set SOURCE_HOST to the private address of the VillageSQL machine}
cd /root/v4; umask 077
nc -w 10 "$SOURCE_HOST" 9998 > pws
printf '[client]\nhost=%s\nport=3306\nuser=app\npassword=%s\n' "$SOURCE_HOST" "$(sed -n 3p pws)" > app.cnf; rm -f pws
umask 022
echo "bytes: $(wc -c < app.cnf)"
