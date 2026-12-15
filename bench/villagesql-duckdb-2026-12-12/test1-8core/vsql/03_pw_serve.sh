#!/bin/bash
# NOTE: this is how we passed passwords between our test machines, inside a private
# network whose security group only let the three test machines in. The passwords are
# generated on the VillageSQL machine by vsql/02_restart_tuned.sh and are not in this
# repository. Use your own method to share credentials.
# Hands the passwords ONCE to the DBTrail machine (port 9999) and to the "build" machine (port 9998) over the private network. Nothing is printed.
cd /root/v4
setsid nohup timeout 1200 nc -l -N 9999 < /root/v4/pws > /dev/null 2>&1 &
setsid nohup timeout 1200 nc -l -N 9998 < /root/v4/pws > /dev/null 2>&1 &
