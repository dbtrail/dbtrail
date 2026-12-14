#!/bin/bash
# install.sh: DBTrail 0.170.0 with the public installer (capture + history store + console). Lines naming a password or token are dropped.
cd /root/c; export HOME=/root DO_NOT_TRACK=1
{ date -u; s=$(date +%s.%N)
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sh 2>&1 | sed 's/bfp_[A-Za-z0-9_-]*/bfp_XXXX/g' | grep -v -i -E 'passw|token|secret|dsn'
echo "installer exit ${PIPESTATUS[1]}; took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s"
dbtrail --version 2>&1; /usr/bin/bintrail --version 2>&1; dpkg -l | grep bintrail
date -u; echo INSTALL_DONE; } > logs/install.log 2>&1
