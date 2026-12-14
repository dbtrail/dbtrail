#!/bin/bash
# install.sh: the public installer, as root, timed. Lines that name a password or a token are dropped from the log.
cd /root/l2; export HOME=/root DO_NOT_TRACK=1
{ date -u; echo "== curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sh"; s=$(date +%s.%N)
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sh 2>&1 | sed 's/bfp_[A-Za-z0-9_-]*/bfp_XXXX/g' | grep -v -i -E 'passw|token|secret|dsn'
echo "installer exit ${PIPESTATUS[1]}; took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-6) s"
echo "== dbtrail --version"; dbtrail --version 2>&1
echo "== /usr/bin/bintrail --version"; /usr/bin/bintrail --version 2>&1
echo "== dpkg -l | grep bintrail"; dpkg -l | grep bintrail
echo "== dbtrail export iceberg (no server named)"; dbtrail export iceberg 2>&1; echo "exit $?"
date -u; echo INSTALL_DONE; } > logs/install.log 2>&1
