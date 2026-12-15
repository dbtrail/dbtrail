#!/bin/bash
# The public installer install-server.sh, run as root.
export HOME=/root DO_NOT_TRACK=1 DEBIAN_FRONTEND=noninteractive; mkdir -p /root/v4; cd /root/v4
{ date -u; shutdown --show 2>&1 | head -2; grep DO_NOT_TRACK /etc/environment; s=$(date +%s)
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sh
echo "install took $(( $(date +%s) - s )) s"; echo "== dbtrail --version"; dbtrail --version 2>&1 | head -5
which mysql || { apt-get install -y -qq mysql-client bc >/dev/null 2>&1; which mysql; mysql --version; }
which bc || apt-get install -y -qq bc >/dev/null 2>&1
ls /root/.config/dbtrail/ 2>&1; echo "== dbtrail port --help"; dbtrail port --help 2>&1 | head -30; echo "== dbtrail server --help"; dbtrail server --help 2>&1 | head -30
echo D1_DONE; } 2>&1 | grep -v -i -E 'passw|token|secret|bfp_|dsn' > d1_install_dbtrail.log
