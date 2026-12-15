#!/bin/bash
# The official path "Option A: Shell Script (Recommended)" from https://villagesql.com/docs: the installer, with its answers given as variables, run as a regular user (ubuntu).
export DEBIAN_FRONTEND=noninteractive DO_NOT_TRACK=1
{ date -u; shutdown --show 2>&1 | head -2; grep DO_NOT_TRACK /etc/environment; s=$(date +%s)
apt-get update -qq; apt-get install -y -qq libaio1t64 libnuma1 bc jq >/dev/null
sudo -u ubuntu -H bash -c 'cd ~; curl -fsSL https://install.villagesql.com -o vsql-install.sh; sha256sum vsql-install.sh; wc -l vsql-install.sh; export DO_NOT_TRACK=1; cat vsql-install.sh | VSQL_CODEBASE=mysql-8.4 INSTALL_METHOD=prebuilt bash' 2>&1 | grep -v -i passw
echo "install took $(( $(date +%s) - s )) s"; date -u
ls -la /home/ubuntu/.villagesql/ | awk '{print $1,$3,$5,$9}'
grep -v -i passw /home/ubuntu/.villagesql/credentials.txt
echo INSTALL_DONE; } > /root/v4/01_install_vsql.log 2>&1
