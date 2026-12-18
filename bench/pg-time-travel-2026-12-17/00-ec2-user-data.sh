#!/bin/bash
# First boot of the DBTrail machine (Ubuntu 24.04 arm64).
# Telemetry off for the services DBTrail's installer will create, before they exist.
set -x
mkdir -p /root/pgtt
for u in bintrail-console bintrail-router bintrail-pg-router; do
  mkdir -p /etc/systemd/system/$u.service.d
  printf '[Service]\nEnvironment=DO_NOT_TRACK=1\nEnvironment=BINTRAIL_TELEMETRY=off\n' > /etc/systemd/system/$u.service.d/notrack.conf
done
echo 'DO_NOT_TRACK=1' >> /etc/environment
export DEBIAN_FRONTEND=noninteractive
# psql: the quickstart needs it. aws: only to read the master password and to copy results out.
apt-get update -y && apt-get install -y postgresql-client jq
snap install aws-cli --classic
touch /root/READY
