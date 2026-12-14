#!/bin/bash
# setup.sh <rds endpoint> <secret arn> [client]: mysql client settings from the secret RDS manages (never printed); DuckDB on the client.
cd /root/l2; export HOME=/root
python3 - "$1" "$2" <<'PY'
import boto3, json, os, sys
s = json.loads(boto3.client("secretsmanager", region_name="us-west-2").get_secret_value(SecretId=sys.argv[2])["SecretString"])
os.umask(0o077)
open("/root/.my.cnf", "w").write('[client]\nhost=%s\nuser=admin\npassword="%s"\n' % (sys.argv[1], s["password"]))
open("/root/l2/adminpw", "w").write(s["password"])
PY
chmod 600 /root/.my.cnf /root/l2/adminpw
chmod +x scripts/*
mysql -N -e "SELECT 'mysql ok', VERSION()" 2>&1 | grep -v -i passw
mysql --version
if [ "$3" = client ]; then
  # (the first try of this run asked for duckdb_cli-linux-arm64.zip and got a 404: 2.0.1 ships .tar.gz with a dash)
  cd /tmp && curl -fsSLO https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-cli-linux-arm64.tar.gz && tar xzf duckdb-cli-linux-arm64.tar.gz -C /usr/local/bin
  duckdb -version; duckdb -c "INSTALL mysql" && echo "duckdb mysql extension installed"
fi
echo SETUP_DONE
