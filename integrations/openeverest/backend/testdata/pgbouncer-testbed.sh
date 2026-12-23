#!/bin/bash
# Sets up, on a disposable machine, the servers the PostgreSQL integration
# tests of the own-login button need behind pgBouncer:
#
#   - PostgreSQL 16 in Docker, TLS on, on 127.0.0.3:5432, named db-primary.ns.svc
#   - pgBouncer on 127.0.0.2:5432, named db-pgbouncer.ns.svc, set up as the
#     Percona operator sets up its own: auth user _crunchypgbouncer,
#     auth_query on pgbouncer.get_auth, which leaves out every role with
#     REPLICATION except postgres; client TLS required, server TLS verify-full;
#     transaction pool mode
#   - a CA, and a certificate for each server's own name
#
# The get_auth function and the SQL around it are copied from
# internal/pgbouncer/postgres.go in percona/percona-postgresql-operator
# (Copyright Crunchy Data Solutions, Inc., SPDX-License-Identifier:
# Apache-2.0).
#
# Needs: Ubuntu 24.04 or newer (its pgBouncer is 1.21 or later, the first with
# max_prepared_statements), Docker already installed and running, and root.
# It installs pgbouncer, openssl and the PostgreSQL client with apt, adds the
# two names to /etc/hosts, and writes the tests' variables to $DIR/env.sh:
#
#   sudo OE_TESTBED_GROUP=<the test user's group> bash pgbouncer-testbed.sh
#   . /var/tmp/oe-pgbouncer-testbed/env.sh
#   cd integrations/openeverest/backend && go test -race -tags integration -v -run 'PgBouncer' .
#
# The passwords are made here and kept in files only readable by root (and,
# for env.sh, by OE_TESTBED_GROUP). Not for a machine that matters: it edits
# /etc/hosts and leaves the servers running.
set -euo pipefail
umask 077
DIR=${OE_TESTBED_DIR:-/var/tmp/oe-pgbouncer-testbed}
GROUP=${OE_TESTBED_GROUP:-root}
if ! docker info >/dev/null 2>&1; then
	echo "Docker is not installed or not running: this script runs PostgreSQL in a container" >&2
	exit 1
fi
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq pgbouncer openssl postgresql-client >/dev/null
systemctl disable --now pgbouncer >/dev/null 2>&1 || true
rm -rf "$DIR"
mkdir -p "$DIR/pg"
cd "$DIR"

openssl rand -hex 16 > pgpw
openssl rand -hex 16 > bouncerpw
openssl req -x509 -newkey rsa:2048 -nodes -days 3 -subj /CN=oe-test-ca -keyout ca.key -out ca.crt 2>/dev/null
leaf() { # name file ip
	openssl req -newkey rsa:2048 -nodes -subj "/CN=$1" -keyout "$2.key" -out "$2.csr" 2>/dev/null
	printf 'subjectAltName=DNS:%s,IP:%s\nextendedKeyUsage=serverAuth\n' "$1" "$3" > "$2.ext"
	openssl x509 -req -in "$2.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -days 3 -extfile "$2.ext" -out "$2.crt" 2>/dev/null
}
leaf db-primary.ns.svc primary 127.0.0.3
leaf db-pgbouncer.ns.svc bouncer 127.0.0.2

# PostgreSQL. The image runs as uid 999.
cp primary.crt primary.key pgpw pg/
chown -R 999:999 pg
docker rm -f oe-testbed-pg >/dev/null 2>&1 || true
docker run -d --name oe-testbed-pg -p 127.0.0.3:5432:5432 -v "$DIR/pg:/certs" -e POSTGRES_PASSWORD_FILE=/certs/pgpw -e POSTGRES_DB=shop \
	--tmpfs /var/lib/postgresql/data postgres:16 -c ssl=on -c ssl_cert_file=/certs/primary.crt -c ssl_key_file=/certs/primary.key \
	-c wal_level=logical -c max_wal_senders=20 -c max_replication_slots=20 >/dev/null
PGPASSWORD=$(cat pgpw)
export PGPASSWORD PGSSLMODE=require
up=
for _ in $(seq 1 60); do
	if psql -h 127.0.0.3 -U postgres -d shop -c 'select 1' >/dev/null 2>&1; then
		up=1
		break
	fi
	sleep 2
done
if [ -z "$up" ]; then
	echo "PostgreSQL (docker container oe-testbed-pg) did not answer on 127.0.0.3:5432 within 2 minutes: see docker logs oe-testbed-pg" >&2
	exit 1
fi

# The operator's EnableInPostgreSQL, in every database, with its get_auth
# (exposeSuperusers: postgres may log in through the pooler).
cat > enable.sql <<'SQL'
SET client_min_messages = WARNING;
BEGIN;
SELECT pg_catalog.format('CREATE ROLE %I NOLOGIN', :'username')
 WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = :'username')
\gexec
SELECT pg_catalog.format('REVOKE ALL PRIVILEGES ON SCHEMA %I FROM %I', nspname, :'username')
  FROM pg_catalog.pg_namespace
 WHERE pg_catalog.has_schema_privilege(:'username', oid, 'CREATE, USAGE')
   AND nspname NOT IN ('pg_catalog', :'namespace')
\gexec
CREATE SCHEMA IF NOT EXISTS :"namespace";
REVOKE ALL PRIVILEGES
    ON SCHEMA :"namespace" FROM PUBLIC, :"username";
 GRANT USAGE
    ON SCHEMA :"namespace" TO :"username";
CREATE OR REPLACE FUNCTION :"namespace".get_auth(username TEXT)
RETURNS TABLE(username TEXT, password TEXT) AS '
  SELECT rolname::TEXT, rolpassword::TEXT
  FROM pg_catalog.pg_authid
  WHERE pg_authid.rolname = $1
    AND pg_authid.rolcanlogin
    AND (NOT pg_authid.rolreplication OR pg_authid.rolname = ''postgres'')
    AND pg_authid.rolname <> ''_crunchypgbouncer''
    AND (pg_authid.rolvaliduntil IS NULL OR pg_authid.rolvaliduntil >= CURRENT_TIMESTAMP)'
LANGUAGE SQL STABLE SECURITY DEFINER;
REVOKE ALL PRIVILEGES
    ON FUNCTION :"namespace".get_auth(username TEXT) FROM PUBLIC, :"username";
 GRANT EXECUTE
    ON FUNCTION :"namespace".get_auth(username TEXT) TO :"username";
ALTER ROLE :"username" SET search_path TO :'namespace';
ALTER ROLE :"username" LOGIN PASSWORD :'verifier';
COMMIT;
SQL
printf '%s\n' "\\set verifier $(cat bouncerpw)" > vars.sql
for db in postgres shop; do
	psql -q -h 127.0.0.3 -U postgres -d "$db" -v ON_ERROR_STOP=1 -v username=_crunchypgbouncer -v namespace=pgbouncer -f vars.sql -f enable.sql
done
rm -f vars.sql

# pgBouncer. max_prepared_statements: pgx prepares its statements, and with 0
# (the default of pgBouncer 1.22) they fail in transaction mode with 42P05.
printf '"_crunchypgbouncer" "%s"\n' "$(cat bouncerpw)" > userlist.txt
cat > pgbouncer.ini <<INI
[databases]
* = host=127.0.0.3 port=5432
[pgbouncer]
listen_addr = 127.0.0.2
listen_port = 5432
unix_socket_dir =
auth_type = scram-sha-256
auth_file = $DIR/userlist.txt
auth_user = _crunchypgbouncer
auth_query = SELECT username, password from pgbouncer.get_auth(\$1)
client_tls_sslmode = require
client_tls_cert_file = $DIR/bouncer.crt
client_tls_key_file = $DIR/bouncer.key
client_tls_ca_file = $DIR/ca.crt
server_tls_sslmode = verify-full
server_tls_ca_file = $DIR/ca.crt
ignore_startup_parameters = extra_float_digits
pool_mode = transaction
max_prepared_statements = 200
logfile = $DIR/pgbouncer.log
pidfile = $DIR/pgbouncer.pid
INI
touch pgbouncer.log
chown postgres "$DIR" userlist.txt pgbouncer.ini bouncer.crt bouncer.key ca.crt pgbouncer.log
chmod 755 "$DIR"
chmod 644 ca.crt
pkill -u postgres -x pgbouncer || true
sudo -u postgres pgbouncer -d "$DIR/pgbouncer.ini"
grep -q ' db-primary.ns.svc$' /etc/hosts || printf '127.0.0.3 db-primary.ns.svc\n127.0.0.2 db-pgbouncer.ns.svc\n' >> /etc/hosts

cat > env.sh <<ENV
export OE_TEST_PG=127.0.0.3:5432 OE_TEST_PG_PASSWORD=$(cat pgpw) OE_TEST_CA=$DIR/ca.crt
export OE_TEST_PGBOUNCER=db-pgbouncer.ns.svc:5432 OE_TEST_PGBOUNCER_PUBLISHED=db-pgbouncer.ns.svc:5432
ENV
chgrp "$GROUP" env.sh
chmod 640 env.sh

# Smoke: postgres logs in through the pooler; a role with REPLICATION does not.
psql "host=db-pgbouncer.ns.svc port=5432 dbname=shop user=postgres sslmode=verify-full sslrootcert=$DIR/ca.crt" -Atc 'select 1' >/dev/null
printf "CREATE ROLE oe_testbed_smoke LOGIN REPLICATION PASSWORD '%s';\n" "$(cat bouncerpw)" > smoke.sql
psql -q -h 127.0.0.3 -U postgres -d shop -c 'DROP ROLE IF EXISTS oe_testbed_smoke' -f smoke.sql
rm -f smoke.sql
smoke=ok
if PGPASSWORD=$(cat bouncerpw) psql "host=db-pgbouncer.ns.svc port=5432 dbname=shop user=oe_testbed_smoke sslmode=verify-full sslrootcert=$DIR/ca.crt" -Atc 'select 1' >/dev/null 2>"$DIR/smoke.err"; then
	smoke="pgBouncer let a role with REPLICATION log in: it is not set up as the operator's"
elif ! grep -q 'no such user' "$DIR/smoke.err"; then
	smoke="pgBouncer refused a role with REPLICATION for another reason than \"no such user\": $(cat "$DIR/smoke.err")"
fi
psql -q -h 127.0.0.3 -U postgres -d shop -c 'DROP ROLE IF EXISTS oe_testbed_smoke'
if [ "$smoke" != ok ]; then
	echo "$smoke" >&2
	exit 1
fi
echo "ready: . $DIR/env.sh"
