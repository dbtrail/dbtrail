#!/usr/bin/env bash
# Start a PostgreSQL 17+ primary and a standby that synchronizes logical slots,
# for the failover tests (BINTRAIL_TEST_PG_PRIMARY_DSN / _STANDBY_DSN, #3470).
# The tests promote the standby, so each run needs a new pair.
#
# Usage: start-pg-failover-pair.sh <image> [primary port] [standby port]
#        start-pg-failover-pair.sh --stop [primary port]
set -euo pipefail

if [ "$1" = "--stop" ]; then
  n="bintrail-failover-${2:-15437}"
  docker rm -f -v "$n-primary" "$n-standby" >/dev/null 2>&1 || true
  docker network rm "$n" >/dev/null 2>&1 || true
  exit 0
fi

image=$1 pport=${2:-15437} sport=${3:-15438}
n="bintrail-failover-$pport"
# The standby copies the settings made with ALTER SYSTEM: it shows that a standby does
# not create a failover slot because of it.
settings=(-c wal_level=logical -c hot_standby_feedback=on -c wal_sender_timeout=3s)

ready() {
  for _ in $(seq 1 60); do
    if docker exec "$1" psql -h 127.0.0.1 -U postgres -d pgtest -XAtc 'SELECT 1' >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  docker logs "$1" >&2 || true
  echo "$1 did not become ready" >&2
  return 1
}

docker network create "$n" >/dev/null
docker run -d --name "$n-primary" --network "$n" -p "127.0.0.1:$pport:5432" \
  --tmpfs /pgd -e PGDATA=/pgd/data -e POSTGRES_PASSWORD=testpg -e POSTGRES_DB=pgtest \
  -e PGPASSWORD=testpg -e POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 \
  "$image" "${settings[@]}" >/dev/null
ready "$n-primary"
docker exec "$n-primary" bash -c 'echo "host replication all all scram-sha-256" >> /pgd/data/pg_hba.conf'
docker exec "$n-primary" psql -h 127.0.0.1 -U postgres -d pgtest -XqAt \
  -c "SELECT pg_create_physical_replication_slot('standby1')" \
  -c "ALTER SYSTEM SET synchronized_standby_slots = 'standby1'" \
  -c "ALTER SYSTEM SET sync_replication_slots = on" -c "SELECT pg_reload_conf()" >/dev/null

docker run -d --name "$n-standby" --network "$n" -p "127.0.0.1:$sport:5432" \
  --tmpfs /pgd -e PGPASSWORD=testpg --entrypoint bash "$image" -c "
    install -d -o postgres -m 700 /pgd/data
    gosu postgres pg_basebackup -h $n-primary -U postgres -D /pgd/data -R -S standby1 -X stream &&
    echo \"primary_conninfo='host=$n-primary user=postgres password=testpg dbname=pgtest'\" >> /pgd/data/postgresql.auto.conf &&
    exec gosu postgres postgres -D /pgd/data ${settings[*]}" >/dev/null
ready "$n-standby"
echo "PostgreSQL failover pair is ready: primary 127.0.0.1:$pport, standby 127.0.0.1:$sport"
