# DBTrail tab for OpenEverest 2 (prototype)

A generic plugin for [OpenEverest](https://openeverest.io) 2 that adds a
**DBTrail** tab to the page of a MySQL or PostgreSQL database OpenEverest runs.
For that database it shows:

- whether its settings let DBTrail record it, and what to change when they do
  not (`binlog_format`, `binlog_row_image`, GTIDs and binary log retention on
  MySQL; `wal_level`, replication slots, `max_slot_wal_keep_size`, the
  publication and `REPLICA IDENTITY` on PostgreSQL);
- whether a DBTrail installed with its Helm chart records it, and the state of
  that capture;
- the command that reaches DBTrail's port for it, from a pod of the cluster.

It only reads. It changes nothing in the database and nothing in DBTrail.

**Status:** a prototype for OpenEverest **2.0.0-alpha.1**, whose plugin API can
still change before GA. See [#3465](https://github.com/dbtrail/dbtrail/issues/3465).

## How it works

```
OpenEverest UI (DBTrail tab) -> everest-server (plugin proxy, user's token) -> plugin backend
plugin backend -> Everest API, as the user: the Instance, and its connection details
plugin backend -> the database: SHOW GLOBAL VARIABLES / pg_settings, pg_publication (read only)
plugin backend -> DBTrail's web interface: GET /api/servers, GET /api/servers/{id}/monitor
```

- The Instance and its connection details are read with the caller's own
  token, so a user sees the tab only for databases OpenEverest lets them read,
  and the settings only for databases whose connection details they may read
  (`read-connection`).
- The database is matched to a DBTrail server by the address capture reads
  from (`<name>-haproxy.<namespace>.svc`, `<name>-primary.<namespace>.svc`,
  ...) and its port.
- Passwords never reach the browser.

## Install

You need OpenEverest 2.0.0-alpha.1 and, for the DBTrail half, DBTrail installed
with `deploy/helm/dbtrail` (MySQL) or `deploy/helm/dbtrail-postgres`
(PostgreSQL) of this repository.

The plugin logs in to DBTrail's web interface as `admin`. Copy that password
into the plugin's namespace:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.web-password}' | base64 -d \
  | kubectl -n everest-system create secret generic dbtrail-web --from-file=web-password=/dev/stdin
```

Build the image (from this directory) and install the chart:

```bash
docker build -t <registry>/openeverest-plugin:0.1.0 .
helm install plugin-dbtrail chart/plugin-dbtrail -n everest-system \
  --set image.repository=<registry>/openeverest-plugin \
  --set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 \
  --set dbtrail.family=mysql \
  --set dbtrail.portHost=dbtrail-mysql.dbtrail.svc.cluster.local
```

For PostgreSQL: `dbtrail.family=postgres` and
`dbtrail.portHost=dbtrail-postgres.dbtrail.svc.cluster.local`. One DBTrail
installation records one family of databases; the tab says so on a database
of the other family.

## Limits of the prototype

- The admin login gives the plugin full power over DBTrail, for every user who
  can open the tab. A token scoped to these reads is needed before this is more
  than a prototype.
- It does not register a database in DBTrail, create DBTrail's users, or change
  a database's settings. Those are open questions in #3465.
- Without a CA in the connection details, the checks connect to the database
  with TLS when it offers it, without verifying the server.
- With a CA, the server is verified against it. On 2.0.0-alpha.1 with
  `provider-percona-xtradb-cluster` 0.5.1, the CA the instance publishes
  (from `<name>-ssl`) does not verify the certificate its server presents
  (signed by the CA of `<name>-ssl-internal`), and the tab says so. With
  `databaseTLS: encrypt` the checks use TLS without verifying the server.

## Develop

```bash
cd backend && go test -race ./...
npm install && npm test && npm run build   # writes backend/dist/main.js
```
