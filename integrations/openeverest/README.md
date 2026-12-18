# DBTrail tab for OpenEverest 2 (prototype)

A generic plugin for [OpenEverest](https://openeverest.io) 2 that adds a
**DBTrail** tab to the page of a database OpenEverest runs. For that database
it shows:

- whether its settings let DBTrail record it, and what to change when they do
  not;
- whether a DBTrail installed with its Helm chart records it, and the state of
  that capture;
- the command that reaches DBTrail's port for it, from a pod of the cluster.

It reads, and changes nothing in DBTrail. It never changes a database's
settings. With `dbtrail.logins.enabled`, one button writes to the database: it
creates DBTrail's user there (see [DBTrail's user](#dbtrails-user)).

**Status:** a prototype for OpenEverest **2.0.0-alpha.1**, whose plugin API can
still change before GA. See [#3465](https://github.com/dbtrail/dbtrail/issues/3465).

## How it works

```
OpenEverest UI (DBTrail tab) -> everest-server (plugin proxy, user's token) -> plugin backend
plugin backend -> Everest API, as the user: the Instance, and its connection details
plugin backend -> the database: its settings (read only)
plugin backend -> DBTrail's web interface, with its read-only monitoring token:
                  GET /api/servers, GET /api/servers/{id}/monitor
```

- Those two GET requests are all the plugin sends to DBTrail. It sends them
  with DBTrail's monitoring token (`Authorization: Bearer`), which may only
  read the server list and capture state: DBTrail refuses it any other
  method, and the routes that return row data or query a source database.
  The plugin never logs in to DBTrail and never holds its admin password.

- The Instance and its connection details are read with the caller's own
  token, so a user sees the tab only for databases OpenEverest lets them read,
  and the settings only for databases whose connection details they may read
  (`read-connection`).
- The database is matched to a DBTrail server by the address capture reads
  from and its port.
- Passwords never reach the browser.
- One DBTrail installation records one kind of database. On a database of
  another kind, the tab says which chart records it.

## Install

You need OpenEverest 2.0.0-alpha.1 and, for the DBTrail half, DBTrail installed
with its Helm chart from this repository, in a release that has the web
interface's monitoring token: DBTrail 0.171.0 and earlier do not. DBTrail's
chart makes the token in its Secret (named after its release), under the key
`monitoring-token`. Copy it into the plugin's namespace, through a pipe so it
never appears on a command line:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.monitoring-token}' | base64 -d \
  | kubectl -n everest-system create secret generic dbtrail-monitoring --from-file=monitoring-token=/dev/stdin
```

If the first command prints nothing, DBTrail's Secret has no
`monitoring-token`: upgrade DBTrail's chart, or, with your own Secret
(`existingSecret`), add the key to it and restart DBTrail's pod. The plugin's
chart reads the copy from `dbtrail.tokenSecret` (by default the Secret
`dbtrail-monitoring`, key `monitoring-token`).

The plugin gets a copy, and no permission to read Secrets in DBTrail's
namespace: reading the one with the token would also let it read the
passwords next to it. After DBTrail's token changes, copy it again and
restart the plugin. If DBTrail refuses the token, the tab says so and shows
the command above.

Build the image (from this directory):

```bash
docker build -t <registry>/openeverest-plugin:0.1.0 .
```

### PostgreSQL

DBTrail installed with `deploy/helm/dbtrail-postgres`. The tab checks
`wal_level`, `max_replication_slots`, `max_wal_senders`,
`max_slot_wal_keep_size`, the publication (`dbtrail.publication`, default
`bintrail_pub`) and the `REPLICA IDENTITY` of its tables, in the database the
instance publishes (else `postgres`).

```bash
helm install plugin-dbtrail chart/plugin-dbtrail -n everest-system \
  --set image.repository=<registry>/openeverest-plugin \
  --set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 \
  --set dbtrail.family=postgres \
  --set dbtrail.portHost=dbtrail-postgres.dbtrail.svc.cluster.local
```

### MySQL

DBTrail installed with `deploy/helm/dbtrail`. The tab checks `log_bin`,
`binlog_format`, `binlog_row_image`, GTIDs (required on XtraDB Cluster) and
`binlog_expire_logs_seconds`.

```bash
helm install plugin-dbtrail chart/plugin-dbtrail -n everest-system \
  --set image.repository=<registry>/openeverest-plugin \
  --set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 \
  --set dbtrail.family=mysql \
  --set dbtrail.portHost=dbtrail-mysql.dbtrail.svc.cluster.local
```

On 2.0.0-alpha.1 with `provider-percona-xtradb-cluster` 0.5.1, the CA the
instance publishes (from `<name>-ssl`) does not verify the certificate its
server presents (signed by the CA of `<name>-ssl-internal`), and the tab says
so. With `databaseTLS: encrypt` the checks use TLS without verifying the
server.

## DBTrail's user

With `dbtrail.logins.enabled` in this chart and `openeverest.logins.enabled` in
DBTrail's chart, the tab has a **Create DBTrail's user** button.

- It shows the exact SQL first, with `<generated>` where the passwords go, and
  runs it only after a second click. That SQL creates the login DBTrail
  captures with (`dbtrail`) and its grants, the same as DBTrail's chart
  README asks for; on MySQL also `dbtrail_fwd`, the login DBTrail's port
  forwards reads with. It changes no setting: no `wal_level`, binary log
  setting, publication or `ALTER SYSTEM`.
- It runs as the login OpenEverest publishes for the database, read with the
  user's own token (`read-connection`). If that login may not create users,
  the tab says which statement failed; the plugin tries no other account.
- The passwords are made by the plugin and written to the Secret
  `<release>-openeverest-logins` in DBTrail's namespace, one key per database
  (`<namespace>.<instance>`), as an option file for
  `dbtrail server add --defaults-file`. They never reach the browser or the
  log. On PostgreSQL the server gets a SCRAM-SHA-256 verifier, not the
  password.
- DBTrail's chart makes that Secret empty; the plugin may only get and patch
  it (a Role in DBTrail's namespace, `resourceNames` that one Secret). It
  creates no Secret and reads no other.
- If DBTrail's user already exists with every grant, nothing changes. If only
  part of it exists, and the Secret holds the password of that part, the
  plan takes it as one this button made and makes only what is missing. That
  password is not checked against the database: if the login was made or
  changed by hand, drop it first. A login that exists with no password in
  the Secret was made elsewhere: the tab names it and gives it no grants. A
  `dbtrail` or `dbtrail_fwd` MySQL account for another host is left alone
  too.
- A second button, with its own confirmation, sets new passwords. The plan
  warns first that DBTrail needs them too (`dbtrail server edit`); rotating
  logins the Secret holds no password for needs one more confirmation.
- A second click on the same database while one runs is refused, and the
  Secret is written only if nobody changed it since the plan read it. The
  chart runs one replica of the backend for that reason.
- If a statement fails, the Secret keeps only the passwords the database
  has. If the outcome is unknown (the connection dropped, or a PostgreSQL
  `COMMIT` failed), the new passwords stay in the Secret and the tab says so.
- The tab then shows the command that reads the Secret into
  `dbtrail server add` in DBTrail's pod. On PostgreSQL, check the host in the
  Secret first: capture needs the primary, and the host OpenEverest publishes
  may be a pooler (on Percona PostgreSQL, change `<name>-pgbouncer` to
  `<name>-primary`). `GRANT SELECT ON ALL TABLES` covers the tables that exist
  when it runs.
- MySQL accounts are created for the host `dbtrail.logins.mysqlUserHost`
  (`%` by default). Behind HAProxy or a router, MySQL sees the proxy's
  address, so a narrower host protects little; the 32 random characters of
  the password are what keeps others out.
- The Secret belongs to DBTrail's Helm release. `helm upgrade --force`
  replaces it and drops the passwords in it; reinstalling DBTrail under
  another release name makes a new, empty one. Rotate the passwords after
  either to write them again.

## Matching a database to a DBTrail server

- A saved server matches when it captures from the same Service and port. A
  host saved without a namespace is DBTrail's namespace: `dbtrail.namespace`,
  which is empty by default (it used to be `dbtrail`); empty, it is read from
  `dbtrail.url` (`<release>.<namespace>.svc...`), or is the plugin's own
  namespace when the URL names a bare Service. If it is still unknown, the
  match is reported as unsure. The URL must name DBTrail's Service.
- On PostgreSQL, a server that captures another database of the instance is
  not a match.
- When more than one server may capture the database, the tab names them and
  shows no state or port line.
- An instance of another OpenEverest cluster than DBTrail's
  (`dbtrail.k8sCluster`, default `main`) is not matched.
- On a Percona PostgreSQL instance with a pgBouncer proxy (one replica or
  more, the OpenEverest default), the host OpenEverest publishes is the
  pooler, `<name>-pgbouncer.<namespace>.svc`, while DBTrail records from the
  primary, `<name>-primary.<namespace>.svc`: logical replication does not go
  through pgBouncer. A server saved with either matches, on the published
  port. When neither does, the tab names the primary as the address to add.
- A database recorded under another host name (an IP address, another cluster
  domain, a single node) is not found; the tab says to check DBTrail's server
  list before adding it.

## Limits of the prototype

- Every user who can open the tab sees, for the databases OpenEverest lets
  them read, what the monitoring token reads: whether DBTrail records the
  database and the state of that capture. The token reads the same for every
  user; the tab never asks DBTrail for anything else.
- It does not register a database in DBTrail or change a database's settings,
  and never will change the settings (#3465).
- The chart adds no NetworkPolicy and no `imagePullSecrets`, and the plugin
  reaches DBTrail's web interface over plain http inside the cluster, as the
  DBTrail charts expose it, so the monitoring token crosses the cluster's
  network unencrypted. With an https `dbtrail.url` whose certificate the
  plugin does not trust, it sends nothing and the tab says so.
- The checks send the database's password, so they never connect in plain
  text. With `databaseTLS: verify` (the default) they verify the server
  against the CA the database publishes, and with no CA they do not connect:
  the tab says to set `databaseTLS: encrypt`, which requires TLS without
  verifying the server.
- `encrypt` protects against someone who only listens, not against someone in
  the middle. On MySQL the driver sends the password inside that unverified
  TLS (caching_sha2_password), so a server in the middle can take it. On
  PostgreSQL the password and its md5 hash are refused (`require_auth`), and
  SCRAM must use channel binding (`channel_binding=require`): without it, a
  server in the middle could relay the SCRAM exchange and keep an open
  session, though not the password. Channel binding needs
  SCRAM-SHA-256-PLUS end to end, so encrypt fails through pgBouncer and with
  servers that do not offer it; use `verify` there. The CA that would verify
  the XtraDB Cluster server (`<name>-ssl-internal`) is not published to the
  plugin: the Everest Secrets API returns no Secret data.
- The primary's name behind a pgBouncer pooler is derived from the Percona
  operator's Service naming (`<name>-primary`), because the Instance does not
  publish it. The plugin does not read the operator's own Secrets for it: it
  reads only what the user's OpenEverest permissions allow. It is used only to
  match DBTrail servers, and only for `provider-percona-postgresql`; the
  settings check and the logins button use the published host, which works
  through pgBouncer. This stays until OpenEverest publishes the primary
  endpoint (openeverest/openeverest#3493).

## Develop

```bash
cd backend && go test -race ./...
npm ci && npm test && npm run build   # writes backend/dist/main.js
```
