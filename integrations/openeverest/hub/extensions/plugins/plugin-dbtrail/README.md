# DBTrail

DBTrail is an open source replica built for reports: heavy PostgreSQL and MySQL queries come back in seconds, without touching production.

This OpenEverest generic plugin adds a **DBTrail** tab to the page of a
database instance. For reports, the tab shows whether DBTrail's copy of the
database is ready, and once it is, the command that connects to DBTrail's
port for them. In this version the first full read of the database into the
copy is still a command you run in the DBTrail pod; the tab shows it, with
`kubectl exec` and a Copy button. The
tab also shows whether [DBTrail](https://dbtrail.com) records the database,
the state of that capture, and which database settings capture needs.

With its default values it only reads. Three more things are off until you
give the plugin the DBTrail token each one needs:

| In the tab | What it does | Token |
| --- | --- | --- |
| **History** | Lists the database's recent changes, with the row before and after, and writes the SQL that undoes the ones you select. It never runs that SQL. | history |
| **Turn on DBTrail** | Adds the database to DBTrail and starts recording it, with the account OpenEverest publishes for it. You choose which of the instance's databases it records (one on PostgreSQL). | registration |
| **DBTrail's own login** | Creates a database account with only the privileges DBTrail needs, and makes DBTrail connect with it. The tab shows the SQL first and runs it on a confirmation. On MariaDB and MySQL before 8.0.21 it shows the SQL to run by hand. On PostgreSQL, once DBTrail uses that login, the plugin lets DBTrail's port send to the database, as it, what the copy does not answer; reports through the port need it. | registration |

Creating DBTrail's own login is the one thing that changes something in the
database. The plugin never changes a database's settings, and its pod holds
no Kubernetes credentials.

> A prototype. OpenEverest 2.0.0 needs version 0.180.0 or later of the plugin:
> earlier versions do not install on it.

## Source

- **Plugin source:** https://github.com/dbtrail/dbtrail/tree/main/integrations/openeverest
- **Chart:** `oci://ghcr.io/dbtrail/charts/plugin-dbtrail`
- **Image:** `ghcr.io/dbtrail/openeverest-plugin`

The chart and the image carry the version of the DBTrail release they were
published with.

## What you need

- OpenEverest 2.0.0, with version 0.180.0 or later of the plugin. With RBAC
  on, a user also needs `use` on the plugin (`plugins`, `use`,
  `main/plugin-dbtrail`) to open the tab. The same chart still installs on
  the pre-releases 2.0.0-alpha.1 and 2.0.0-alpha.2.
- For the capture state: DBTrail 0.172.0 or later, installed with its Helm
  chart. Without it, the tab only checks the database's settings.
- For History: DBTrail 0.173.0 or later.
- For Turn on DBTrail and DBTrail's own login: DBTrail 0.174.0 or later.
- For reports with nothing to run but the first full read: DBTrail 0.176.0
  or later. From that release DBTrail turns its port on when the plugin adds
  the installation's first database. On an installation that already had
  databases, or where the port was turned off, the tab says the port is off
  and `dbtrail port on` in the DBTrail pod turns it on.

## Permissions

- The tab reads an instance and its connection details with the user's own
  OpenEverest session, so a user sees settings only for instances whose
  connection details they may read (`read-connection`).
- It reads DBTrail with DBTrail's read-only monitoring token, on GET
  requests only: the server list, and for the one server that records the
  database its capture state and the state of its copy.
- History is shown to a user who may read the instance's connection details.
  There is one history token for the whole plugin, and it reads the change
  history, row values included, of every database DBTrail records. The plugin
  sends each request for the one DBTrail server that records the database
  being viewed.
- Turn on DBTrail and DBTrail's own login need a user who may read the
  instance's connection details and update it. After Turn on DBTrail, DBTrail
  stores the password of the account OpenEverest publishes. DBTrail's own
  login replaces it in DBTrail with an account that has only the privileges
  DBTrail needs; the published account itself is not changed.
- With a registration token the plugin's Plugin object declares `update` on
  instances, next to `read` and `read-connection`. OpenEverest
  tells only a plugin that declares it whether a user may update an
  instance. The plugin asks that question and never updates an instance.

## Install

The plugin goes into the namespace OpenEverest runs in. Set it once, and run
the commands below in that same shell, since they use it:

```bash
# The namespace OpenEverest runs in: openeverest-system on a new 2.0.0
# install, everest-system on one migrated from OpenEverest 1. This prints it:
#   kubectl get deploy -A | grep everest-server
OPENEVEREST_NAMESPACE=openeverest-system
```

Copy DBTrail's monitoring token into that namespace (here DBTrail's release
and namespace are both `dbtrail`):

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.monitoring-token}' | base64 -d \
  | kubectl -n "$OPENEVEREST_NAMESPACE" create secret generic dbtrail-monitoring --from-file=monitoring-token=/dev/stdin
```

Then install the chart for the kind of database that DBTrail installation
records.

### PostgreSQL

For DBTrail installed with its `dbtrail-postgres` chart. The tab checks
`wal_level`, `max_replication_slots`, `max_wal_senders`,
`max_slot_wal_keep_size`, the publication and the `REPLICA IDENTITY` of its
tables.

```bash
helm install plugin-dbtrail oci://ghcr.io/dbtrail/charts/plugin-dbtrail \
  --version 0.180.0 \
  --namespace "$OPENEVEREST_NAMESPACE" \
  --set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 \
  --set dbtrail.family=postgres \
  --set dbtrail.portHost=dbtrail-postgres.dbtrail.svc.cluster.local
```

### MySQL and MariaDB

For DBTrail installed with its `dbtrail` chart. The tab checks `log_bin`,
`binlog_format`, `binlog_row_image`, GTIDs and `binlog_expire_logs_seconds`.

```bash
helm install plugin-dbtrail oci://ghcr.io/dbtrail/charts/plugin-dbtrail \
  --version 0.180.0 \
  --namespace "$OPENEVEREST_NAMESPACE" \
  --set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 \
  --set dbtrail.family=mysql \
  --set dbtrail.portHost=dbtrail-mysql.dbtrail.svc.cluster.local
```

The plugin connects to the database over TLS, and by default
(`databaseTLS=verify`) checks the server's certificate against the CA that
OpenEverest publishes for the instance. On OpenEverest 2.0.0-alpha.1 with
`provider-percona-xtradb-cluster` 0.5.1, that CA does not verify the XtraDB
Cluster server's certificate, so the plugin does not connect and the tab says
it cannot confirm the database's identity and does not offer Turn on DBTrail.
If the databases include Percona XtraDB Cluster instances, run this after the
install:

```bash
helm upgrade plugin-dbtrail oci://ghcr.io/dbtrail/charts/plugin-dbtrail \
  --version 0.180.0 \
  --namespace "$OPENEVEREST_NAMESPACE" \
  --reuse-values \
  --set databaseTLS=encrypt
```

With `encrypt` the connection is still encrypted, but the server's
certificate is not checked: a host on the cluster's network that poses as the
database can take the passwords the plugin sends. Those are the password of
the account OpenEverest publishes and, when you use DBTrail's own login, the
new account's password. The setting covers every instance this plugin
installation connects to.

## History, Turn on DBTrail and DBTrail's own login

Each one is off until its token is in a Secret of that namespace and the
chart names that Secret. Copy the token through a pipe, so it never appears
on a command line.

History:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.history-token}' | base64 -d \
  | kubectl -n "$OPENEVEREST_NAMESPACE" create secret generic dbtrail-history --from-file=history-token=/dev/stdin
helm upgrade plugin-dbtrail oci://ghcr.io/dbtrail/charts/plugin-dbtrail \
  --version 0.180.0 \
  --namespace "$OPENEVEREST_NAMESPACE" --reuse-values \
  --set dbtrail.historyTokenSecret.name=dbtrail-history
```

Turn on DBTrail and DBTrail's own login, which share the registration token:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.registration-token}' | base64 -d \
  | kubectl -n "$OPENEVEREST_NAMESPACE" create secret generic dbtrail-registration --from-file=registration-token=/dev/stdin
helm upgrade plugin-dbtrail oci://ghcr.io/dbtrail/charts/plugin-dbtrail \
  --version 0.180.0 \
  --namespace "$OPENEVEREST_NAMESPACE" --reuse-values \
  --set dbtrail.registrationTokenSecret.name=dbtrail-registration
```

Create each Secret before the upgrade that names it: without it the plugin's
new pod does not start. Read what each token can do, outside the plugin too,
before you set it: it is in the plugin's README, with every setting, how a
database is matched to a DBTrail server, and the prototype's limits.

[Plugin README](https://github.com/dbtrail/dbtrail/blob/main/integrations/openeverest/README.md)
