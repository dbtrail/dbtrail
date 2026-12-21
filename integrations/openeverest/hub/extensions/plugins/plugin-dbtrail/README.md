# DBTrail

An OpenEverest generic plugin that adds a **DBTrail** tab to the page of a
database instance. The tab shows whether [DBTrail](https://dbtrail.com)
records that database, the state of that capture, and which database
settings capture needs.

By default it only reads. In releases after 0.173.0, with DBTrail's optional
registration token, it also has a button that adds the database to DBTrail and
starts recording it, with the account OpenEverest publishes for that database.
The plugin changes nothing in the database, and its pod holds no Kubernetes
credentials.

> Prototype for OpenEverest 2.0.0-alpha.1, whose plugin API can still change.

## Source

- **Plugin source:** https://github.com/dbtrail/dbtrail/tree/main/integrations/openeverest
- **Chart:** `oci://ghcr.io/dbtrail/charts/plugin-dbtrail`
- **Image:** `ghcr.io/dbtrail/openeverest-plugin`

The chart and the image carry the version of the DBTrail release they were
published with.

## What you need

- OpenEverest 2.0.0-alpha.1.
- For the capture state: DBTrail 0.172.0 or later, installed with its Helm
  chart. Without it, the tab only checks the database's settings.

## Permissions

- The tab reads an instance and its connection details with the user's own
  OpenEverest session, so a user sees settings only for instances whose
  connection details they may read (`read-connection`).
- It reads DBTrail with DBTrail's read-only monitoring token, on two GET
  requests: the server list and one server's capture state.
- Turn on DBTrail is off unless `dbtrail.registrationTokenSecret` is set. Then
  a user who may read an instance's connection details and update it can turn on
  its capture, and DBTrail stores that account's password.

## Install

Copy DBTrail's monitoring token into `everest-system` (here DBTrail's release
and namespace are both `dbtrail`):

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.monitoring-token}' | base64 -d \
  | kubectl -n everest-system create secret generic dbtrail-monitoring --from-file=monitoring-token=/dev/stdin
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
  --version 0.173.0 \
  --namespace everest-system \
  --set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 \
  --set dbtrail.family=postgres \
  --set dbtrail.portHost=dbtrail-postgres.dbtrail.svc.cluster.local
```

### MySQL and MariaDB

For DBTrail installed with its `dbtrail` chart. The tab checks `log_bin`,
`binlog_format`, `binlog_row_image`, GTIDs and `binlog_expire_logs_seconds`.

```bash
helm install plugin-dbtrail oci://ghcr.io/dbtrail/charts/plugin-dbtrail \
  --version 0.173.0 \
  --namespace everest-system \
  --set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 \
  --set dbtrail.family=mysql \
  --set dbtrail.portHost=dbtrail-mysql.dbtrail.svc.cluster.local
```

Every setting, how a database is matched to a DBTrail server, and the
prototype's limits are in the plugin's
[README](https://github.com/dbtrail/dbtrail/blob/main/integrations/openeverest/README.md).
