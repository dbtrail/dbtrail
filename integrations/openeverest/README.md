# DBTrail tab for OpenEverest 2 (prototype)

DBTrail is an open source replica built for reports: heavy PostgreSQL and MySQL queries come back in seconds, without touching production.

This is a generic plugin for [OpenEverest](https://openeverest.io) 2 that
adds a **DBTrail** tab to the page of a database OpenEverest runs. For that
database it shows:

- whether reports are ready: the state of DBTrail's copy of the database
  (not prepared, being read with DBTrail's progress line, ready, or failed),
  and, once the copy is ready, the command that connects to DBTrail's port
  for reports, from a pod of the cluster. In this version the first full
  read of the database into the copy is a command you run in the DBTrail
  pod; the tab shows it (see [Reports](#reports));
- whether a DBTrail installed with its Helm chart records the database, and
  the state of that capture;
- whether its settings let DBTrail record it, and what to change when they do
  not;
- optionally, a History view: its recent changes, and the SQL that undoes the
  ones a user selects (see [History view](#history-view));
- optionally, a **Turn on DBTrail** button that adds the database to DBTrail
  and starts recording it (see [Turn on DBTrail](#turn-on-dbtrail)), and a
  button that creates DBTrail's own login on the database (see
  [DBTrail's login on a database](#dbtrails-login-on-a-database)).

With the default values the plugin only reads. Turn on DBTrail is what
changes something in DBTrail, and creating DBTrail's own login (see
[DBTrail's login on a database](#dbtrails-login-on-a-database)) is the one
thing that changes something in the database; both need the registration
token and a user's request. Its pod
holds no Kubernetes credentials. The undo SQL is generated text; nothing in
the plugin can run it.

**Status:** a prototype. It runs on OpenEverest **2.0.0**, and on the
pre-releases 2.0.0-alpha.1 and 2.0.0-alpha.2 (see
[OpenEverest versions](#openeverest-versions)). Plugin versions up to
0.179.0 do not install on OpenEverest 2.0.0.

## How it works

```
OpenEverest UI (DBTrail tab) -> everest-server (plugin proxy, user's token) -> plugin backend
plugin backend -> Everest API, as the user: the Instance, and its connection details,
                  and, for Turn on DBTrail, the user's own permissions
plugin backend -> the database: its settings (read only), and, to create
                  DBTrail's own login, that account and its grants
plugin backend -> DBTrail's web interface, with its read-only monitoring token:
                  GET /api/servers, and for the one server that records the
                  database GET /api/servers/{id}/monitor, /baseline, /first-run
                  and /copy-jobs
plugin backend -> DBTrail's web interface, with its history token (only when set):
                  GET /api/events, POST /api/recover, for one server
plugin backend -> DBTrail's web interface, with its registration token (only when
                  set, and only on a click): POST /api/servers,
                  POST /api/servers/{id}/monitor/start,
                  POST /api/servers/{id}/source-login,
                  PUT /api/servers/{id}/route with {"capture_account": true}
```

- With the monitoring token the plugin sends those GET requests only.
  DBTrail lets that token read the server list, capture state and the state
  of the copy, and
  refuses it any other method, and the routes that return row data or query
  a source database. The plugin never logs in to DBTrail and never holds its
  admin password.
- With the history token, set only for the History view, the plugin sends
  `GET /api/events` and `POST /api/recover` and nothing else. `POST
  /api/recover` generates SQL and never runs it.
- With the registration token, set only for Turn on DBTrail and DBTrail's own
  login, the plugin sends the three POST requests above and that one PUT, and
  nothing else.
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

You need OpenEverest 2.0.0 (or 2.0.0-alpha.1 or 2.0.0-alpha.2) and, for the DBTrail half, DBTrail installed
with its Helm chart from this repository. The chart and the image must both
come from the DBTrail release that adds the web interface's monitoring token
to the chart (dbtrail/dbtrail#3685): that chart makes the token in its Secret
(named after its release) under the key `monitoring-token` and hands it to the
web interface, and that image reads it. A newer image under an older chart has
no token to read, and DBTrail 0.171.0 and earlier have neither. The plugin
goes into the namespace OpenEverest runs in; set it once, and the commands
of this page use it:

```bash
# The namespace OpenEverest runs in: openeverest-system on a new 2.0.0
# install, everest-system on one migrated from OpenEverest 1 and on
# 2.0.0-alpha.1 and 2.0.0-alpha.2. This prints it:
#   kubectl get deploy -A | grep everest-server
OPENEVEREST_NAMESPACE=openeverest-system
```

Copy the token into that namespace, through a pipe so it never appears on a
command line:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.monitoring-token}' | base64 -d \
  | kubectl -n "$OPENEVEREST_NAMESPACE" create secret generic dbtrail-monitoring --from-file=monitoring-token=/dev/stdin
```

If the first command prints nothing, DBTrail's Secret has no
`monitoring-token`: upgrade DBTrail's chart, or, with your own Secret
(`existingSecret`), add the key to it and restart DBTrail's pod. The plugin's
chart reads the copy from `dbtrail.tokenSecret` (by default the Secret
`dbtrail-monitoring`, key `monitoring-token`). Make that Secret before
installing the plugin with a `dbtrail.url`: without it the plugin's pod does
not start (Kubernetes reports `CreateContainerConfigError`, naming the
missing Secret).

The plugin gets a copy, and no permission to read Secrets in DBTrail's
namespace: reading the one with the token would also let it read the
passwords next to it. After DBTrail's token changes, copy it again and
restart the plugin. If DBTrail refuses the token, the tab says so and shows
the command above.

Build the image (from this directory):

```bash
docker build -t <registry>/openeverest-plugin:0.1.0 .
```

Each DBTrail release tag from the first one after v0.172.0 also publishes
the image, `ghcr.io/dbtrail/openeverest-plugin:<X.Y.Z>` (amd64 and arm64),
and the chart, `oci://ghcr.io/dbtrail/charts/plugin-dbtrail` version
`<X.Y.Z>`, which installs that image
(`.github/workflows/openeverest-plugin-publish.yml`). The entry for the
OpenEverest hub, and how to submit it, are in [`hub/`](hub/SUBMITTING.md).

### PostgreSQL

DBTrail installed with `deploy/helm/dbtrail-postgres`. The tab checks
`wal_level`, `max_replication_slots`, `max_wal_senders`,
`max_slot_wal_keep_size`, the publication (`dbtrail.publication`, default
`bintrail_pub`) and the `REPLICA IDENTITY` of its tables, in the database the
instance publishes. When it publishes none, they are checked in the database of
the one DBTrail server that records the instance, and in `postgres` when no
DBTrail server records it. When DBTrail's list of servers cannot be read,
more than one of its servers may record the instance, or the one server that
records it does not say which database it records (its entry in DBTrail's
list has no `source_database`), the plugin does not know that database: the
settings of the whole server are still checked, the publication and `REPLICA
IDENTITY` rows say they were not, with no statement to run, and the notice
over them says why.

```bash
helm install plugin-dbtrail chart/plugin-dbtrail -n "$OPENEVEREST_NAMESPACE" \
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
helm install plugin-dbtrail chart/plugin-dbtrail -n "$OPENEVEREST_NAMESPACE" \
  --set image.repository=<registry>/openeverest-plugin \
  --set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 \
  --set dbtrail.family=mysql \
  --set dbtrail.portHost=dbtrail-mysql.dbtrail.svc.cluster.local
```

The tab knows XtraDB Cluster by its Provider name, `percona-xtradb-cluster`
(the `spec.providerRef.name` of its instances); the Helm chart that installs
that provider is named `provider-percona-xtradb-cluster`. PostgreSQL's
Provider is `percona-postgresql` on OpenEverest 2.0.0 and was
`provider-percona-postgresql` on the alphas.

On 2.0.0-alpha.1 with the `provider-percona-xtradb-cluster` chart 0.5.1, the CA the
instance publishes (from `<name>-ssl`) does not verify the certificate its
server presents (signed by the CA of `<name>-ssl-internal`), and the tab says
so. For XtraDB Cluster, set `databaseTLS=encrypt` (`helm upgrade` with
`--reuse-values --set databaseTLS=encrypt`): the checks and DBTrail's own
login then use TLS without verifying the server, for every instance this
installation connects to. On MySQL a server in the middle can then take the
passwords they send, the published account's and the new account's (see
[Limits of the prototype](#limits-of-the-prototype)).

## Reports

Reports read DBTrail's copy of the database through DBTrail's port. The copy
exists only after one full read of the database, which reads every table
DBTrail records once and loads the database while it runs. The **Reports**
row of the tab says where that stands, read with the monitoring token:

| Row | What it means | Connection line |
| --- | --- | --- |
| Not prepared | DBTrail records the database and has no copy of it. The row shows the command that takes the full read, `kubectl -n <namespace> exec <release>-0 -- dbtrail snapshot run <server>`, in a box with a Copy button. When full reads are turned off where DBTrail starts, it says so instead, since DBTrail would refuse the command. | Not shown |
| Reading the database | A full read is running. The row shows DBTrail's progress line. When DBTrail's snapshot folder holds an earlier copy, the row says so. | Shown when an earlier copy exists |
| Ready | A copy exists. When the last full read left tables out, the row says how many and names `dbtrail snapshot status <server>`, which lists them. DBTrail keeps that count in memory, so it is shown only while DBTrail has not restarted since that read. | Shown |
| Failed | The last full read failed. The row says why when DBTrail names the cause (a missing permission, an old mydumper, no disk), and otherwise names `dbtrail snapshot status <server>`, which shows DBTrail's own message, and shows the command that takes the full read again, in a box with a Copy button. When DBTrail's snapshot folder holds an earlier copy, the row says so, and that if DBTrail started the read on its own that copy may not get updates until a full read works. | Shown when an earlier copy exists |
| Not known | DBTrail did not say, and the row says what happened: it answered an HTTP error, refused the token, did not answer in time, or does not know the server. | Shown, as before the plugin read the copy |

The command of the full read runs in DBTrail's pod, `<release>-0`: both of
DBTrail's charts run DBTrail in a StatefulSet named after the release, with
one replica, whose default container has the `dbtrail` command. It names
DBTrail's namespace and release as the command that prints the port's
password does (see [Turn on DBTrail](#turn-on-dbtrail)); when they are
not known it shows `<namespace>` and `<release>`, and the row says which to
replace. When the server's name, the namespace or the release holds a
character a terminal or a page does not show as itself (a control character
such as a line break or an escape, a format character such as a bidi
override or a zero-width space, a line or paragraph separator), the plugin
sends no command: the row says to run `dbtrail snapshot run` with the
server's name and why there is no box, the sentence that points at
`dbtrail snapshot status` leaves the name out too, and the plugin's log names
which of the three holds it. The connection line to the port and the command
that prints its password follow the same rule, over the server's name,
DBTrail's namespace and release and `dbtrail.portHost`: when one holds such a
character, the tab says why it shows neither. A command wider than its box
wraps inside it, so the whole line can be read and selected by hand. After
**Turn on DBTrail** starts recording, its message points at the command in
the Reports row; it shows the command itself, or the same words, only when
the row does not show it. When DBTrail's checks warn about the rights of the
account it connects with, the tab says **DBTrail's own login** before that
warning, whose commands create a role by hand.

The plugin reads `GET /api/servers/{id}/baseline`, the last full read this
DBTrail process ran, and, when that says nothing ran (as after a restart of
DBTrail, which forgets it), `GET /api/servers/{id}/first-run`, whose snapshot
step DBTrail fills from its snapshot folders. While a read runs or after one
failed, that step's state says so and not whether an earlier copy is there,
so the plugin reads its `snapshot_exists` field, which DBTrail fills from the
same folders in every state of the step. The row then says a fact: a copy is
in the snapshot folder and reports read it, or there is none.

DBTrail 0.175.0 and earlier do not send that field, and a DBTrail that could
not read its snapshot folders leaves it out. Then the plugin reads
`GET /api/servers/{id}/copy-jobs`, DBTrail's history of copy jobs, which it
keeps on disk, to see whether an earlier run (a full read, an update of the
copy or a restore) left a copy. The history says only that a run once left
one: it does not see a copy made from the command line, a snapshot folder
that was changed, or files removed by hand. So the row then says reports
read that copy while it is in DBTrail's snapshot folder, and, when the
history names none, that reports that worked before the read still read the
earlier copy. The
three reads share one limit of 5 seconds. The tab reads the state every 30
seconds, also while a full read runs, since each read also checks the
database's settings. The tab never shows DBTrail's error texts nor the names
of the tables a read left out: they can name tables.

With DBTrail's PostgreSQL port refused for the server, the row says whether
the copy is ready and leaves out what reports read, since the notice below it
says they cannot read through the port yet.

In this version the first full read is a command. The tab does not start it:
DBTrail's registration token does not start full reads.

### Allow forwarding (PostgreSQL)

DBTrail's PostgreSQL port answers for a server only once it may send to the
database what the copy does not answer. With the registration token the
plugin gives that answer for the account DBTrail captures with (`PUT
/api/servers/{id}/route` with `{"capture_account": true}`), and only when
that account is DBTrail's own login, the one **DBTrail's own login** creates.
It never does for the account OpenEverest publishes, which can do
everything, nor for an account made by hand: the notice then says to create
DBTrail's own login first, and names the published account only when DBTrail
connects with it. That sentence comes first in the notice, and DBTrail's own
message, with the commands that do the same by hand, is folded under it. A
server with a forwarding user of its own is left as it is. The port sends, as
that login, reads only, and only of tables of the copy. On MySQL and MariaDB
there is nothing to allow: DBTrail's MySQL port does not forward with the
capture account.

Two places do it:

- **DBTrail's own login**: once DBTrail connects with the new login, the
  plugin allows the forwarding for it, and the plan says so before the click.
  It comes after the change of login because DBTrail takes the answer back
  whenever the capture account changes.
- An **Allow forwarding** button under the port's notice, for a server that
  already uses DBTrail's own login and whose port still waits (the login was
  created with an earlier release of the plugin, or DBTrail refused the first
  time). The tab says what the click allows and runs it on a confirmation. It
  needs the same permission as Turn on DBTrail (`update` on the instance), and
  shares its one-click-at-a-time rule.

The result says how it went, with DBTrail's own reason when it refuses. A
yes DBTrail saved while its port still does not forward is said as not done,
with DBTrail's note. A yes DBTrail saved with a warning (it could not check
what the login may do) is drawn as a warning, not as a success, and still
says it was saved. A DBTrail that does not let the registration token call
the route is older than this plugin, and the tab says to upgrade it.

The result says what happened at the click, under the line "Result of the
click at" with the time it was pressed, and never what the port does now: it
stays on screen until the next click, while the card above it is read again
every 30 seconds. Only the card says whether the port answers for the
database. If the forwarding is turned off later on DBTrail's side, the card
shows the port's notice and the button again, and the result still says what
DBTrail saved at that time. The result also stays when a later read finds
DBTrail not answering.

## History view

The tab's History view lists the recent changes of the database being viewed
(time, table, type, changed columns, and the row before and after), with
filters by schema, table, type and time. Select up to 20 changes and
**Generate undo SQL**: the plugin asks DBTrail for the SQL that undoes them,
newest first, each change in its own transaction, and shows it in a read-only
box with a Copy button. Nothing is run: there is no button that runs SQL, and
the plugin has no way to run it.

What the undo SQL does, before you run it:

- Undoing an older change can overwrite later changes to that row, or match
  no row and change nothing (0 rows affected): the statement finds the row by
  its key, or by all its columns when the table has no primary key, and a later
  DELETE or key change leaves nothing to match. When the list shows a newer
  change to a selected row that is not selected, the History view names it
  next to the SQL. To undo several changes to one row, use Restore in the
  DBTrail console.
- One change per row. Each change is undone by its own request to DBTrail,
  and the plugin cannot tell the order two changes to one row were applied in
  (two can share a timestamp, which is when a statement started). A change to
  a row that already has a selected change cannot be selected, and the plugin
  refuses such a request. To undo several changes to one row in the right
  order, use Restore in the DBTrail console. Changes to a table without a
  primary key count as one row per table. An UPDATE that changed a row's key
  is listed under its old key, so the plugin sees the row before it and after
  it as two rows.
- Each change is its own transaction. If one fails, the ones above it are
  already applied: check the table before running the rest again.
- If DBTrail writes no statement for a selected change (for example a row of a
  MariaDB system-versioned table it skips), or no longer finds it, the plugin
  generates nothing for the selection and says which change and why.
- The list carries the DBTrail server it was read from. If the server that
  records the database is a different one when you generate the SQL, the
  plugin refuses and asks you to reload the list.

It needs DBTrail's history token, from a DBTrail release after 0.172.0
(0.172.0 and earlier have none). DBTrail's chart keeps it in its release
Secret under the key `history-token`. Copy it into the plugin's namespace
through a pipe, so it never appears on a command line:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.history-token}' | base64 -d \
  | kubectl -n "$OPENEVEREST_NAMESPACE" create secret generic dbtrail-history --from-file=history-token=/dev/stdin
```

Then set `dbtrail.historyTokenSecret.name` (the key defaults to
`history-token`):

```bash
helm upgrade plugin-dbtrail chart/plugin-dbtrail -n "$OPENEVEREST_NAMESPACE" --reuse-values \
  --set dbtrail.historyTokenSecret.name=dbtrail-history
```

Without it the History view says it is not set up, with these steps. If the
token in the Secret is empty, has a space inside, or is the monitoring token,
the plugin does not use it, the status card keeps working, and the History
view says why. If DBTrail refuses it, the History view says so and shows the
command above.

**The risk, plainly.** There is one history token for the whole plugin, and
DBTrail does not tie it to a database: it reads the change history, row
values included, of every database DBTrail records, and generates undo SQL
for any of them. The plugin narrows each request: it reads the database and
its connection details with the viewer's own OpenEverest token, matches them
to exactly one DBTrail server, and sends that server's id itself on every
request, ignoring any server the browser names. A database DBTrail does not
record gets a "no DBTrail server records this database" answer, and one that
more than one server may record gets a refusal; neither gets another
database's rows. But anyone who holds the token itself, outside the plugin,
can read every database's history. Keep it in a Secret that only the plugin
reads, and do not reuse the Secret for anything else.

## Turn on DBTrail

With DBTrail's registration token, the Status tab of a database DBTrail does
not record has a **Turn on DBTrail** button. It asks once for confirmation,
and, for a database DBTrail does not have yet, which databases to record. Then
it:

1. reads the database and its connection details with the viewer's own
   OpenEverest token, and looks for it in DBTrail's server list;
2. adds it, when it is not there, as `<instance>.<namespace>`, with the
   databases chosen;
3. asks DBTrail to start its capture. DBTrail runs its own checks first. When
   one fails, the tab shows it with its fix, and on PostgreSQL the block of
   commands DBTrail writes for it. The database is then in DBTrail and is not
   being recorded: fix it and press again.
   When the checks pass with warnings (a table without a primary key, for one),
   the capture starts and the tab lists them.

Pressing twice does not add the database twice. A server DBTrail already has
for it, stopped or given up on, is started with the settings saved in it.
DBTrail does not tell a server somebody stopped from one that never started,
so the confirmation says the capture is stopped and that this starts it again.

**The account.** DBTrail connects with the account OpenEverest publishes in the
connection details, which is usually the administrator, and keeps its password.
The tab names the account before the click. The plugin sends the password to
DBTrail once, does not store it, and never logs it or shows it.

**What DBTrail connects to.**

- The address must be a Kubernetes service name. The plugin completes a bare
  name with the instance's namespace, and refuses an IP address or another
  domain.
- It connects over TLS only: `ssl_mode` `required` on MySQL and MariaDB,
  `sslmode=require` on PostgreSQL. A server without TLS is not recorded: on
  MySQL and MariaDB it is not added, and on PostgreSQL it is added, with its
  password, and left stopped with the failed check shown.
  **Neither checks the server's certificate**, so they protect against someone
  who only listens, not against someone in the middle. This is less than the
  plugin's own checks do by default (`databaseTLS: verify`), and the plugin has
  no way yet to hand DBTrail the CA. To verify the certificate, add the
  database in DBTrail's web interface instead: with the TLS mode `verify-ca`
  and the CA file on MySQL and MariaDB, or with an address that carries
  `sslmode=verify-full&sslrootcert=<file>` on PostgreSQL.
- An XtraDB Cluster is recorded through its HAProxy Service, as in
  [DBTrail's Kubernetes docs](../../docs/kubernetes.md#add-it-and-take-the-first-copy).
  Behind ProxySQL, MySQL Router or a proxy the plugin cannot identify, it
  refuses: recording through those is not tested.
- On a Percona PostgreSQL instance with pgBouncer it adds the primary,
  `<name>-primary.<namespace>.svc`, never the pooler. When the plugin cannot
  tell whether the address is a pooler, it refuses.
- On PostgreSQL the server reads the publication `dbtrail.publication`, which
  must exist (nothing creates it), and a replication slot named
  `bintrail_<database>`, which DBTrail creates when capture starts, as it does
  for a server added by hand. A slot holds the server's WAL while DBTrail is
  not reading it: see
  [the replication slot](../../docs/postgres.md#5-the-replication-slot--created-for-you).

**The databases it records.** The tab lists the databases the instance has
now, read with the account OpenEverest publishes when the tab asks for the
status, and the plugin reads the list again when the click arrives: a name the
instance no longer has, or one the tab did not offer, is refused, and nothing
is added.

- On MySQL and MariaDB the tab lists every database but `mysql`, `sys`,
  `information_schema` and `performance_schema`, all chosen at first. DBTrail
  records the ones chosen and no other: a database created later is not
  recorded. Once recorded, the tab names the list and says that adding a
  database to it is not done from the tab yet. It gives no command for that:
  saving a longer list with `dbtrail server edit --schemas` does not make
  DBTrail record the added database today. When the saved list holds a name
  the plugin cannot read as a database (a control character, longer than 64
  characters, or only `information_schema` and `performance_schema`), the tab
  names it and says to look at the server in DBTrail. The list is also what
  DBTrail's own login gets its
  grants on (see
  [DBTrail's login on a database](#dbtrails-login-on-a-database)). An instance
  with no database of its own yet gets no button: create one, and the tab
  offers it. Before, Turn on added such an instance with no list, which
  records every database.
- On PostgreSQL, when OpenEverest publishes a database name, that one is
  recorded and nothing is listed. When it publishes none (Percona PostgreSQL
  publishes only a URL that ends in `/postgres`), the tab lists the databases
  the account may connect to, templates left out, and you choose one: DBTrail
  records one database per server, and the slot is named after it. The tab
  then shows the server of that database as the one that records the
  instance, and reads its settings in that database; when DBTrail also has a
  server of `postgres` there, that one is. DBTrail's own login gets its
  grants in that database and is checked there; when DBTrail's server does
  not say which database it records, the button refuses and grants nothing.
- A database is not offered, and the tab names it and says why, when DBTrail's
  list of databases cannot hold its name as it is: a comma, a line break, a
  control character such as a tab, or a space at the start or the end; a name
  longer than 64 characters on MySQL and MariaDB or 63 bytes on PostgreSQL;
  or a name that is not valid UTF-8 (a `SQL_ASCII` PostgreSQL database can
  have one). When every database is left out, the tab offers no button.
- If DBTrail already has the database when the click arrives (another click,
  or someone, added it), the click starts it with its saved settings, and the
  tab says the databases chosen were not used.

Because the button now reads the list of databases first, it is not offered,
and the tab says why, in each case where that read fails:

- the CA certificate OpenEverest publishes does not verify the server's
  certificate under `databaseTLS: verify`, the default. This is the case on
  XtraDB Cluster (provider-percona-xtradb-cluster 0.5.1): install the plugin
  with `databaseTLS: encrypt`;
  on Percona PostgreSQL (provider-percona-postgresql 0.7.3) the published CA
  verifies the server, so the list is read with the default install;
- the instance publishes no CA certificate, under `databaseTLS: verify`;
- the plugin pod cannot reach the database;
- the database does not answer within 5 seconds;
- the database refuses the account, or asks for password or md5
  authentication under `databaseTLS: encrypt`.

Before, a MySQL or MariaDB instance in one of these cases was offered the
button and added with no list. On PostgreSQL with a published database name
nothing is read, so nothing changes. Each refusal also names the other way
in: `dbtrail server add` in the DBTrail pod.

**What it does not do.** Reports read DBTrail's copy, and the copy needs a
first full read: `kubectl -n <namespace> exec <release>-0 -- dbtrail snapshot run <server>`. The
**Reports** row of the tab shows that command until the copy is ready (see
[Reports](#reports)). On
PostgreSQL, DBTrail's port also needs to be told it may send to the database
what the copy does not answer; until then the tab shows DBTrail's own message,
with the command, in place of the connection line.

DBTrail turns its port on when the plugin adds the first database DBTrail
has, unless someone turned the port on or off before; the password is the
key `port-password` of DBTrail's Secret, and the plugin never gets it. Beside
the connection line the tab shows the `kubectl` command that prints that key,
and says when to type the password: kubectl prints "If you don't see a
command prompt, try pressing enter." while the client already waits for its
password, whose question never shows. An Enter pressed then is an empty
password and ends the session, and what is typed before that line shows on
screen and is still sent to the client, so a password typed then and again
after it is sent twice and refused. The
command names DBTrail's namespace and release from `dbtrail.namespace` and
`dbtrail.release`, else from `dbtrail.url` when its host is a Service name
(`<release>.<namespace>.svc`, with or without `.cluster.local`, or a bare
`<release>` in the plugin's namespace). With any other host it shows
`<namespace>` and `<release>`. When `dbtrail.portHost` is empty, as by
default, the connection line reaches the port's Service of that same
release, `<release>-postgres` (or `<release>-mysql` for a MySQL DBTrail), as
DBTrail's charts name it; when the release is not known, the line shows
`<release>` too. A `dbtrail.portHost` that is set is used as it is. The tab
says which placeholders to replace, in the line or in the command. With
DBTrail 0.175.0 and earlier the port stays off after **Turn on**, and the
connection line is refused until someone runs `dbtrail port on` in the
DBTrail pod. Upgrading does not change that for a DBTrail that already has
databases, since only the first one turns the port on: run
`dbtrail port on` in the DBTrail pod once. DBTrail's log says so each time
the plugin adds a database while the port is off.

While the port is off, the tab shows no connection line: it says the port is
turned off and names that command. The plugin reads this from DBTrail's list
of servers and never turns the port on. A DBTrail that does not say whether
its port is on (0.175.0 and earlier) keeps the line, as before.

To set it up, use a DBTrail release after 0.173.0 (0.173.0 and earlier have no
registration token), copy the key `registration-token` of its Secret, and name
the copy:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.registration-token}' | base64 -d \
  | kubectl -n "$OPENEVEREST_NAMESPACE" create secret generic dbtrail-registration --from-file=registration-token=/dev/stdin
helm upgrade plugin-dbtrail chart/plugin-dbtrail -n "$OPENEVEREST_NAMESPACE" --reuse-values \
  --set dbtrail.registrationTokenSecret.name=dbtrail-registration
```

The Secret and its key must exist before the upgrade: without them Kubernetes
does not start the plugin's new pod (`CreateContainerConfigError`), and the tab
goes on in the pod from before the upgrade only until that one is replaced.
If the first command prints nothing, DBTrail's Secret has no such key. A token
that is empty, has a space inside, or equals the monitoring or the history
token is not used: the tab says why, and everything else keeps working.

**Who may press it.** A user who may read the database's connection details
(`read-connection`) and update it (`update`) in OpenEverest. The plugin asks
OpenEverest, with the user's token, before it calls DBTrail to add or start
anything, and refuses when the answer does not come or cannot be read:
whether the user may update the instance (`POST /v1/self-access-reviews`,
operation `updateInstance`) on 2.0.0-alpha.2, and for the user's own
permissions (`GET /v1/permissions`) on 2.0.0-alpha.1, which has no such
route. Without `update` the tab says so and
shows no button. OpenEverest running without RBAC lets every user do both.
On 2.0.0-alpha.2 OpenEverest answers that question only to a plugin whose
Plugin object declares `update` on instances, so the chart declares it when
it is given a registration token, and only then (see
[OpenEverest versions](#openeverest-versions)).
Each click is in the plugin's log: the user the token names, the
database, how it ended, and the failed checks and warnings.

**The risk.** DBTrail stores that account's password and the change history,
row values included, of the databases chosen in the tab (on PostgreSQL, the
one database it names), and whoever can open DBTrail can
read them. The token itself, outside the plugin, adds any database of the
cluster to DBTrail for someone who has a login on it; it reads no row data.
Keep it in a Secret only the plugin reads.

A click has 25 seconds. When DBTrail takes longer (a server with many
databases, or a slow one), the tab says the database may have been added:
press again. If it never fits, add it with `dbtrail server add`.

## DBTrail's login on a database

Turn on DBTrail uses the account OpenEverest publishes, which can usually do
much more than DBTrail needs. Once DBTrail records the database, the plugin
can create a login of DBTrail's own with only what DBTrail reads, and hand it
to DBTrail (`GET` and `POST /api/own-login` on the plugin, and
`POST /api/servers/{id}/source-login` on DBTrail). It needs the registration
token, the same permissions as Turn on DBTrail, and a DBTrail that has that
route; an older one answers that it does not, and nothing changes.

It works in two steps. The first reads the database and DBTrail and shows the
plan: the account, the SQL, and why. The second runs it, and only if nothing
in the plan changed since it was read.

In the tab it is the section **DBTrail's own login**, under the DBTrail card,
on a database DBTrail already has:

- The section says which account DBTrail connects with now. That comes from
  the status (`dbtrail.source_user` in `GET /api/status`, which the plugin
  takes from DBTrail's list of servers), so it follows the status as the tab
  reads it again every 30 seconds. When the status could not be read again,
  the line is not shown: the tab keeps the older status with a warning, and
  the account in it may be the one from before a click. Opening the tab reads
  no plan and logs in to no database.
- **Show what it would do** reads the plan and shows it: the login it would
  create or replace, the SQL with the password left out (with a Copy button),
  and the plugin's notes. Nothing is changed by it. This is the only time the
  plugin logs in to the database before a confirmation. A user who may not
  update the database, or a database behind ProxySQL or MySQL Router, reads
  the plugin's reason here instead of a plan.
- **Confirm and create the login** (or **replace**) sends the hash of the plan
  on screen. A plan that only has SQL to run by hand, that is already done or
  that the plugin refuses has no such button.
- When the plugin refuses the click (the plan changed, another click is
  running, the database or DBTrail said no), the tab shows its answer, reads
  the plan again and shows it again. Only a new confirmation runs it.
- Some of the plugin's answers cannot say how the click ended:
  - DBTrail's answer did not arrive, or does not say how it ended.
  - What answered was not DBTrail: a proxy, a service mesh or another server,
    with none of DBTrail's own words.
  - DBTrail was busy with an earlier change of this login, or one ended a
    moment ago without DBTrail's answer.
  - MySQL refused a statement partway, so the account may exist without every
    grant.
  - The database dropped the session while the account was written.

  The plugin marks those with `"outcome_unknown": true` next to `error`, and
  the tab reads the field, never the words. It keeps the answer on screen as
  a warning, reads no plan and offers nothing to confirm until
  **Show what it would do** is pressed again.
- How the last click ended stays on screen until another click ends, under
  the line "Result of the click at" with the time it was pressed (the
  browser's local time), because the account line and the plan above and
  below it keep changing. **Dismiss this result** takes it away; the tab
  never does by itself.
- While it runs the button is disabled and the tab says it can take up to two
  minutes. The tab waits 120 seconds for the answer, longer than the plugin's
  100. The result of a click shows on the tab of its own database only:
  opening another database before it ends loses it, and the account line says
  how it ended on the way back.
- How a click ended (its result, or the plugin's refusal) stays on screen
  until another click ends.
- The result is the plugin's own text. It is shown as success only when
  DBTrail answers that it uses the new login, that its capture runs, and
  nothing else came with it; DBTrail's failed checks and warnings are listed
  under it. On PostgreSQL it is a warning when DBTrail did not let its port
  forward as the new login (refused, an older DBTrail, or no answer), and when
  DBTrail warned that it saved the forwarding without checking what the login
  may do.
- When no answer arrives, the tab says the result is not known and asks to
  wait a minute for the account line to say which login DBTrail uses. It does
  not send the click again.

- **The account DBTrail uses now is never changed.** The new one is named
  after the instance (`dbtrail_<instance>`, cut to 32 characters on MySQL and
  63 on PostgreSQL) and is marked as the plugin's: on MySQL 8.0.21 and later
  with an account attribute, on PostgreSQL with a comment on the role. An
  account of that name without the plugin's mark, or with another
  instance's, is left alone and the plan says so.
- **MySQL:** `'dbtrail_<instance>'@'%'`, so it may log in from any address.
  It gets `REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, BACKUP_ADMIN,
  PROCESS` on `*.*` and `SELECT, SHOW VIEW` on each database the DBTrail
  server records, the same lines DBTrail's web interface writes. A `_` or `%`
  in a database name is escaped (`shop\_1`), so the grant covers that
  database only; with `partial_revokes` on, MySQL reads the name as written
  and it is not escaped. The plugin refuses when the DBTrail server records
  every database (it has no list: name them with `dbtrail server edit
  <name> --schemas`), and when DBTrail does not require TLS to the database
  (`ssl_mode` other than `required`, `verify-ca` or `verify-identity`).
- **PostgreSQL:** a role with `LOGIN REPLICATION`, `CONNECT` on the database,
  `USAGE` on the schemas of the publication and `SELECT` on its tables. The
  plugin creates no publication and no slot. The password reaches the
  database as a SCRAM-SHA-256 verifier. Every query of the plugin runs in a
  transaction with `search_path` set to `pg_catalog, pg_temp` for that
  transaction only, and its lock is a transaction lock, so a pgBouncer in
  transaction mode keeps nothing of them.
- **PostgreSQL behind pgBouncer:** on a Percona PostgreSQL instance with a
  pgBouncer proxy, the plugin reads the plan, creates the role and logs in as
  it on the primary, `<name>-primary.<namespace>.svc`, the host DBTrail
  records from, and not through the pooler OpenEverest publishes, in the
  database DBTrail records (the one chosen in the tab when OpenEverest
  publishes no database name): the
  operator's pgBouncer looks roles up with `pgbouncer.get_auth`, which leaves
  out every role with `REPLICATION` except `postgres`, so the new role cannot
  log in through it. With `databaseTLS: verify` the primary's certificate is
  verified against the CA the database publishes, under the primary's name.
  The plugin refuses, before changing anything, when it cannot tell the
  primary from a pooler (Turn on DBTrail refuses those instances too), when
  it cannot form the primary's Service name, when the published address
  names a Service ending in `-pgbouncer` (also an address that is not
  `<service>.<namespace>.svc`: its first label is checked), and when the
  DBTrail server for the database was saved with the address OpenEverest
  publishes: it then gives the `dbtrail server edit --host=` command that
  points the server at the primary. The other refusals, and a failed login
  to the primary, say how to give DBTrail its own login by hand.
- **A PostgreSQL role that exists is never kept.** Any role with `CREATEROLE`
  can write the plugin's comment on a role it makes, so the plugin takes back
  what it gives, drops the marked role and creates it again, in one
  transaction. It never runs `DROP OWNED BY`, which would also drop a row
  security policy naming the role and, in cascade, what the role granted to
  others: when the role has anything the plugin did not give, the database
  refuses to drop it and nothing changes. The plan refuses, and shows the SQL
  to look, while the role owns an object, or while a replication connection
  is logged in as it or as a role dropped since (one keeps streaming after its
  role is dropped, and one may be DBTrail's own capture from an earlier
  click). When the account OpenEverest publishes may not read what kind of
  session another role has (it lacks `pg_read_all_stats`), such a session
  counts as one. The change waits 5 seconds at most for a lock another
  transaction holds, then stops with nothing changed.
- **When the plugin cannot do it**, the plan shows the SQL to run by hand
  instead: on MariaDB and MySQL before 8.0.21 (no place for the mark), and
  when the account OpenEverest publishes lacks what it takes (on MySQL,
  `CREATE USER` and each privilege `WITH GRANT OPTION`; on PostgreSQL, a
  superuser, or from 16 on `CREATEROLE` and `REPLICATION` with each grant
  `WITH GRANT OPTION`).
- **The password** is 28 characters from a random source, made per click. It
  goes to the database and to DBTrail and nowhere else: not to the browser,
  not to the plugin's log, not to an error.
- **Before DBTrail is told**, the plugin logs in as the new account and checks
  its grants. DBTrail then runs its own checks with it and keeps the old login
  if one fails. The new account stays in the database either way, and pressing
  again gives it a new password (on PostgreSQL, replaces it).
- One click at a time per database, shared with Turn on DBTrail, and a lock in
  the database for plugin pods side by side (not on XtraDB Cluster, which
  refuses `GET_LOCK`; the chart runs one pod). When DBTrail's answer is lost, the
  database stays busy for a little over a minute, since the change may still be
  running in DBTrail; that wait lives in the plugin pod's memory. A click can
  take up to 100 seconds, so the chart gives the pod 120 seconds to stop and
  the plugin waits up to 110 for a click to end.
- **If the tab shows the new account and DBTrail does not record**, DBTrail
  saved a password from an earlier click whose answer was lost, older than the
  one the database has. Point DBTrail back at the account OpenEverest
  publishes with `dbtrail server edit <server> -u <that account> -p` (it asks
  for the password), then press the button again.

To do it by hand instead, as DBTrail's Kubernetes docs show:
[MySQL](../../docs/kubernetes.md#a-user-in-your-mysql),
[PostgreSQL](../../deploy/helm/dbtrail-postgres/README.md#your-postgresql).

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
  shows no state or port line. On PostgreSQL with no published database
  name, the publication and `REPLICA IDENTITY` are then not checked.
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

## OpenEverest versions

The plugin API changed between the two alphas and again in 2.0.0, and one
chart and one image serve the three.

- **The Plugin object.** OpenEverest 2.0.0 serves the `Plugin` kind at
  `extensions.openeverest.io/v1` only, and the alphas at `v1alpha1` only.
  The chart writes the one the cluster serves (`v1` when it cannot tell,
  as in `helm template`). The `v1` object has `state` in place of
  `enabled`, the OpenEverest versions the plugin runs on
  (`compatibleHostVersions`, `>=2.0.0 <3.0.0`) and the annotation
  `openeverest.io/contract-version`, the OpenEverest release the chart was
  built and run against. Plugin versions up to 0.179.0 write `v1alpha1`
  always, so on OpenEverest 2.0.0 `helm install` refuses them with
  `no matches for kind "Plugin" in version "extensions.openeverest.io/v1alpha1"`.
- **The user's token.** OpenEverest 2.0.0 passes it to the backend in the
  header `OpenEverest-Delegated-Token`; the alphas in `X-Everest-User`. The
  backend reads both.
- **Provider names.** In 2.0.0 the PostgreSQL providers are
  `percona-postgresql` and `cloudnative-pg`; on the alphas they were
  `provider-percona-postgresql` and `provider-cloudnative-pg`. The tab and
  the backend know both.

- **What the plugin may ask OpenEverest for.** On 2.0.0-alpha.2 the backend
  gets a token for the user that is narrowed to what the Plugin object
  declares under `spec.access.delegated.permissions`; 2.0.0-alpha.1 reads
  `spec.permissions`. The chart writes both, and each version drops the field
  it does not know. A plugin installed on 2.0.0-alpha.2 from a chart before
  this one declares nothing there, and its tab cannot read any database
  ("the OpenEverest API does not let you read the instance").
- **`update` on instances.** The lists are `read` and `read-connection` on
  instances. With a registration token the 2.0.0-alpha.2 list also has
  `update`, because OpenEverest tells only a plugin that declares it whether
  the user may update an instance, which is what Turn on DBTrail, DBTrail's
  own login and Allow forwarding require of the user. The plugin asks that
  question and sends OpenEverest no request that changes an instance. Without
  the declaration those buttons refuse and say that the Plugin object does
  not declare it.
- **Who may open the tab.** On 2.0.0-alpha.2 and 2.0.0, with RBAC on, a user needs
  `use` on the plugin as well (`p, <user>, plugins, use, main/plugin-dbtrail`
  in OpenEverest's policy), or OpenEverest answers 403 before the plugin is
  reached.

- **Where OpenEverest is.** The hub installs a plugin into the namespace
  OpenEverest runs in, and names none: `openeverest-system` on a new 2.0.0
  install, `everest-system` on 2.0.0-alpha.1 and 2.0.0-alpha.2 and on an
  install migrated from OpenEverest 1. The chart names
  no namespace either. The plugin calls OpenEverest's Service in its own
  namespace: `everest`, the name on 2.0.0-alpha.1 and 2.0.0-alpha.2, and
  when there is none, `openeverest-server`, the name since 2.0.0
  (`http://openeverest-server.<namespace>.svc:8080`). Plugin versions up to 0.177.0 know the
  first name only: beside a Service of the other name their tab says "the
  OpenEverest API does not answer", until the chart is given the address
  (`everestAPIURL`). For an OpenEverest that is somewhere else, set
  `openeverest.url` to its address, or `openeverest.namespace` to its
  namespace (the plugin then calls `openeverest-server` there). These are
  the names OpenEverest's contract gives them, and the pod gets them as
  `OPENEVEREST_URL` and `OPENEVEREST_NAMESPACE`.

Run on 2.0.0 (2027-01-01, one-node k3s, OpenEverest's chart 2.0.0 in
`openeverest-system`, `provider-percona-postgresql` 1.0.0, one PostgreSQL 18
instance with pgBouncer, DBTrail 0.179.0), with the chart and a backend built
from this change: the install, the Status tab in the OpenEverest UI, the
settings check, Turn on DBTrail (capture running), History with rows written
after it, and DBTrail's own login to its end, with forwarding on. With RBAC
on: a user without `use` on the plugin gets 403 from OpenEverest; a user
with `read` and `read-connection` only reads the status and History, and
Turn on DBTrail and DBTrail's own login refuse and name the missing
`update`. The published 0.178.0 and 0.179.0 charts were run there too, and
do not install. Not run there: MySQL, XtraDB Cluster, MariaDB and
CloudNativePG instances, an install migrated from OpenEverest 1, and an
install from the Plugin Hub's button (the Helm command of its entry was run).

The published 0.180.0 was then run on a new OpenEverest 2.0.0 (2027-01-02,
the same setup), installed with the commands of the hub entry: the install,
the tab in the UI, Turn on DBTrail, History and DBTrail's own login.

Run on 2.0.0-alpha.2 installed in `openeverest-system` (2026-12-29, one-node
k3s, one PostgreSQL instance with pgBouncer, DBTrail 0.177.0, RBAC off): with
the published plugin 0.177.0, the status, Turn on DBTrail and History; with
this change, the status with the Service named `everest` and, after renaming
it with the core chart's `server.service.name`, with `openeverest-server`,
where 0.177.0 does not reach the API. Not run: an OpenEverest release after
2.0.0-alpha.2 (there is none yet), and `openeverest.url` and
`openeverest.namespace` on a cluster (the chart's and the backend's tests
cover them).

Run on 2.0.0-alpha.2 (2026-12-26, one-node k3s, `provider-percona-postgresql`
0.8.0, one PostgreSQL 18 instance with pgBouncer, DBTrail 0.175.0, RBAC on):
the Status tab in the OpenEverest UI, the settings check, History, Turn on
DBTrail, DBTrail's own login, and the refusals of a user without `update` and
of a Plugin object that does not declare it. Not run there: MySQL, XtraDB
Cluster, MariaDB and CloudNativePG instances, and Allow forwarding to its
end (DBTrail 0.175.0 does not have the route it calls).

## Limits of the prototype

- Every user who can open the tab sees, for the databases OpenEverest lets
  them read, what the monitoring token reads: whether DBTrail records the
  database and the state of that capture. The token reads the same for every
  user.
- With a history token, every user who may read a database's connection
  details in OpenEverest sees that database's change history, row values
  included. OpenEverest has no permission of its own for "read the history";
  the plugin uses `read-connection` as the closest one. The plugin has no
  roles or profiles of its own.
- Undo SQL for several changes is one request to DBTrail per change, one
  after another, inside the 20 seconds the plugin gives one answer. On a slow
  index, 20 changes can run out of that time; the tab then says so and shows
  no script. Select fewer.
- It never changes a database's settings (#3465).
- The chart adds no NetworkPolicy and no `imagePullSecrets`, and the plugin
  reaches DBTrail's web interface over plain http inside the cluster, as the
  DBTrail charts expose it, so the monitoring token, the history token and
  the row history it reads when set, and the registration token and the
  database's password when a user turns DBTrail on, cross the cluster's network
  unencrypted. With an https `dbtrail.url` whose certificate the plugin does
  not trust, it sends nothing and the tab says so.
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
  match DBTrail servers, as the address Turn on DBTrail adds and as the host
  the own-login button logs in to, and only for
  `provider-percona-postgresql`; the
  settings check uses the published host, which works
  through pgBouncer. This stays until OpenEverest publishes the primary
  endpoint (openeverest/openeverest#3493).

## Develop

```bash
cd backend && go test -race ./...
npm ci && npm test && npm run build   # writes backend/dist/main.js
bash chart/test.sh                    # needs helm
```

CI runs the three (`.github/workflows/openeverest-plugin.yml`) when anything
under `integrations/openeverest/` changes.
