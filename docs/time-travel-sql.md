# Time-Travel SQL Setup

This walkthrough takes you from zero to running a working time-travel query against your MySQL:

```sql
SELECT * FROM _flashback.orders AS OF '2026-05-02 10:00:00' WHERE id = 12345;
```

The query is answered by `bintrail shim`, an in-process MySQL-protocol server (a subcommand of the `bintrail` binary) that intercepts the virtual `_flashback`, `_diff`, and `_snapshot` schemas and resolves them against your DBTrail index plus any rotated archives (local directory or `s3://` prefix). ProxySQL sits in front of both your real MySQL and the shim, routing each query to the right backend. The shim only cares that the index exists and `archive_state` is current — whatever keeps `binlog_events` populated (typically `bintrail stream`).

```
┌─────────────┐     :6033       ┌──────────┐    real query     ┌────────────┐
│ your app    ├────────────────►│ ProxySQL ├──────────────────►│ MySQL      │
└─────────────┘                 │          │                   └────────────┘
                                │          │  _flashback.*     ┌────────────┐
                                │          ├──────────────────►│ bintrail   │
                                │          │  _diff.*          │ shim       │
                                │          │  _snapshot.*      │ (:3308)    │
                                └──────────┘                   └────────────┘
```

## Three ways to run time-travel SQL

There are three ways to put `AS OF` SQL in front of your data; they differ only
in *how the client connects*:

1. **The MySQL port of `bintrail-console`: one port for every monitored
   server (multi-source).** If you already run `bintrail-console watch`, the port
   turns on when the first server is added, unless it was turned off before;
   otherwise turn it on in the web
   interface (**Connect a SQL client**) or with `dbtrail port on`. It serves
   `_flashback` / `_snapshot` / `_diff` for *every* server in the
   web interface, routed by the connection username. No separate `bintrail shim`
   process, no hand-built index DSN. See [the MySQL port](#the-mysql-port-multi-source)
   below. Start here if you run `watch`. This port also answers **ordinary
   SQL on the copy** (joins, aggregations, anything the console's SQL card
   takes): see [Ordinary SQL on the copy](#ordinary-sql-on-the-copy).
2. **A dedicated terminal: point `mysql` straight at a standalone shim (no
   ProxySQL).** Simplest for a single index. The shim already speaks the MySQL
   protocol, so an analyst connects a `mysql` client directly to it and runs
   `_flashback` / `_snapshot` / `_diff` queries. Trade-off: that connection
   answers *only* time-travel queries (a normal `SELECT` against a real table
   returns `ER_NOT_SUPPORTED_YET`, 1235; the standalone shim has no copy to
   read). Use it when a person or tool just needs to read historical state
   from one index.
3. **Transparent routing with ProxySQL in front (the rest of this guide).** Needed
   only when an application's *normal* connection must mix live queries and
   `AS OF` queries on the same endpoint. ProxySQL routes virtual-schema queries
   to the shim and everything else to your real MySQL.

All three speak the **MySQL** protocol. A **PostgreSQL** operator can instead run
single-row `AS OF` over the **PostgreSQL wire protocol** from `psql` with
`bintrail-pg flashback` (same grammar, no MySQL client required). See
[Interactive `AS OF` from `psql`](postgres.md#interactive-as-of-from-psql).

<a id="the-embedded-port-multi-source"></a>
### The MySQL port (multi-source)

DBTrail has one MySQL port: **3309**. One endpoint time-travels any server
you monitor, with no `bintrail shim` container, no `--profile flashback` and
no per-source DSN to discover.

**Who serves it.** A process of its own, the router (`bintrail-console
router`), and nothing else. The capture process (`bintrail-console watch`)
opens no MySQL port. In the Docker Compose stack the router is the `router`
service; in the deb and rpm packages it is the `bintrail-router` service.
Both start it for you. See
[The router](#the-router-the-process-that-serves-the-port) for the process
itself, and
[Upgrading](#upgrading-from-a-version-with-the-port-inside-watch) if you
used `--flashback-listen` before.

**Turn it on in the web interface.** On **Settings → MySQL clients**, the
**Connect a SQL client** panel has a **Turn on** button. Turning it on
creates the port's own password and shows it once (it starts with `bfp_`);
**New password** replaces it, and **Turn off** closes the port and
disconnects its clients. No flag and no restart. The router follows that
saved setting: off, it does not listen; on, it listens. The setting and the
password are kept in `console-mysql-port.yaml` beside the servers file, so
they survive a restart. That file holds the password as the client types it
(MySQL-protocol authentication needs it that way), readable only by the
user DBTrail runs as. On DBTrail's machine, `sudo dbtrail port connect shop`
opens the `mysql` client already logged in, with that password: see
[From the terminal](console.md#from-the-terminal).

**The address.** The router listens on `127.0.0.1:3309` unless it is started
with another address (`--listen`, or `BINTRAIL_ROUTER_LISTEN`). The panel
does not ask for an address: its ready-to-copy `mysql` line carries the one
the router says it listens on. When the router cannot be asked, the line
carries the usual port, 3309, and the panel says it is not a confirmed one.
The Docker Compose stack publishes the port on the host loopback as 3309:
connect from that machine, or through a tunnel from another one. For clients
on other machines that verify the port's certificate, see
[TLS on the port](#tls-on-the-port).

**Engine Routing.** The same panel has its switch (**Turn routing on**, **Turn
routing off**), and shows who answered for the server picked in the sidebar:
how many statements MySQL answered and how many the copy did. See
[Engine Routing](#engine-routing-mysql-answers-the-copy-takes-the-heavy-reads).

**Routing is by username.** Connect as the target
server: its registry **ID** (robust; the `X-Bintrail-Server` value shown in the
web interface) or its display **name**. The password is the one created in
the web interface. If the router was started with an access token (`--token`
/ `BINTRAIL_CONSOLE_TOKEN`), the token works as a password too, while the
port is on. A token does not open the port by itself.

```sh
# the web interface shows each server's id/name in the switcher
mysql -h 127.0.0.1 -P 3309 -u 7f4d577430b48821 -p
mysql> USE myapp;   -- optional: seeded from the server's source DSN when known
mysql> SELECT * FROM _flashback.orders AS OF '2026-05-02 10:00:00' WHERE id = 12345;
```

<a id="application-login"></a>
**An application login: a server's own username and password.** A proxy in
front of your application, such as ProxySQL, logs into every backend with
the username and password the application logged into it with. With the
port's password alone, that would mean giving your application's MySQL
account the port's password. Instead, save the application's username and
password on its server, and the port takes them for that server:

```sh
curl -X PUT -H "Authorization: Bearer $CONSOLE_TOKEN" -H 'Content-Type: application/json' \
  http://127.0.0.1:8090/api/servers/7f4d577430b48821/port-login \
  -d '{"user": "shop_app", "password": "the application password"}'
mysql -h 127.0.0.1 -P 3309 -u shop_app -p   # answered for that server
```

- **It opens that server and no other.** Its password is accepted under its
  own username only: not under another username, not as the port's
  password. The port's password and the token still work with every
  username, the login's included.
- **The username must stay one name on the port.** It cannot be another
  server's name or id, another server's login, a server group (case is ignored for these
  checks, though MySQL, and the port, compare usernames by case), `default`,
  or end in `@copy`; and a server cannot be named or renamed after another
  server's login. At most 32 characters, no spaces at either end. A
  registry file edited by hand into a username that means two servers is
  refused at connect time, never resolved by whichever comes first.
- **Changing or removing it closes its connections.**
  `DELETE /api/servers/{id}/port-login` removes it; a `PUT` with another
  username or password replaces it. Either change closes the connections
  opened with it: at once when
  the process that saved it serves the port, within a few seconds in the
  router, which reads the server registry again every two seconds. A
  connection opened under the login's username with the port's password is
  closed too, and reconnects. While the router cannot read the server
  registry (a file broken by a hand edit, or gone), it accepts no
  application login's password and closes the connections opened with one;
  the port's own password and the token still work, under any username.
- **It never opens a closed port**, and the console never returns the
  password: `GET /api/servers` shows `port_user` and `has_port_password`
  (both left out when the server has no login).
  It is kept in `console-servers.yaml`, as typed (MySQL-protocol
  authentication needs it), in a file only the user DBTrail runs as can
  read. It is the password of a real account of your application: treat
  that file as you treat the application's own configuration.
- **What the port does with it is what it does with any connection** to that
  server: Engine Routing, the copy, and read-only or not, as the port is
  configured. `<login>@copy` (the copy alone) is answered only with the
  port's own password: the login's password opens its exact username. The
  audit records a login's connections under the server (`server:<id>`), not
  under the application's username.
- **It needs the port's default authentication**, `mysql_native_password`,
  which checks the saved password on every login. Under
  `caching_sha2_password` a server may accept a user's last good password
  from its cache, so a rotated login would keep working: there, logins are
  not offered and only the port's own password opens it.
- **A login password opens the server it belongs to at that moment, by
  its id.** The port decides that at login, from the same reading of the
  registry that offered the password, and never looks the username up
  again: a login moved, or its server deleted, while a client logs in
  cannot open any other server (a deleted one answers "removed while
  connecting").
- **A proxy can move a pooled connection to another application.** ProxySQL
  keeps a pool of connections to each backend and hands one opened for one
  application to another with `COM_CHANGE_USER`. The port answers it: it
  asks for the password again with the challenge the connection logged in
  with, checks the answer against the new user's passwords (its login's, or the port's own), and binds the
  connection to that user's server as a new connection would be, with the
  same rule about which server a login password opens. What the previous
  user had is gone: its prepared statements, its connection to the source
  and its place in the revocation of its login. A refused change closes
  the connection, which is never left on the previous user: a wrong
  password answers `1045`, a malformed packet `1835`, a username that names
  no server (with the port's password) `1049`.
  `COM_RESET_CONNECTION` binds the connection afresh to the user it has,
  in the database it had chosen; a connection opened with a login is
  refused (and closed) if any login changed since it logged in, since a
  reset asks for no password. Both work under `mysql_native_password`;
  under `caching_sha2_password` a change of user takes the port's own
  password only, as logins are not offered there.
- **The application's collation reaches the port through ProxySQL.**
  ProxySQL passes on the collation the application asked for (measured
  with ProxySQL 2.6.6: `mysql-default_collation_connection` does not
  replace it), and the port opens the session on MySQL under it (#2810).
  For the copy to answer, the application must ask for
  `utf8mb4_0900_ai_ci` or `utf8mb4_unicode_ci`: in Go,
  `collation=utf8mb4_0900_ai_ci` in the DSN; in Python with PyMySQL, the
  same collation in `connect()`. An application on its driver's default
  `utf8mb4_general_ci` (both of those) gets from MySQL the answer to every
  statement whose text that collation can change, and from the copy the
  others (#2836) — which since #3718 includes a statement whose string
  literals are all ASCII, unless the connection's collation orders two of
  its own texts (see the session table below). The
  `mysql` client asks for `utf8mb4_0900_ai_ci` already.
- **Who can save it:** the same permission as the port's password
  (`settings:write`), and never from a session with a data access policy.
  The MySQL clients page saves it too, under *A proxy in front*, for the
  server picked in the sidebar, while the port is on.

<a id="monitor-login"></a>
**A monitor login: for a proxy's health checks.** ProxySQL checks every
backend with one monitor username and password
(`mysql-monitor_username` / `mysql-monitor_password`), your MySQL included.
Without a login for it on the port, every check of the port is refused and
both sides log the refusal every few seconds. Save on the port the same
username and password your MySQL monitor account has:

```sh
curl -X PUT -H "Authorization: Bearer $CONSOLE_TOKEN" -H 'Content-Type: application/json' \
  http://127.0.0.1:8090/api/flashback/monitor-login \
  -d '{"user": "monitor", "password": "the monitor password"}'
```

- **It opens no server.** A connection opened with it answers what
  ProxySQL's monitor sends and nothing else: `PING`, the
  `SET wait_timeout=N` it sends after the first check on each new monitor
  connection, and the
  read_only check (`SELECT @@global.read_only read_only` and its
  variants), answered `1`. That check is only sent when the port is in
  `mysql_replication_hostgroups`, and a `0` would move the port to the
  writer hostgroup: the port is a reader. Every other statement answers
  `1227`. Do not set `max_replication_lag` on the port's entry in
  `mysql_servers`: the replication-lag check is refused, and so are the
  Galera and Group Replication checks.
- **Its username is the monitor's alone.** Only the monitor password opens
  it (not the port's password), and the monitor password opens no other
  username. The username follows the same rules as an application login,
  and no server or application login may take it (nor it theirs; the API
  ignores case for these checks); a file edited by hand into a username
  that also names a server is refused at connect time.
- **Changing or removing it closes its connections**
  (`DELETE /api/flashback/monitor-login` removes it), within a few seconds
  in the router, which reads the port's settings again every two seconds.
  A hand edit of the file reaches the router the same way; the port inside
  `watch` reads it at its next change from the web interface, or at
  restart. A port turned off, or a settings file that cannot be read,
  accepts no monitor login either. Replacing or removing it, like any
  login change, also makes the next
  `COM_RESET_CONNECTION` on a connection opened with an application login
  close that connection, which the proxy reopens. A saved monitor login
  that cannot be used (a file edited by hand into a server's name, say)
  is refused, logged once, and named in `monitor_error` on
  `GET /api/flashback`.
- **From the web interface:** the MySQL clients page saves and removes
  it under *A proxy in front*, while the port is on.
- **Saved before the first server:** saving it does not turn the port on or
  off, so the port still turns on when the first server is added, and the
  monitor login is kept.
- **Not with an address set at startup.** When the port's address is set
  where DBTrail is started, the monitor login is not available: the routes
  answer `409` and the port accepts no monitor login.
- **The rest is an application login's:** it is kept in the port's
  settings file (`console-mysql-port.yaml`) as typed, never returned
  (`GET /api/flashback` shows `monitor_user` and `has_monitor_password`),
  offered under `mysql_native_password` only, and saved with
  `settings:write`. A proxy may change a pooled connection's user to the
  monitor and back (`COM_CHANGE_USER`).

<a id="ordinary-sql-on-the-copy-embedded-port-only"></a>
### Ordinary SQL on the copy

A server can hide tables and columns from this SQL: see
[Hiding tables and columns from SQL](console.md#hiding-tables-and-columns-from-sql).
On such a server, time travel (`_flashback`, `_snapshot`, `_diff`) is off.
The same connection runs ordinary read-only SQL over the server's Parquet
copy, the snapshots and the archived change log, exactly as the console's
**SQL** card does: same locked DuckDB child process, same views, the same
2 GB of memory and 60 seconds per statement by default. Two things differ:
the row cap (10,000 rows on this port by default, where the card shows
1,000; under Engine Routing a large result is sent from a file instead,
below), and how many statements run at once (below).
A statement that is not time travel is handed to it:

```sql
mysql> SHOW DATABASES;                       -- the copy's schemas, plus main (the events view)
mysql> SHOW TABLES;                          -- the views in the current schema
mysql> SHOW FULL TABLES;                     -- the same, with a Table_type column, as some client libraries ask
mysql> SHOW COLUMNS FROM orders;
mysql> SELECT status, count(*) FROM orders GROUP BY 1;
mysql> SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id LIMIT 20;
mysql> SELECT count(*) FROM events WHERE table_name = 'orders';   -- only with the change log on local disk, see below
```

What to know before relying on it:

- **There are no transactions on it.** On a connection the copy alone answers
  (`<server>@copy`, or a server group), `BEGIN`, `START TRANSACTION`,
  `COMMIT` and `ROLLBACK` are accepted and do nothing, because client
  libraries send them on their own: SQLAlchemy sends a `ROLLBACK` as it
  connects.
- **`SHOW CREATE TABLE` describes, it does not recreate.** On the same
  connections `SHOW CREATE TABLE` is answered
  ([#3958](https://github.com/dbtrail/dbtrail/issues/3958)), because it is how
  SQLAlchemy and pandas read a table's columns and primary key. The types are
  the ones the port sends, not the source's: a `varchar(20)` reads `longtext`,
  a `timestamp` reads `datetime(6)`. The key's columns are in the table's own
  column order. There are no indexes, defaults or foreign keys, and a server
  group's table has no key, because two servers can hold the same one. A table
  that does not exist is error 1146, as on MySQL.
- **The SQL dialect is DuckDB's, not MySQL's.** The client is the transport;
  the statement is what the SQL card takes. Backtick-quoted names are read
  as MySQL reads them and sent in double quotes, and `STRAIGHT_JOIN` as the
  join it means, as with routing; a statement where that rewrite would be a
  guess (for example a `#` comment, a MySQL hint or version comment, a
  double-quoted string, a backslash in a string, a dollar-quoted string, a
  `--` comment with no space after it; the
  full list is under "Two things are translated") runs as written. `STRAIGHT_JOIN` is read as MySQL's
  keyword, so a column named `straight_join` must be quoted. `DATE_FORMAT`
  and MySQL's two-argument `DATEDIFF`, which DuckDB does not have, are
  written as DuckDB's `strftime` and `date_diff` where the answer is the
  same, and refused with how to write them otherwise (under "What a
  connection the copy answers alone refuses"). `GROUP_CONCAT` runs (DuckDB has it), and the order of its list
  can differ from MySQL's; `string_agg` is DuckDB's own spelling. `USE <schema>` works and sets
  where unqualified names resolve; the connection starts in the server's
  source database when the registry knows it. Schema and table names match
  without regard to the case of ASCII letters (`USE SHOP` and `FROM Orders`
  find `shop` and `orders`), which MySQL on Linux does not do by default
  (`lower_case_table_names=0`), so a statement that names a table in the
  wrong case works here and fails there. Letters outside ASCII are not
  folded: a schema `Été` is not found as `été`, and a `USE` of a name that
  is not found leaves the connection where it was.
- **`events` needs the change log on local disk, and the bundled stack keeps
  it in S3.** The capture process uploads each archived hour to the server's S3 location
  and removes the local file once the upload is confirmed, so on that stack a
  statement that reads `events` is refused with an error that says so, from
  the first uploaded hour on. (An hour whose upload is not confirmed yet is
  still on local disk; a folder with only some hours is not treated as the
  change log while S3 has them all, so `events` is still refused.) The tables are not affected. What to use
  instead: for one row's history, `_diff` on this same connection
  (`SELECT * FROM _diff.orders BETWEEN '2026-05-01' AND '2026-05-02' WHERE id = 12345`),
  which reads the archives in S3; for counts and grouping over the whole
  history, your own DuckDB reading the bucket, with a `views.sql` downloaded
  with **Include the change log** and **Works on another machine** ticked
  ([Dashboards](dashboards.md)). With Engine Routing on, an ordinary
  statement is planned on MySQL first, so `events` there means a table of
  that name on the source, never the change log.
- **Tested with the `mysql` command-line client.** A graphical client
  (DBeaver, Workbench) probes `information_schema` the MySQL way and may show
  an incomplete table tree; that has not been tested.
- **How many at once.** The router, which serves this port, works out how
  many statements run on the copy at once from the cores and the memory it
  may use ([The router](#the-router-the-process-that-serves-the-port)); its
  startup lines and `SHOW ROUTER STATUS` say the number. Statements for the
  same server can run at the same time. The SQL card of the web interface
  does not share these workers: it runs in the capture process, two
  statements at once by default (`watch --sql-max-in-flight`). A statement
  on the port waits for a worker for as long as its client stays connected:
  many clients at once are slower, not refused. A client that disconnects
  while waiting, or while its statement runs, leaves at once and frees its
  place. To refuse a statement that has waited too long, start the router
  with `--max-wait` (`ROUTER_MAX_WAIT` in `.env`, e.g. `30s`): past that
  time the client gets MySQL error 1203 ("SQL on the copy is busy"), or
  error 1040 with Engine Routing on (see
  [A busy copy](#a-busy-copy-the-read-waits-its-turn)). The wait is in the
  router's metrics: `bintrail_sql_slot_wait_seconds` and `bintrail_sql_slot_waiting`
  ([Observability](observability.md)). A
  statement past its memory (2 GB by default) goes on using a temporary
  folder of its own on disk, more slowly, up to four times its memory (8 GB
  by default) and never more than a share of the free space there, and fails
  only past that. The folder is under the system's temporary directory
  (`TMPDIR`), is removed when the statement ends; one a crash left behind is
  removed once it is ten minutes old, when the process starts or with a later
  statement. Where that directory is in
  memory (a `tmpfs`), statements do not spill and fail past their memory as
  before; the settings panel (Memory for SQL on the copy) says which. One whose tables have more than 384 MB of changes not merged into
  them yet is answered from the newest earlier copy in which they fit, with
  a warning (SHOW WARNINGS) naming that copy's time; with no such copy it is
  refused before it runs. Under Engine Routing it is not answered from an
  earlier copy: it goes to MySQL like any other refusal. A statement that
  reads `events` is not either, since the change log is not pinned to a
  copy. On a host with memory to spare, `--sql-memory`
  (env `BINTRAIL_CONSOLE_SQL_MEMORY`, at least 512MB) raises both: the line
  of changes moves with it, 768 MB at 4GB. Without the flag it can be set in
  the web interface (Settings, MySQL clients, Memory for SQL on the copy); the
  flag, when given, wins. The SQL card takes a saved change with its next
  statement, no restart. The router reads the saved value once, when it
  starts, so a change reaches the port when the router is restarted. The
  SQL card shows the memory and the line in force. Each statement can take that much at once, times
  the router's workers. For a team or a
  dashboard tool, each reader's own DuckDB on the bucket is the way to scale
  reads (see [Dashboards](dashboards.md)): it runs on the reader's machine and
  adds no load to the capture host. The trade-off: bucket permissions replace
  the console's access rules, and the data is as fresh as the last snapshot
  and the last archived hour. The router's log at debug level, the
  `phases_ms` field of the SQL card's response, and the
  `bintrail_sql_statement_phase_seconds` histogram say where each
  statement's time went.
- **Text ignores case, as on MySQL, but not accents.** `'Paid' = 'paid'`
  is true, `GROUP BY` and `SELECT DISTINCT` fold case, `ORDER BY` sorts the
  two together, and NULLs sort first on an ascending `ORDER BY` and last on
  a descending one, as on MySQL (`utf8mb4_0900_ai_ci`). Unlike MySQL,
  `'café' = 'cafe'`, `'ß' = 'ss'`, full-width letters and `'æ' = 'ae'` are
  false here, and punctuation and accented letters sort by code point. The
  full list, and why, is further down this page, at "The copy itself
  compares text". Not folded either: `LIKE`, `REGEXP`, `count(DISTINCT ...)`
  and `instr`/`position`/`contains`. The duplicate removal of `UNION`,
  `INTERSECT` and `EXCEPT` folds case but keeps whichever spelling it meets
  first (`'a'` or `'A'`), and folds no accents. A column MySQL
  declares under a `_bin` collation compares byte by byte here too
  (`code = 'ab'` does not match `'AB'`, and it groups and sorts by code
  point; an `ENUM` or `SET` column is the exception in `ORDER BY`, where
  MySQL sorts it by the position of the value in the column's definition
  and the copy by the text); a `_cs` column is still case-insensitive here. The same applies
  to the SQL card; a DuckDB of your own over the same files (see
  [Dashboards](dashboards.md)) keeps DuckDB's defaults. Under Engine
  Routing none of this reaches a client: a statement whose answer these
  differences would change goes to MySQL ("Under Engine Routing" in "The
  copy itself compares text", further down).
- **`SELECT *` returns a table's columns in the table's own order**, the
  one MySQL returns, and so do `t.*`, a star over a join and `SHOW COLUMNS`.
  The snapshot files hold the columns sorted by name, and the copy used to
  return them that way, so a client that reads a row by position got other
  columns with no error. The order comes from the `CREATE TABLE` stored with
  each snapshot, so it is the order the table had at its last full snapshot,
  a column added with `AFTER` or `FIRST` included. Three kinds of table still differ
  from MySQL, and each table's view says which applies to it (in the file
  `bintrail views --pin-snapshot` writes, as a comment above the view):
  - **A table whose snapshot carries no `CREATE TABLE`** (a snapshot written
    by a version before 0.5, a file whose footer cannot be read) has no
    order to go by: `SELECT *` returns its columns sorted by name. Name the
    columns to read it by position. A table of a PostgreSQL source carries
    its shape in another form and gets its order and its types from it
    ([how each type reads](postgres.md#how-each-type-reads-in-sql-on-the-copy)).
  - **A generated column** (`GENERATED ALWAYS AS ... STORED` or `VIRTUAL`,
    and a MariaDB system-versioning period column) is not in a snapshot, so
    the copy's `SELECT *` has one column fewer than MySQL's and naming the
    column is an error here.
  - **An invisible column** (MySQL 8.0.23+, MariaDB 10.3+) is in the
    snapshot and has no such attribute here: the copy's `SELECT *` returns
    it, in its declared place, where MySQL's leaves it out.

  One more difference is the join's and not the table's: a star over a join
  written with `USING` or `NATURAL` returns the join's columns first on
  MySQL, and where the left table has them here.

  Under Engine Routing none of these reaches the client, because MySQL
  answers such a statement: see below. The SQL card has no routing: it
  answers from the copy, with these differences. A views file that follows later snapshots
  (the default of `bintrail views`, see [Dashboards](dashboards.md)) keeps
  the files' order, sorted by name, for every table.
- **`SET time_zone`, `SET sql_select_limit` and `SET sql_mode` are applied
  or refused, never ignored.** They used to be answered with an empty OK and
  read by nothing, so a client that had set its zone got answers computed in
  UTC. On a connection that runs ordinary SQL on the copy (not under Engine
  Routing, where every `SET` is MySQL's) each one is now handled, in every
  spelling (`SET time_zone = ...`, `SET SESSION ...`, `SET @@session....`,
  several assignments in one `SET`, a prepared `SET`), and `SELECT
  @@time_zone`, `@@sql_mode` and `@@sql_select_limit` answer what the
  connection set:
  - **`time_zone`** becomes the copy's session zone for that connection.
    `NOW()`, `CURDATE()`, `UTC_TIMESTAMP()` and `UTC_DATE()` are MySQL's
    there (#2611): a date and time with no fraction, or a date, on the wall
    clock of the session's zone (UTC for the last two), from the copy's
    host clock at the start of the statement. That is on the MySQL port: the
    SQL card keeps DuckDB's own `now()`. Under Engine Routing a statement
    that calls them goes to MySQL when the session's zone is a name
    (`America/New_York`), because near a clock change a wall clock there can
    stand for two instants or for none; under UTC and a whole-hour offset
    the copy answers. Under Engine Routing `CURRENT_TIMESTAMP`, `LOCALTIME`
    and `LOCALTIMESTAMP` (with or without `()`) are sent to the copy as
    `NOW()`, and `CURRENT_DATE` as `CURDATE()`, under the same rules; without
    Engine Routing they are the copy's own keywords (a date and time with its
    zone and microseconds). Without Engine Routing the copy answers them under a
    name too, and within an hour of a clock change a comparison with a
    `TIMESTAMP` column can come out an hour away from MySQL's. `NOW()` and the columns that are instants (a MySQL `TIMESTAMP`, the
    `events` view's `event_timestamp` and `commit_time`) are printed in it,
    a literal compared with one is read in it, and a `DATETIME` column stays
    the wall clock MySQL holds, in any zone. Applied: a zone name
    (`'America/Argentina/Buenos_Aires'`, case as in the time zone database),
    a whole-hour offset from `'-12:00'` to `'+14:00'`, `'UTC'`, `'SYSTEM'`
    (the port's own zone, UTC) and `DEFAULT`. Refused with error 1298: an
    offset with minutes (`'+05:30'`; use the zone name, `'Asia/Kolkata'`),
    `'-13:00'` and beyond, and a name that is not a zone. (A name this
    port's time zone database has and the copy's engine does not is accepted
    at the `SET` and refused, by name, by each statement that then runs on
    the copy.) Under a zone other
    than UTC, a table whose snapshot does not record its column types (a
    snapshot written before column types were embedded in it, or a
    PostgreSQL source) is refused with an
    error naming the table, because its `DATETIME` columns cannot be told
    from its `TIMESTAMP` ones; `SET time_zone = 'UTC'` reads it again. A
    statement that may read any table (`SHOW TABLES`, a query of the
    catalog) is refused the same way while the copy has such a table;
    `SHOW DATABASES` always answers.
  - **`sql_select_limit = N`** cuts a `SELECT` that has no `LIMIT` of its
    own at N rows, with no warning: the client asked for the cut. A `LIMIT`
    in the statement takes precedence, as on MySQL, and `SHOW` and
    `DESCRIBE` are not limited. It never raises the server's row cap: with N
    above the cap, the cap applies as if nothing were set (see the row cap
    below). `DEFAULT` and
    MySQL's own "no limit" value (18446744073709551615) remove it; 0 is
    refused.
  - **`sql_mode`** is recorded and reported back; no mode changes how the
    copy computes (the dialect is DuckDB's). A mode that changes how a
    statement's text is read is refused with error 1231, alone or in a list:
    `ANSI_QUOTES`, `PIPES_AS_CONCAT`, `NO_BACKSLASH_ESCAPES`,
    `HIGH_NOT_PRECEDENCE`, and the combinations that contain them (`ANSI`,
    `ORACLE`, `MSSQL`, `DB2`, `MAXDB`, `POSTGRESQL`). So is a name that is
    not a mode. `REAL_AS_FLOAT`, `ONLY_FULL_GROUP_BY`, the strict modes and
    the rest are accepted.

  A `SET` with several assignments is all or nothing: one refused assignment
  refuses the statement and applies none of it. `SET GLOBAL` (and `PERSIST`)
  of the three is refused: the port keeps settings per connection. The other
  variables a driver sets as it connects (`SET NAMES`, `autocommit`,
  `character_set_results`) are accepted as before, and may share a `SET`
  with these three. So may anything else in a `SET` the port already
  answered with an empty OK (one that opens with `SET NAMES`, `SET SESSION`,
  `SET @@session.` or one of the three, the shape a driver's connect
  statement has): its other assignments stay connection chatter, read by
  nothing, and only a `SET` the port refused before is still refused.
  `sql_mode` may be given as a string or computed from the current one with
  `CONCAT` and `REPLACE` over `@@sql_mode` and quoted strings, as Rails and
  several ORMs send it; any other expression is refused. The time-travel
  shapes read and print times in UTC (an `AS OF` literal without a zone is
  UTC, see [Step 6](#step-6--run-a-time-travel-query)), so on a connection
  whose `time_zone` is not UTC a time-travel statement is refused with error
  1235 naming the zone, and `SET time_zone = '+00:00'` runs it again. The
  zone reaches the tables and the `events` view by name: a statement that
  reads a snapshot file directly (`read_parquet(...)`) under a zone other
  than UTC gets its `DATETIME` columns as instants, shifted by the offset.
  The standalone `bintrail
  shim`, which runs no ordinary SQL, accepts the three as connection chatter,
  as it always did.
- **Read-only, one SELECT per statement.** Anything else is refused with
  1064.
- **Under Engine Routing, a large result is sent from a file.** A
  statement the router sends to the copy has no row cap: MySQL would
  return every row. A result up to 64 MB is held in memory (8 MB for a
  prepared statement, whose binary encoding holds it twice); past that, the
  copy writes the rest to a file of its own in the system's temporary
  directory (`TMPDIR`), up to 2 GB, and the router sends it to the client
  row by row as the client reads it, then removes it. Measured on a
  100-warehouse CH-benCHmark through the port, end to end: Q10 (about 3
  million rows, no `LIMIT`) in 18 s, Q18 in 14.6 s, where MySQL took 214 and
  220 s. The files follow the rules of the copy's temporary space: none in
  a `tmpfs`, and all those being sent at once within half the free space
  there. When there is no room for one, a result past the memory is
  refused on the copy and MySQL answers it, and a statement whose plan
  estimates more rows than the row cap below goes to MySQL without being
  tried on the copy (step 5 of the ladder). A result past 2 GB is refused on the copy and MySQL answers it
  (`copy_refused`). A failure while the rows are being sent (the client
  stops reading, the file cannot be read) reaches the client as an error
  after the rows already sent, as one from MySQL does, and the statement is
  not run again on MySQL: the rows sent cannot be taken back. For a prepared
  statement whose result has number, date or time columns, the file is read
  through once before the first row, to declare each column with the type
  it would have in memory.
- **Without Engine Routing, a result with more rows than the row cap is an
  error, not a short answer.** On a connection the copy answers alone (routing off,
  a `@copy` user, a server that cannot be forwarded for), the statement
  fails with error 1104, which names the cap
  (10,000 rows by default) and the way out: add a `LIMIT` at or under the
  cap, or narrow the statement. Nothing is returned, so an application
  cannot take the first rows for the whole result. The cap is the port's
  own: `router --sql-port-max-rows` (env `BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS`,
  `SQL_PORT_MAX_ROWS` in the compose stack's `.env`) sets it, and the SQL
  card's 1,000 rows do not move with it. A result is also refused, with the
  same error code, past 64 MB, whatever its row count. A result held in
  memory is held by the
  router while it is sent, and takes a few times its size
  while it is prepared (measured: a 64 MB result of 100,000 rows, about 320
  MB at its peak). The number of workers bounds the statements running, not
  the connections receiving a result, so the port has a bound of its own:
  a result is counted only while the port holds less than 256 MB of results
  being sent, over all its connections, so it never holds more than that
  plus one result. While it holds that much, a statement is refused, before
  it runs when the port can tell, with error 1203 and "run the statement
  again in a moment"; under Engine Routing MySQL answers it instead
  (`copy_results_held` in the counter). The router's log says so, once a
  minute at most. A result stops counting when it has been written to the
  client, so a connection left open holds nothing. A client that reads
  nothing of an answer for 60 seconds is disconnected, as MySQL does at its
  `net_write_timeout`, and the log names its address; one that reads
  slowly is not. A result of exactly the cap's
  size is whole and is returned. The one cut that is not an error is the one
  the connection asked for: after `SET sql_select_limit = N`, with N at or
  under the cap, a `SELECT` with no `LIMIT` of its own returns its first N
  rows, silently. With N above the cap the cap still applies, and a result
  past it is the same error, which says the limit is above the cap. A
  listing (`SHOW TABLES`, `DESCRIBE`) takes neither a `LIMIT` nor the select
  limit, so its error points at `information_schema`, which does. (Under
  Engine Routing a result past the cap is not an error: MySQL answers that
  statement instead.) A text cell longer than the cell cap (1 MiB) is cut and
  marked, and raises a warning the client counts; `SHOW WARNINGS` reports
  it. A binary value longer than the cap is not returned cut, since nothing
  in its bytes could say so: the statement fails with error 1104, which says
  how many values were too long. (Under Engine Routing MySQL answers either
  statement instead, unless the statement asks for the copy with a hint.) A binary value counts for a third more than its bytes
  toward the size of a result. The console's SQL card keeps its own behaviour: it returns the first
  rows up to the cap and says on the page that there were more.
- **The copy has to be on local disk**, as for the SQL card. A server whose
  snapshots `watch` writes keeps them in its local folder. For a server whose
  snapshots are only read from S3, `bintrail-console watch` brings the newest
  ones to disk itself (see [SQL on a server whose snapshots are only on
  S3](console.md#sql-on-a-server-whose-snapshots-are-only-on-s3)); until the
  first one is there, ordinary SQL is refused with 1235 and says the local
  copy is not ready yet. A server with archive access disabled, or whose copy
  defines no view yet, keeps the time-travel shapes and refuses ordinary SQL
  with 1235 and the reason.
- **A current database the copy does not have** (the server's source
  database before its first snapshot, a typo in `-D`) is left alone:
  unqualified names then resolve in `main`, `SHOW DATABASES` and `events`
  keep working, and a name that fails to resolve says which database is
  missing from the copy.
- **Access is all or nothing.** The port authenticates on its own password
  (or the access token), which has no data profile and no table or column
  rules, so none apply here. It is the same rule the SQL card follows for a
  token session. Give this port to people who may read every table of every
  server.
- Every statement is written to the audit trail when one is installed
  (`shim` / `sql.run`: the statement, the schema, the row count).
- Column types are mapped to MySQL's (DuckDB `INTEGER` arrives as `BIGINT`,
  `DECIMAL(p,s)` as `DECIMAL`, `HUGEINT` (what `SUM` of whole numbers
  returns) as a `DECIMAL` with no fraction, as MySQL types that `SUM`,
  `TIMESTAMP` as `DATETIME`, `BOOLEAN` as 1/0, a `LIST`/`STRUCT` as JSON
  text, `MAP`/`UUID`/`INTERVAL` as text). A table's `BLOB`, `BINARY`,
  `VARBINARY`, `BIT` or spatial column, which the copy holds as bytes,
  arrives as a `LONGBLOB` in the binary character set and each value is its
  bytes, so a connector returns `bytes` (or `byte[]`) in every row (#3733).
  MySQL declares such a column by its own type (`GEOMETRY`, `BIT`,
  `VARBINARY`) and sends the same bytes for a `BLOB`, a `VARBINARY` and a
  spatial column. Inside a list or a struct, which the port sends as JSON
  text, a binary value is still its text when the bytes are valid UTF-8 and
  `0x` and hexadecimal when they are not. A date and time is declared with
  the fractional seconds MySQL declares and printed with exactly that many
  (a `DATETIME` with none, `12:00:00.120` in a `DATETIME(3)`), and a
  `TIMESTAMP` column as a `TIMESTAMP`, wherever the copy can tell them from
  the statement and the table's definition (#2849; the list is under Engine
  Routing, below). Where it cannot, the port without routing declares six
  and prints the digits the value needs, as before.

<a id="read-routing-mysql-answers-the-copy-takes-the-heavy-reads-experimental"></a>
### Engine Routing: MySQL answers, the copy takes the heavy reads
Engine Routing is on from the moment the port is first turned on (it was
off until turned on in earlier versions), and stays as it was saved after
that. Off, the copy answers every statement on the port, as described above,
and nothing is sent to MySQL.

A server's hidden tables and columns apply to what the copy answers. What the
port sends to MySQL runs under the forwarding account's grants instead, so
narrow those grants to match: **Settings**, **MySQL clients**, **Hidden from SQL**
lists what they can still read.

Turn it on in the web interface: **Settings**, **MySQL clients**, **Connect a
SQL client**, **Turn routing on** (or `PUT /api/flashback` with
`{"routing": true}`). It is a saved setting, `routing: true` in
`console-mysql-port.yaml`, the file beside the servers file that also holds
the port's switch and password. The router reads it and applies a change within a few seconds, closing the
connections that were open
([The router](#the-router-the-process-that-serves-the-port)). No flag turns
it on: `--route-max-copy-age` did in earlier versions and now only prints a
warning.

With Engine Routing on, a
connection on this port to a server that has a source DSN and a
[forwarding account](#the-forwarding-account) forwards every statement to
that MySQL over one upstream connection per client connection, with that
forwarding account, and MySQL's own answer comes back, errors included.
Every cell of a forwarded result is the text MySQL sent, unchanged: a
`FLOAT` holding `1e38` reads `1e38`, a `FLOAT(7,2)` `0.10` reads `0.10`
and an `INT ZEROFILL` `00042` reads `00042`. A
server with no forwarding account is not forwarded for: the account
DBTrail captures with never runs a client's statement on this port (with
`BINTRAIL_SQL_FRESH_WAIT` on, the router uses it only to read the source's
binary log position), so the copy answers that server alone. Resultsets are streamed to the client as they arrive, never held
in the router. The one exception is a `SELECT` whose plan says it is
expensive: it runs on the copy, and if the copy rejects it (DuckDB does not
know the syntax, the table is not in the copy, the result exceeds the
port's row or cell cap), MySQL runs it. A copy that is busy does not reject
it: the read waits its turn. It does not fall back onto MySQL because of load
([A busy copy](#a-busy-copy-the-read-waits-its-turn)). Nothing the client sends
needs to change. For what MySQL answers, the
behaviour is MySQL's; for what the copy answers, it is DuckDB's, and the
list below of where the two differ is what the feature's own testing is
still growing.

The port is read-only unless the router is started otherwise, so the
`UPDATE` in this example is refused with error 1290. Started with
`--route-read-only=false`, it goes to MySQL.

```
mysql -h 127.0.0.1 -P 3309 -u <server> -p shop
mysql> SELECT * FROM orders WHERE id = 42;                    -- MySQL (a point lookup)
mysql> SELECT status, count(*) FROM orders GROUP BY status;  -- the copy (a full scan)
mysql> SELECT GROUP_CONCAT(status) FROM orders;              -- MySQL (the copy would answer differently)
mysql> UPDATE orders SET status = 'paid' WHERE id = 42;      -- refused (read-only), or MySQL
```

One connection can ask for the copy alone while routing is on: connect as
`<server>@copy` (for example `-u shop@copy`).

The decision, in order, for every statement:

1. Not a `SELECT` (a write, `SHOW`, `BEGIN`, `SET`, `USE`, a client's
   connection chatter): **MySQL**. A `SET` does not keep the connection on
   MySQL: what it did to the session is read when a statement next heads
   for the copy (step 7). Three statements do, for the rest of the
   connection, because they change what later statements mean in a way the
   port cannot read back: `CREATE TEMPORARY TABLE`, `LOCK TABLES` and
   `PREPARE`.
2. Inside a transaction: **MySQL**, so a transaction reads its own writes
   and one consistent snapshot. That is an explicit one (`BEGIN` ...
   `COMMIT`), and every statement of a session with autocommit off
   (`SET autocommit=0`, a driver that starts that way, or a source whose
   sessions open that way), its first statement included, until the session
   sets `autocommit=1` again. A `COMMIT` under autocommit off only starts
   the next transaction (#2607).
3. A construct the copy would answer *differently* without an error
   (`GROUP_CONCAT`, `NOW(3)` and the clock forms the copy does not have:
   a fraction of a second (`CURRENT_TIMESTAMP(3)`, `LOCALTIME(6)`),
   `CURRENT_TIME`, `CURTIME`, `SYSDATE`, `UTC_TIME`, and `CURRENT_DATE` or
   `LOCALTIME` written as a quoted name or after a dot; `NOW()` or
   `CURDATE()` (and `CURRENT_TIMESTAMP`, `LOCALTIME`, `LOCALTIMESTAMP` and
   `CURRENT_DATE`, which the copy is sent as those two) next to arithmetic other than
   `INTERVAL`, which MySQL turns into a number, or after the `INTERVAL`
   (`NOW() - INTERVAL 1 DAY * 2`); `CURDATE()` or `UTC_DATE()` anywhere but
   compared with a `DATE`, `DATETIME` or `TIMESTAMP` column (`BETWEEN`
   included), inside `YEAR`, `MONTH`, `DAY` or `QUARTER`, as a whole
   argument of `DATEDIFF` or the date of `DATE_FORMAT`, or as a column of
   its own: stepped through `DATE_ADD` or outside a comparison (a date on
   MySQL, a date and time on the copy), compared with a string, a parameter
   or a text column (MySQL reads a time in it), picked among strings
   (`GREATEST`, `COALESCE`, `CASE`, `UNION`), or in a statement with a
   subquery, a `WITH` or a `HAVING`, or compared with a name the statement
   gives itself (`AS d`), which may stand for text; `NOW()` made a date and then
   stepped (`DATE(NOW()) - INTERVAL 1 DAY`); `UTC_DATE` and `UTC_TIMESTAMP`
   without parentheses; `STR_TO_DATE`,
   a `TIMESTAMPDIFF` outside the rules below, `TIMEDIFF`, a `DATEDIFF` that
   is not two arguments (see below), a call of a function whose name starts
   with `_bintrail_` (the copy's own functions, which MySQL does not have), `WEEK`, `YEARWEEK` and `EXTRACT(WEEK ...)`, a recursive
   CTE (`WITH RECURSIVE`), `COLLATE`, `CAST AS UNSIGNED`, `DIV`, a `/` outside the argument of
   `FROM_UNIXTIME` and outside the rule below, an `AVG` outside the rule below and MariaDB's `MEDIAN`, a whole number written from
   9223372036854775808 up, `RAND`, user and system
   variables, locking reads, `information_schema`, full-text `MATCH`,
   JSON functions and the `->`/`->>` operators, spatial functions
   (every `ST_` and `MBR` function, `Point`, `LineString`, `Polygon`,
   `MultiPoint`, `MultiLineString`, `MultiPolygon`, `GeomCollection`,
   `GeometryCollection`, MariaDB's names without a prefix such as `AsText`,
   `Contains` or `GLength`, but not `X`, `Y` or `LENGTH`) and a `CAST` or
   `CONVERT` to a spatial type (the copy holds a spatial column as the
   source's stored bytes in a plain `BLOB`; see
   [Map functions on the MySQL port](#map-functions-on-the-mysql-port) for
   the ones it does answer), a backslash inside a string
   literal, optimizer hints), and a backtick-quoted name the port will not
   rewrite for the copy (see "Two things are translated" below): **MySQL**.
   So are three spellings the copy always refuses, so that it is not tried
   in vain: `LIMIT offset, count`, `ORDER BY NULL` and `_binary'x'` (same
   section below). This step comes before the next two, so a `LIMIT 0, 20`
   the `LIMIT` rules would have kept on MySQL is counted as `veto`.

   `UNIX_TIMESTAMP(column)` and `FROM_UNIXTIME(number)`, the way a report
   buckets time by hour or day, go to the copy since #2493 when its answer
   is MySQL's:
   - `UNIX_TIMESTAMP` over a `DATE`, or a `DATETIME`/`TIMESTAMP` declared
     without fractional seconds, named as a bare column, under a session
     zone of UTC or a fixed offset (`+05:00`), not a zone name.
   - `FROM_UNIXTIME` over an argument MySQL types as a whole number: signed
     integer columns, integer literals and `UNIX_TIMESTAMP(column)`, joined
     by `+`, `-` and `*`, and `FLOOR` or `CEIL` of `UNIX_TIMESTAMP(column)`
     divided by numbers of up to seven digits
     (`FLOOR(UNIX_TIMESTAMP(created_at) / 3600) * 3600`). Over a MySQL 9
     source a bucket of 20000 seconds or more (a day is 86400) differs at its
     edge: MySQL 9.7 rounds the quotient to four decimals before `FLOOR`, so
     it counts the last seconds of a day in the next one (`CEIL`, the first
     ones in the day before). The copy keeps every second in its own bucket,
     as MySQL 8.0 and 8.4 and MariaDB do. The same `FLOOR`
     outside `FROM_UNIXTIME` (`GROUP BY FLOOR(UNIX_TIMESTAMP(ts) / 86400)`)
     stays on MySQL: there MySQL's is a `DECIMAL` with no fraction and the
     copy's a `DOUBLE` (#2806).
     A column inside
     that division stays on MySQL: MySQL divides exactly, the copy as a
     floating-point number, which rounds past 2^53 (a column of
     nanoseconds). MySQL
     prints as many fraction digits as the argument's type has, whatever its
     value: `FROM_UNIXTIME` of a `DECIMAL(12,2)` holding a whole number
     prints `.00`, of a `DOUBLE` `.000000`, of `ms / 1000` `.0000`, and the
     copy prints none, so those stay on MySQL. So does the format form.

   `UNIX_TIMESTAMP()` (now) is a veto, and the rest stays on MySQL counted
   as `copy_columns_differ`. On the copy, either function errors over a
   time or number outside 1970-01-01 00:00:01 to 2038-01-19 03:14:07 UTC
   (second 0 is out: MariaDB 11.8 answers `FROM_UNIXTIME(0)` with NULL), and
   `UNIX_TIMESTAMP` over a NULL: the copy holds MySQL's zero date
   (`0000-00-00`) as a NULL, and MySQL's `UNIX_TIMESTAMP` of it is 0. The
   statement then goes to MySQL under the same reason, not as a fault of
   the copy, so a statement whose `UNIX_TIMESTAMP` reaches a NULL row goes
   to MySQL.

   `AVG(column)` and `AVG(DISTINCT column)` over a whole-number column go to
   the copy since #2920, and over a `DECIMAL` column since #3388. MySQL's
   `AVG` is a `DECIMAL` with `div_precision_increment` (4) decimals more than
   the argument: `AVG(k)` over 1, 2 and 4 is `2.3333` and `AVG(price)` over a
   `DECIMAL(10,2)` is `1.246667`, where the copy's own average is a double
   (`2.3333333333333335`). The copy is sent a function of its session that
   computes the average with whole numbers and rounds a half away from zero,
   as MySQL does (one 1 among 32 rows is `0.0313`, one -1 is `-0.0313`), so
   the text and the column's type and decimals are MySQL's, exact for
   `BIGINT` values near 2^63, `BIGINT UNSIGNED` near 2^64 and sums of up to
   33 digits; no row and NULLs only are `NULL`. At 5 and at 14 decimals the
   last one printed is cut and not rounded, as MySQL cuts it. Measured on
   MySQL 8.0, 8.4 and 9.7 and MariaDB 10.11, which agree, but for an
   `AVG(DISTINCT)` of a `DECIMAL` with 5 or 14 decimals, which MySQL 9.7
   rounds and which MySQL therefore answers. The column must be a `TINYINT`,
   `SMALLINT`, `MEDIUMINT`, `INT` or `BIGINT` (signed or not, `BOOL`
   included) or a `DECIMAL` of up to 38 digits and 14 decimals, named as a
   bare column, and the
   `AVG` a whole column of the select list, with or without an alias. MySQL
   computes an `AVG` on more digits than it prints (`2.333333333` inside),
   so these stay on MySQL: an `AVG` in arithmetic (`AVG(k) * 3` is `7.0000`
   on MySQL), in a comparison (`AVG(k) > 2.3333` is true on MySQL 8.0 and
   false on MariaDB), under another call (`ROUND(AVG(k), 1)`), in `HAVING`
   or `ORDER BY`, named there by its alias or its position, or as a window
   (`OVER`); a `SELECT DISTINCT`; a statement with a subquery, a `WITH` or a
   `UNION`. So does an `AVG` over a `FLOAT` or `DOUBLE` (a double on both,
   whose last digits depend on the order of the rows), text, a date, a column
   whose type the snapshot does not record, or any expression:
   `AVG(LENGTH(c))` is a `DECIMAL` with four decimals on MySQL too, but the
   port does not read the type of an expression. A `*` or `t.*` in the
   select list with a column position in `GROUP BY` or `ORDER BY` also
   stays on MySQL: the star stands for many columns, so a position may name
   the `AVG`. An expensive statement is let past these rules (below). In the result's metadata, measured on the wire against MySQL
   8.0.46 and MariaDB 10.11.19, the column's type (`NEWDECIMAL`), its
   decimals and its flags (`BINARY`, never `UNSIGNED`, also over an
   unsigned column) are the same as the source's; the length is not: the
   copy leaves it 0, where MySQL and MariaDB send one that depends on the
   argument (16 for an `INT`, 25 for a `BIGINT`, 26 for a `BIGINT UNSIGNED`,
   9 for a `TINYINT`). The length is a display width a client may use to size
   a column; the value and the decimals do not depend on it.

   `ROUND(AVG(x), r)` answered by the copy rounds the quotient once, as
   MySQL does, since #3515. MySQL rounds the `AVG` it computes inside, not
   the one it prints: of 39,999 rows of `1.00` and one of `200.99` it prints
   `AVG` as `1.005000` and `ROUND(AVG(x), 2)` as `1.00` (MySQL 8.0 and 8.4).
   The copy is sent a function that rounds the exact quotient to `r`
   decimals, half away from zero, when the `AVG` is the whole first argument
   of the `ROUND` (parentheses around it are fine) and `r` is a whole number
   written from -18 to 30, or absent. The column is a `DECIMAL` with `r`
   decimals, or the `AVG`'s own when `r` is larger, as on MySQL. MariaDB
   10.11 answers a larger `r` with `r` decimals (`ROUND(AVG(x), 8)` is
   `1.00499975` there, `1.005000` on MySQL and on the copy).

   A connection the copy answers alone (a server with no forwarding account,
   `<server>@copy`, a statement with the copy hint) writes `AVG` and
   `ROUND(AVG(x), r)` the same way since #3515, so `ROUND(AVG(amount), 2)`
   of a `DECIMAL(10,2)` is `255.30` there, not the double `255.3`. Where the
   copy cannot average that way (text, a date, a `DECIMAL` of more than 14
   decimals, an `AVG` with `OVER` or `FILTER`), the statement runs again with
   the copy's own `avg`, a double, as before. A division there is still the
   copy's own `/`, a double: `ROUND(SUM(amount) / COUNT(*), 2)` is `1` where
   MySQL prints `1.00`.

   A plain `INT` column that the copy answers (not an `AVG`) is declared
   `BIGINT` in the result's metadata, where MySQL declares `INT`; the values
   are identical. This is older than #2920 and has not changed.

   A division with `/` goes to the copy too since #3384, when both sides are
   whole numbers or `DECIMAL`s. MySQL divides those as a `DECIMAL` (`k / 7`
   over an `INT` is `0.1429`), where the copy's own `/` is a double
   (`0.14285714285714285`). The copy is sent a function of its session that
   divides as MySQL does, so the column is a `DECIMAL` on both sides, with
   MySQL's decimals in the result's metadata, and a client that prepared the
   statement against MySQL reads the copy's answer with the type MySQL told
   it. MySQL holds two values of a quotient: the printed one, rounded half
   away from zero to the dividend's scale plus `div_precision_increment`
   (`2 / 3` is `0.6667`), which every version prints and groups, sorts and
   removes duplicates by; and an inner one, cut toward zero at 9 or 18
   decimals (`0.666666666`), which MySQL 8.0, MySQL 8.4 and MariaDB compute
   with. MySQL 9.7 computes with the printed one: `1 / 7 * 100` is `14.2857`
   on MySQL 8 and `14.2900` on MySQL 9. So the copy answers a division only
   in these places, and every other one stays on MySQL:
   - a quotient that is a whole column of the outermost select list, or a
     whole `GROUP BY` or `ORDER BY` item, or a column grouped or sorted by
     its position: MySQL's text and type. A column with an alias is the
     copy's only when every other use of the alias is a whole `ORDER BY`
     item;
   - `ROUND(n / d, k)`, the division its whole first argument and `k` a
     whole number from 0 to 4 written in the statement: MySQL's text and
     type. MySQL 8 and MariaDB round the inner quotient and MySQL 9 the
     printed one, which differ in the last decimal where the inner quotient
     lies within half a printed unit of a half: `ROUND(12345 / 100000, 3)`
     is `0.123` on MySQL 8, MariaDB and the copy, and `0.124` on MySQL 9;
   - a quotient compared on its own with a number written in the statement
     (`a / b > 0.5`, `0.5 <= a / b`, `a / b BETWEEN 1 AND 2`) in `WHERE`,
     `HAVING` or a `CASE`'s `WHEN`, parentheses that group included: compared
     as MySQL 8 and MariaDB compare it. On MySQL 9 a comparison decided by
     the last decimal alone can fall the other way (`WHERE a / b = 0.6667`
     finds `2 / 3` there too); that is accepted.

   Each side may hold columns, numbers, `+`, `-`, `*`, `%`, a `CASE` and
   `SUM`, `COUNT`, `MIN`, `MAX` and `NULLIF`, nothing else. A divisor of zero
   is `NULL`, typed as the quotient, as MySQL answers it in a `SELECT`;
   MySQL may also raise warning 1365 (`Division by 0`), which the copy does
   not. A negative quotient that prints as zero is `0.0000` on both, never
   `-0.0000`. Measured on MySQL 8.0.46, 8.4.13 and 9.7.4 and MariaDB 10.11
   and 11.4, through the port, as text and as a prepared statement with its
   arguments' types declared: whole numbers at the limits of `BIGINT`
   (`-9223372036854775808 / -1` is `9223372036854775808.0000`), `DECIMAL`s of
   scale 2, 5 and 6, a `DECIMAL` zero divisor, negative halves (`-1 / 32` is
   `-0.0313`), `SUM(x) / COUNT(*)`, `ROUND(100.0 * SUM(...) / COUNT(*), 2)`
   and the columns of a derived table. The column's declared length (a
   display width, `COLUMN_SIZE` to JDBC) is 0 on the copy, where MySQL sends
   one that depends on the operands (16 for `INT / 7`); the type and the
   decimals are MySQL's.

   These stay on MySQL (`veto`): a quotient in arithmetic (`k / 7 * 100`,
   `1 - a / b`, `a / b / c`), under any call but `ROUND` (`SUM`, `COALESCE`,
   `FLOOR` and `CEIL`, which are a `BIGINT` on MySQL, `CONCAT` and the other
   text functions), compared with a column or an expression (a join written
   in `WHERE`), compared with `LIKE`, `REGEXP` or `IN`, or in a join's `ON`;
   a column of a subquery, a derived table or a `WITH`; a `CASE`'s or an
   `IF`'s value; anything inside a window's `OVER` (and a window as a side,
   `k / SUM(k) OVER ()`); `LIMIT`; a statement with `UNION`, `INTERSECT` or
   `EXCEPT` (MySQL 8 widens the inner quotient to the column's scale:
   `1 / 7` beside `1.000000 / 3` is `0.1428571420` there); a `ROUND` with
   more than 4 decimals (past the printed ones MySQL stops at them, MariaDB
   does not); an alias used anywhere but as a whole `ORDER BY` item (in
   `HAVING`, `GROUP BY`, arithmetic, or one that is also a column's name); a
   side with a string (`('3' + 0) / 2` is a double on MySQL), a placeholder,
   a `CAST` or `CONVERT` (`CAST(x AS DECIMAL)` is `DECIMAL(10,0)` on MySQL
   and `DECIMAL(18,3)` on the copy), `ROUND`, `CEIL`, `TRUNCATE`,
   `UNIX_TIMESTAMP` (of a `DATETIME(3)` it has 3 decimals on MySQL), `AVG`,
   `RAND` or any other call; `NULL`, `TRUE` or `FALSE` written as a side;
   `DIV`, `MOD` or `^` beside the slash; a number with a signed exponent
   (`1.5e-3`) anywhere in the statement. A prepared statement's divisions
   are written over its whole template, so the same rules see what comes
   after a placeholder.

   A side that is a `DOUBLE` or `FLOAT` column or a number with an exponent
   (`2e0`), text, a date, a boolean, or anything else the copy does not hold
   as a whole number or a `DECIMAL` (a derived table's column included, and
   a `DECIMAL` wider than 38 digits, which the copy holds as text) makes the
   copy refuse the statement while it prepares it, before any row; so does a
   side of more than 14 decimals. At a row, it refuses a quotient of two
   sides with decimals that needs more than 18 inner ones, and one whose
   dividend's digits, plus the divisor's decimals and less the dividend's,
   pass 20. Each of these is MySQL's under the `veto` reason, with no
   warning. A side of about 38 digits or more, its decimals counted twice, is
   the engine's own error instead: MySQL's too, counted as `copy_refused`. For a `DOUBLE` or `FLOAT` side only, an
   expensive statement sent as text in a UTC session is answered by the
   copy with its own `/` instead, a double as on MySQL, counted as
   `heavy_on_copy`; the others are MySQL's whatever their cost, since MySQL
   answers them with a `DECIMAL` or reads the text as a number.

   `DATE_FORMAT(d, 'format')` and `DATEDIFF(a, b)`, the way a report
   buckets and ages its rows, go to the copy since #2611 when its answer is
   MySQL's. The copy has neither function: it is sent the rewrite the port
   without routing has (#2628), `strftime(d, format)` with MySQL's
   specifiers in the copy's spelling and `date_diff('day', CAST(b AS
   DATE), CAST(a AS DATE))`. So the issue's report, `SELECT
   DATE_FORMAT(created_at, '%Y-%m') AS month, COUNT(*) FROM orders WHERE
   created_at >= NOW() - INTERVAL 30 DAY GROUP BY month ORDER BY month`,
   is the copy's. The rules:
   - Each date the call is given (the first argument of `DATE_FORMAT`,
     both of `DATEDIFF`) is a `DATE`, `DATETIME` or `TIMESTAMP` column of
     the tables the statement reads, named as a bare column, or `NOW()`,
     `CURDATE()`, `UTC_TIMESTAMP()`, `UTC_DATE()` or a keyword the port
     writes as one of them (held to their rules above). A text column, a
     string, a number, a placeholder or an expression stays on MySQL,
     counted as `copy_columns_differ`: MySQL reads text into a date its
     own way (it takes `20260115` for a date, and reads an offset written
     in the text, `'2026-01-15 02:00:00+05:00'`, into the session's zone),
     where the copy refuses the first and casts the second to another
     day. So does a column whose name the statement also gives a select
     item, bare, quoted or as a string (`SELECT note AS d2, DATEDIFF(d,
     d2)`), and a statement with a
     subquery, a derived table or a `WITH`.
   - The format of `DATE_FORMAT` is one string written in the statement,
     with the specifiers the port without routing writes (all of MySQL's
     but `%D`, `%u`, `%V` and `%X`); any other format, a placeholder among
     them, is sent as written, the copy refuses it, and MySQL answers. Days
     and months are named in English, which is what the session's
     `lc_time_names` must be for the copy to answer at all.
   - Sorted by its text (an `ORDER BY` of its alias, of its position or
     of the call): the copy answers when every text the format
     writes has the same length, and the same characters outside its
     specifiers, so that two of them first differ in a digit or a letter.
     `%Y-%m` and `%Y-%m-%d %H:%i` are such formats: the `-` between the
     numbers, which MySQL and the copy weigh differently, is never what
     decides. A format with a specifier of no fixed width (`%e`, `%c`,
     `%k`, `%l`, `%M`, `%W`) is MySQL's in a statement that sorts by it,
     or by any alias or position. Only texts of one format sorted against
     each other: compared with a string, a text column or another format
     (`DATE_FORMAT(dt, '%H:%i') < '1045'`, `MIN`, `MAX`, a `CASE` that is
     sorted, a `UNION`), the format stays MySQL's, because there the `:`
     can stand against a digit, which MySQL sorts after it and the copy
     before it.
   - `TIMEDIFF` stays on MySQL, and so does a `DATEDIFF` with another number
     of arguments. `TIMESTAMPDIFF` has rules of its own, below.

   `DATE_SUB(d, INTERVAL n unit)` and its synonym `SUBDATE(d, INTERVAL n
   unit)`, the way a report writes "since", go to the copy since #2611 when
   its answer is MySQL's. The copy's own `date_sub` counts the units between
   two dates, so the port sends MySQL's call as a function of the copy's
   session that subtracts the interval. So `WHERE created_at >=
   DATE_SUB(NOW(), INTERVAL 30 DAY)` is the copy's. The rules:
   - What is stepped is a `DATETIME` or `TIMESTAMP` column declared without
     fractional seconds, named as a bare column, or `NOW()`,
     `UTC_TIMESTAMP()` or `CURRENT_TIMESTAMP`; or a `DATE` column stepped by
     `SECOND`, `MINUTE` or `HOUR`, which is a date and time on both sides. A
     `DATE` stepped by a day or more stays on MySQL, counted as
     `copy_columns_differ`: MySQL answers a `DATE` (`2026-03-30`) and the copy
     a date and time (`2026-03-30 00:00:00`). So do `CURDATE()` and
     `UTC_DATE()`, a `DATETIME(6)` (MySQL prints `.250000`, the copy `.25`),
     text, a string, a placeholder, an expression, a column whose name the
     statement also gives a select item, and a statement with a subquery or a
     `WITH`. A `TIMESTAMP` column needs a session zone of UTC or a fixed
     offset: under a zone name, MySQL steps the wall clock and the copy the
     instant, which part at a clock change.
   - The amount is a whole number written in the statement, quoted or not
     (`INTERVAL 30 DAY`, `INTERVAL '-1' MONTH`), and the unit one of
     `SECOND`, `MINUTE`, `HOUR`, `DAY`, `WEEK`, `MONTH`, `QUARTER` and
     `YEAR`. `MICROSECOND`, the units of two parts (`DAY_HOUR`), a decimal
     amount (MySQL rounds `1.5`) and a placeholder (`INTERVAL ? DAY`) stay on
     MySQL. Month and year steps clip to the month's last day on both sides:
     March 31 minus a month is February 28, February 29 minus a year February
     28.
   - A result before the year 1 or after 9999 is MySQL's: there MySQL answers
     `NULL`, or `0000-00-00` for a day step into the year 0, and the copy
     declines the statement, which then goes to MySQL under
     `copy_columns_differ`, as `UNIX_TIMESTAMP` out of its range does.
   - Arithmetic on the result (`DATE_SUB(dt, INTERVAL 1 DAY) + 0`, one minus
     another, `AVG`, `SUM`) is MySQL's, as it is on a date column.
   - `SUBDATE(d, n)`, the form with a number of days, is not rewritten: the
     copy has no such function, and MySQL answers. On the port without
     routing nothing changes: `DATE_SUB` there is still the copy's own.

   A date stepped forward or back by an `INTERVAL` in any other spelling
   (`DATE_ADD(d, INTERVAL n unit)`, its synonym `ADDDATE(d, INTERVAL n
   unit)`, `d + INTERVAL n unit`, `d - INTERVAL n unit`) is checked for a
   result outside the years 1 to 9999 since #2800. There MySQL answers `NULL`
   and the copy would compute a year of five digits or the year 0: a value
   MySQL never sends, or a row a `WHERE` or a `COUNT` would keep where
   MySQL's `NULL` leaves it out. The port sends each step as a function of
   the copy's session that steps the date and declines the statement out of
   that range, which then goes to MySQL under `copy_columns_differ`; inside
   it the copy's answer is what it was, to `9999-12-31 23:59:59`. The range
   is read on the session's wall clock, so a `TIMESTAMP` that lands on the
   last second of 9999 in UTC is past it five hours east. Unlike `DATE_SUB`,
   what is stepped is not narrowed: a `DATE` plus an `INTERVAL` of days is
   still the copy's, shown as a date and time (see the known differences).
   A step the port cannot send that way with certainty stays on MySQL: the
   `INTERVAL` written first (`INTERVAL 1 DAY + d`), an amount that is not a
   whole number of at most nine digits written in the statement, quoted or
   not (`INTERVAL -1 DAY`, which the copy refuses; `1.5`, which MySQL rounds
   and the copy does not; a placeholder; an expression), an amount past every
   date of the years 1 to 9999, a `TIME` stepped, a placeholder in what is
   stepped, `ADDDATE(d, n)` with a number of days, and arithmetic that binds
   tighter than `+` right before what is stepped (`a - d + INTERVAL 1 DAY`,
   `2 * d + ...`) or right after the unit (`d + INTERVAL 1 DAY * 2`).
   `NOW()`, `CURDATE()`, `UTC_TIMESTAMP()`, `UTC_DATE()` and the clock
   keywords stepped by a number of at most a thousand years cannot leave the
   range, and are sent as written.

   `TIMESTAMPDIFF(unit, a, b)`, the way a report writes an age or a delay,
   goes to the copy since #2611 when its answer is MySQL's. MySQL counts
   whole units from `a` to `b` and drops the rest: from January 31 to
   February 28 is no month, from 10:00 to 09:59:59 the next month is no
   month either, and a negative count drops its rest toward zero. The copy
   has no `TIMESTAMPDIFF`, and its `date_diff` counts the boundaries a unit
   crosses (one month from January 31 to February 1), so the port sends
   MySQL's call as a function of the copy's session that counts as MySQL
   does. So `WHERE TIMESTAMPDIFF(DAY, created_at, NOW()) > 30` is the
   copy's. The rules:
   - The unit is one of `MICROSECOND`, `SECOND`, `MINUTE`, `HOUR`, `DAY`,
     `WEEK`, `MONTH`, `QUARTER` and `YEAR`, in any case. `SQL_TSI_DAY` and
     MySQL's other `SQL_TSI_` spellings stay on MySQL.
   - Each of `a` and `b` is a `DATE` column, a `DATETIME` or `TIMESTAMP`
     column declared without fractional seconds, named as a bare column, or
     `NOW()`, `CURDATE()`, `UTC_TIMESTAMP()`, `UTC_DATE()` or
     `CURRENT_TIMESTAMP`. A `DATE` counts from its midnight on both sides. A
     `TIMESTAMP` is read on the session's wall clock, as MySQL reads it, so
     from January 31 20:00 UTC to February 28 20:00 UTC is no month under
     UTC and one month under `+05:00` on both. It needs a session zone of UTC
     or a fixed offset: under a zone name, a wall clock at a clock change
     can put no minute between two instants an hour apart. Everything else
     stays on MySQL, counted as `copy_columns_differ`: text (MySQL reads
     `'20260115'` as a date), a string, a placeholder, an expression, a
     `DATETIME(6)` (the port cannot tell such a column from one the copy
     keeps as text), a column whose name the statement also gives a select
     item, and a statement with a subquery or a `WITH`.
   - Arithmetic on the result (`+ 1`, one count minus another, `AVG`) is
     MySQL's, as it is on a date column. A division of it is held to the
     division's own rule (above, #3384). A `SUM` of the result is the copy's,
     typed `DECIMAL` as MySQL types it.
   - On the port without routing nothing changes: `TIMESTAMPDIFF` there is
     refused, with `date_diff` as the copy's way to count.

   **An expensive statement goes to the copy even where it may answer
   otherwise.** A statement sent as text (not prepared) that this step keeps
   on MySQL only for how the copy computes a value has its plan asked for
   too (step 5). When the plan is expensive, the copy answers it. The same
   holds for the copy's own refusals of that kind, counted
   `copy_columns_differ` before: a date, time or year column read another
   way, a string written in the statement that is compared or sorted (a
   column whose values turn out to hold more than plain ASCII still sends
   the statement to MySQL, as before), `AVG`, `ROUND`, `LENGTH`, `DISTINCT`,
   arithmetic on an `UNSIGNED` column, a `FLOAT` or `DOUBLE` printed with
   fixed decimals, a date function. Such an answer can differ from MySQL's:
   other decimals for a `/` the port does not write as the copy's division
   (above), or an `AVG` in arithmetic, a comparison or another call, which
   the copy computes with the printed value (`AVG(price) * 100` is
   `124.666700` where MySQL 8 answers `124.666667` and prints `1.246667`
   alone), another type for a column (a date where MySQL answers a number, a
   `DOUBLE` where it answers a `DECIMAL`), text sorted or compared by bytes
   instead of the column's collation (and, under `LIMIT`, other rows), a `LIKE` that tells letter case apart, rows that tie
   in another order, a `CONCAT` that skips a `NULL`, a `SUBSTRING`, `LEFT` or
   `RIGHT` that cuts from the other end for a position or length of 0 or
   less, other week numbers, duplicates a `UNION` removes by other rules. The port counts these as `heavy_on_copy`.

   Decided as before, whatever the plan: a statement whose plan is cheap or
   cannot be had (MySQL, counted as `veto`), a prepared statement, a
   statement inside a transaction, one under a session time zone other than
   UTC, and one with a construct the copy would read as another statement
   or that needs the live server: a comment MySQL executes, a double-quoted
   string, a backslash in a string, `||`, `^`, `--`, `#`, `$...$`, a word the
   copy reserves, a variable, `USER()` and the other session functions,
   `FOUND_ROWS`, the clock forms above, `RAND`, a locking read, `INTO`, the
   system schemas, `WITH RECURSIVE`, JSON, spatial functions and casts (but the
   [ones the copy answers](#map-functions-on-the-mysql-port)), `MATCH`, `REGEXP`, `SOUNDS LIKE`,
   `GROUP_CONCAT` (the copy reads a second argument as a separator), `BINARY`,
   `COLLATE`, `CAST AS UNSIGNED`, `DIV`, `STR_TO_DATE` and the date
   functions the copy is not sent as its own. So is a binary column turned
   into text (`CONCAT(b, 'x')`, `CAST(b AS CHAR)`, #3741; the list below has
   the calls). So is a `BIT` column compared with anything but itself
   (`bt = 'a'`, `bt = b`, #3802), or returned through a call
   (`MAX(bt)`, `COALESCE(bt, bt)`, #3816). So is an `AVG`, anywhere in
   the statement, of what the copy does not average as MySQL does (#3388):
   text, a date, a `DECIMAL` of more than 14 decimals, an `AVG(DISTINCT)` of
   one with 5 or 14, and anything but a whole number in an expression whose
   type on the copy may not be MySQL's. An expression keeps MySQL's type when
   it holds whole-number and `DECIMAL` columns, numbers, `+`, `-`, `*`, `SUM`,
   `COUNT`, `MIN`, `MAX`, a `CASE` with one value beside whole numbers and
   `NULL`, and `COALESCE` or `IFNULL` of a column and `0`
   (`AVG(price * qty)`, `AVG(CASE WHEN paid THEN amount ELSE 0 END)`,
   `AVG(COALESCE(price, 0))`), also through the columns of a subquery or a
   `WITH`; not with a `/`, a `%`, a `CAST`, a string, another call, the
   average of an average, a `UNION` in the statement or columns renamed in a
   list (`AS x(a, b)`). A `FLOAT` or a `DOUBLE` column on its own is averaged
   by the copy, a double; in an expression (`AVG(f * 2)`) MySQL answers, since
   the copy computes a `FLOAT`'s in single precision. The copy refuses such an
   `AVG` before it reads a row and MySQL answers, counted as `veto`. An `AVG`
   of arithmetic on dates (`AVG(shipped - ordered)`, which MySQL subtracts as
   the numbers their digits spell and the copy as days) is MySQL's too,
   counted as `copy_columns_differ`. So are the copy's refusals of what it
   would read: a star or a `NATURAL JOIN` over a table whose columns differ, a
   name it holds otherwise, a table that differs from another only by letter
   case. A statement the copy fails on still goes to MySQL, and
   the client never sees the copy's error. A prepared statement is left out
   because a client may read the rows of each `EXECUTE` with the column
   types its `PREPARE` was answered with, and a column the copy types
   otherwise would then be read wrong. For MySQL's own answer to an
   expensive statement, send it inside a transaction (`BEGIN; ...;
   COMMIT;`) or as a prepared statement.
4. The one shape that needs no plan: `SELECT <columns> FROM <one table>
   LIMIT <at most 1,000 rows, offset included>` with nothing else (no
   `WHERE`, join, `ORDER BY`, `GROUP BY`, subquery or function call):
   **MySQL**, decided on the text, with no `EXPLAIN`. On a base table MySQL
   stops after those rows whatever the table's size; its plan cost, which
   ignores `LIMIT`, would say otherwise. The text cannot tell a view from a
   table: a view that aggregates or joins is built whole first, and is
   still MySQL's here.
5. `EXPLAIN FORMAT=JSON` on the source. First the `LIMIT` rule with the
   plan in hand: a top-level `LIMIT` of at most 1,000 rows with no
   aggregate, `GROUP BY`, `HAVING`, `DISTINCT`, window function, `UNION` or
   second `LIMIT`, whose plan sorts nothing (`using_filesort: false`),
   filters nothing while scanning (no `attached_condition` on a table read
   by scan) and examines at most 1,000 rows per table scan
   (`rows_examined_per_scan`, which unlike the cost does honour `LIMIT`):
   **MySQL**. That is `ORDER BY id DESC LIMIT 2` on the primary key (cost
   272,000, two rows examined) or a filter an index serves. A filter no
   index serves falls through: under a full scan its estimate is the whole
   table, and under an index-served `ORDER BY` the estimate is only the
   `LIMIT` over a guessed selectivity, while a rare value walks the whole
   index. The same `LIMIT`, with no sort, is also **MySQL**'s when the plan
   reads only its result, however many rows sit behind it: one table,
   read through an index by key or by range with nothing left to check
   row by row (or read whole with no condition at all). Every row the
   index hands over is then a row of the answer, so the read stops once
   the `LIMIT` is met. `SELECT * FROM orders WHERE created_at >=
   '2026-01-01' AND created_at < '2026-04-01' LIMIT 500` over 246,857
   rows in the range carries a cost of 544,000 and took 24 ms on MySQL 8.4
   (1.6 ms with `ORDER BY created_at`), against 65 ms on the copy. The
   router takes this only when it can read it off the plan: every
   condition is a column compared with a constant (`=`, `<`, `<=`, `>`,
   `>=`, `BETWEEN`, `IN`), joined by `AND`, on a column of the index the
   plan uses, with a range on the last of those columns only. A second
   condition on any other column, a function, arithmetic, `OR`, `<>`, an
   index on a prefix of a text column, a call to a function the router
   does not know returns one value per row (it could be an aggregate, which
   reads everything for one row), a join, a subquery, a view with a
   filter of its own and a partitioned table are not read, and are decided
   as before: with a condition no index serves that matches nothing, the
   same statement reads the whole range (400 ms). Then a plan whose `query_cost` is at least
   `--route-cost-threshold` (default 10,000; a point lookup costs about 1, a
   full scan over 200,000 rows about 20,000) or that has a full table scan
   over at least `--route-scan-rows` rows (default 100,000) is the copy's
   if step 6 agrees; anything cheaper: **MySQL**.
   On a **MariaDB** source the plan is read in MariaDB's own spelling
   (`rows`, a `filesort` node, the shortcut message on a table), and the
   cost rule does not apply: MariaDB before 11.0 reports no cost, and from
   11.0 on reports one in its own unit (a full scan over 200,000 rows is
   about 32, where MySQL says 20,000), which `--route-cost-threshold`
   cannot be compared with. The scan rule applies, and so does one more: an
   index walked end to end over at least `--route-scan-rows` rows is the
   copy's (an index scan inside a subquery is not counted: for `EXISTS` it
   stops at the first entry), and so is a **range** of an index over at
   least that many rows (`WHERE id BETWEEN 1 AND 8000000` reads eight
   million rows whatever the plan calls it), unless a `LIMIT` ends it
   early: the statement ends in a `LIMIT` (offset included) below
   `--route-scan-rows`, or `LIMIT ?`, with no aggregate, `GROUP BY`,
   `DISTINCT`, window function or `UNION` (a `UNION ALL` streams and does
   not count), and the plan has no sort. MariaDB does not cut a range's
   row estimate for a `LIMIT`, so page one of a large range, with or
   without an `ORDER BY` on the key, stays on MariaDB. A page that also
   filters on a column the range's key does not cover is not ended early:
   when few rows pass the filter, MariaDB reads the whole range looking for
   them, so it goes to the copy as MySQL's cost sends it. And a fourth, for joins: MariaDB answers a
   heavy join by walking the small table and reading the big one by key,
   so no table of the plan shows a scan while the join reads millions of
   rows. The rows the plan reads **across its joins** are estimated from
   it and compared with `--route-scan-rows`: down a list of joined tables,
   each table's `rows` (the rows read each time the table is entered)
   times the rows the tables before it produce (their `rows` times
   `filtered`), added up. The joins inside a derived table, a materialized
   subquery or a subquery that does not depend on the outer row are added
   once (one that reads a single table adds nothing); a subquery that
   does depend on it (MariaDB puts it behind a subquery cache) and a
   lateral derived table are counted once per outer row; a join with no
   index counts every pair of rows it compares, and a hash join reads its
   table once. A table the server leaves at the first match (a semi-join
   with nothing more to test, an anti-join, the index probe of an `IN` or
   `EXISTS` subquery) counts one row per entry, and passes on at most one
   row for each row that came in. Orders joined to customers and grouped
   by country reads about 2,090,000 rows by this count and goes to the
   copy; a join whose first table an index cuts to a few rows reads tens
   and stays on MariaDB. What is not counted:
   - **One table alone**: the scan rules above decide it (a `count(*)`
     over a one-year range of an indexed date goes to the copy by the
     range rule, as MySQL's cost sends it there). A table the optimizer
     reads before the plan starts (`const`, `system`: a lookup by a whole
     primary key) is a value, not a table of the join: a point lookup
     joined to one large read is still one table.
   - **A join a `LIMIT` ends early.** MariaDB does not cut the plan's rows
     for a `LIMIT`. When the statement ends in a `LIMIT` (offset included)
     below `--route-scan-rows`, with no aggregate, `GROUP BY`, `DISTINCT`,
     window function or `UNION`, and the plan has no sort or temporary
     table over the join, the join stops after about that many rows and
     its estimate is left out: the scan rules decide alone. `LIMIT ?` in
     a prepared statement is a bound the router does not know, and is
     treated the same way. A sort of the first table alone, before the
     join, reads that table whole: its rows plus the `LIMIT` are compared
     with the threshold. A `LIMIT` inside a derived table is not seen:
     MariaDB's plan does not carry it, and that derived table's join is
     counted whole.
   - **A plan shape the estimate does not know.** A recursive CTE is the
     one known today. The scan rules alone decide it, and the reason in
     the debug log says the rows were not estimated and why.

   The estimate is the optimizer's, with one correction. For a filter no
   index serves on a table read whole, MariaDB reports that every row
   passes (`filtered: 100`; it has no statistics on the column). Taken
   as is, a table of 5,000 rows scanned under such a filter and joined
   by key to 20 rows each would count as 105,000 rows read, whatever the
   filter keeps. The router assumes a tenth of the rows pass, which is
   the guess MySQL makes for the same filter; the table's own rows are
   still counted in full. A filter that keeps more than a tenth is then
   undercounted: a join of 420,000 rows behind a filter that keeps a
   fifth stays on a MariaDB 10.11 source, which also reports about half
   the rows per key that 11.4 does for the same index. For that last
   reason a join near the threshold can be routed differently by the two
   versions. A statement only the cost would have sent to the copy still
   stays on the source: for example an index walked in order under a
   `LIMIT` with a filter no index serves. The study of which statements the copy answers the same way
   (the vetoes of step 4) was run against MySQL; on a MariaDB source Engine
   Routing is less measured.
   Last, for a plan the copy should take, **the size of the result**. A
   result past the copy's memory is sent from a file (see the limits
   above), so this step applies only when the router's temporary directory
   has no room for one: then the copy returns at most its row cap (10,000
   rows by default) and refuses a larger result, and a statement that
   returns more would run on the copy, be refused, and run again on MySQL.
   When the plan reads only its result
   (as above; here a sort is allowed) and the statement has no aggregate,
   `GROUP BY`, `DISTINCT`, window function or `UNION`, the plan's row
   estimate is an estimate of the result, cut by the statement's own
   `LIMIT` when it has one. Above the row cap: **MySQL**, and the copy is
   not tried (`result_over_row_cap`). The estimate comes from the index
   itself and was off by 0.6 to 3.2 times in our measurements, in both
   directions; that is harmless here, because in this shape MySQL reads
   exactly the rows it returns: a result that turns out small was a small
   read. Where the result is not the rows read, nothing is assumed and the
   copy is tried as before: an aggregate over a million rows returns one
   row, and a filter no index serves is estimated by a fixed guess (MySQL
   put 221,203 rows on a statement that returned one). A join, a `GROUP
   BY` with many groups and a full scan under a filter can therefore still
   be tried on the copy, refused for size and run on MySQL
   (`copy_refused`). A connection that set `sql_select_limit` at or under
   the cap asked for the cut, and the copy answers it as before. On a
   **MariaDB** source this is seen for a table or an index read whole.

   **MySQL 9.7 writes the plan in another layout by default**
   (`explain_json_format_version = 2`), one the router does not read. So on
   each new connection to a MySQL 9 source the port first sends `SET SESSION
   explain_json_format_version = 1`, the layout of 8.0 and 8.4. What a client
   sees of it: its own `EXPLAIN FORMAT=JSON` through the port comes back in
   that layout, and `SELECT @@explain_json_format_version` reads 1. A client
   that sets the variable to 2 itself gets it, and its statements then stay
   on MySQL (`explain_failed`), as they do when the source refuses the `SET`.
   MySQL 8.0, 8.4 and MariaDB are sent nothing.

   **A statement the plan sent to the copy is remembered for five minutes**
   (#3378). The `EXPLAIN` is not free: when a statement reads a derived table
   of one row (`SELECT COUNT(*) FROM (SELECT DISTINCT ...) t`), MySQL builds
   that table while it plans, so the `EXPLAIN` runs part of the statement on
   your MySQL. A report of that kind paid 2 to 11 seconds of `EXPLAIN` on
   MySQL before the copy answered it in 2. So once a statement's plan sends
   it to the copy, the next statements of the same shape, on any connection
   to that server, go to the copy without an `EXPLAIN` for five minutes. The
   shape is the statement with its values left out: the same report run with
   other numbers or strings is one shape. A statement that would have been
   cheap with its own values then goes to the copy too, while the shape is
   remembered. Not remembered: a cheap plan, an `EXPLAIN` that failed, and
   a statement whose `LIMIT` of at most 1,000 rows decides (each is asked
   about as before). Every other step still runs for each statement. The
   reason reads as the first one's, followed by `remembered from an earlier
   statement of this shape, not explained again`. The memory holds up to
   256 shapes per server, is kept per database and per threshold, and is
   emptied when the server's forwarding account or source address changes,
   when the server is deleted, and when the router restarts. A new index or
   an `ANALYZE TABLE` on your MySQL reaches routing within the five minutes.
   So does a table dropped on MySQL, or a grant taken from the forwarding
   account: until then a statement of a remembered shape is not checked
   against MySQL first, and the copy may answer it from its snapshot where
   MySQL would have returned an error.
6. The age of the copy is not checked by default. A plan the copy should
   take goes on to the next step whatever the age of the copy's snapshot,
   unless the server has a lag limit of its own: then, once the copy knows
   which tables the statement reads, a statement whose data would be further
   behind the source than the limit goes to MySQL (see
   [No maximum copy age](#no-maximum-copy-age) and
   [A lag limit per server](#lag-limit) below).
7. The session. MySQL answers a statement under the connection's session
   settings (its time zone, its SQL mode and so on); the copy answers the
   same only when it runs under the same ones. So before a statement goes
   to the copy, the port must know the source's session on that connection.
   It asks MySQL for it (one extra round trip, on the same connection to
   the source) when it does not know: on the first such statement of a
   connection, and on the first one after any statement that could have
   changed the session, which is every statement that is not a plain read
   (a `SET` of anything, a write, `CALL`, transaction control, a statement
   the port does not recognise), and, where MySQL reports its session
   changes (a stored function, below), a read that MySQL itself said
   changed one of these settings or a statement that failed there. A cheap
   statement never pays for it, and
   neither does a run of statements the copy answers. The question is never
   sent on the heels of a `SET` or a write: it goes out just before a
   statement that is headed for the copy (or before a time-travel
   statement, below), so `FOUND_ROWS()`, `ROW_COUNT()` and `SHOW WARNINGS`
   sent right after a statement read what MySQL has for that statement.

   If the copy reproduces the session, it runs under it: **the copy**, sent
   as written except for backtick-quoted names, which go in double quotes;
   the copy refusing it means **MySQL**. If it does
   not: **MySQL**, for this statement and the next ones, until the session
   changes again. The connection is not kept on MySQL for good: put the
   setting back and the copy answers again. The reason is counted as
   `session_differs`, and DBTrail's log names the setting and its value
   once per connection (`Engine Routing: the copy does not answer on this
   connection ...`).

   What is read, and what the copy reproduces:

   | Setting | The copy answers under | Otherwise MySQL answers |
   |---|---|---|
   | `time_zone` | `UTC`; a whole-hour offset from `-12:00` to `+14:00`; a zone name, when MySQL's time zone tables, the zone data on DBTrail's host and the copy's own agree on it (below); `SYSTEM` when the source host is in UTC | an offset with minutes (`+05:30`: use `Asia/Kolkata`); `SYSTEM` on a host in any other zone (MySQL does not name that zone in a way the copy can be set to: set `time_zone` to a zone name on the connection, or as the server's default); a zone the three do not agree on |
   | `sql_select_limit` | any limit of 1 or more, applied to the copy's answer | `0` |
   | `sql_mode` | any combination of `ONLY_FULL_GROUP_BY`, `STRICT_TRANS_TABLES`, `STRICT_ALL_TABLES`, `NO_ZERO_DATE`, `NO_ZERO_IN_DATE`, `ERROR_FOR_DIVISION_BY_ZERO`, `NO_ENGINE_SUBSTITUTION`, `NO_UNSIGNED_SUBTRACTION`, `NO_AUTO_VALUE_ON_ZERO`, `NO_DIR_IN_CREATE`, `TRADITIONAL` (and MariaDB's `NO_AUTO_CREATE_USER`, `NO_FIELD_OPTIONS`, `NO_KEY_OPTIONS`, `NO_TABLE_OPTIONS`, `SIMULTANEOUS_ASSIGNMENT`), the empty mode included | any other flag: `PAD_CHAR_TO_FULL_LENGTH`, `HIGH_NOT_PRECEDENCE`, `REAL_AS_FLOAT`, `TIME_TRUNCATE_FRACTIONAL`, `ALLOW_INVALID_DATES`, `IGNORE_SPACE`, `ANSI_QUOTES`, `PIPES_AS_CONCAT`, `NO_BACKSLASH_ESCAPES`, `ANSI`, MariaDB's `EMPTY_STRING_IS_NULL`, `TIME_ROUND_FRACTIONAL`, `ORACLE` |
   | `lc_time_names` | `en_US` | any other locale (`MONTHNAME`, `DAYNAME`) |
   | `div_precision_increment` | `4` (the default). A `/` is answered by the copy with four decimals more than the dividend (#3384), and an `AVG` with four decimals more than its argument (#2920, #3388), which is MySQL's answer only at this value | any other value: it moves MySQL's answer further from the copy's |
   | `sql_auto_is_null` | `0` | `1` |
   | `timestamp`, asked before each statement that calls `NOW()`, `CURDATE()`, `UTC_TIMESTAMP()` or `UTC_DATE()` (#2611) | not set, and the source's clock within a second of DBTrail's host's | set (`SET timestamp = ...`, as replay tools do: MySQL's `NOW()` is that moment), or a source clock more than a second from DBTrail's host's (the copy reads the host's) |
   | `sql_big_selects` | `1` | `0` (MySQL refuses large reads; with `max_join_size` at its default it is 1) |
   | `character_set_results` | `utf8mb4`; `NULL` or `binary` (no conversion: each column comes in its own character set and says so, as from the copy); `utf8mb3` (also spelled `utf8`), since #2917, except an answer with a character utf8mb3 does not have (below) | `latin1` and the rest: MySQL converts, the copy answers in utf8mb4. The `mysql` client asks for `latin1` where no UTF-8 locale is set (a container, `kubectl run`, cron): start it with `--default-character-set=utf8mb4` (#3609) |
   | `character_set_connection` | `utf8mb4`; `utf8mb3` (also spelled `utf8`), since #2917, except a statement with a character utf8mb3 does not have (below) | `latin1` and the rest: MySQL converts a literal to it, and one outside it becomes `?` there and stays itself on the copy |
   | the connection's collation (`SET NAMES ... COLLATE`, `collation_connection`), which decides comparisons between two literals (a column carries its own) | one that compares like `utf8mb4_0900_ai_ci`: no case, no accents, `ß` equal to `ss`, a full-width letter equal to the plain one. The copy itself folds case only: accents, `ß` and full-width letters stay a documented difference under every one of these (see "The copy itself compares text"). Measured: `utf8mb4_0900_ai_ci`, `utf8mb4_unicode_ci`, `utf8mb4_unicode_520_ci`, MariaDB's `utf8mb4_uca1400_ai_ci` and the `_nopad_` variants of those. Under the ones that pad (`unicode_ci`, `unicode_520_ci`, `uca1400_ai_ci`, MariaDB's default) one difference stays: `'a' = 'a '` is true on MySQL and false on the copy, as for a column under a PAD SPACE collation | `utf8mb4_general_ci` and `utf8mb4_general_nopad_ci` (`ß` equals `s`, a full-width letter is another letter), `_bin`, `_cs`, `_as_cs`: since #2836, only for a statement with a string literal (or a double-quoted string, a hex or bit number, a placeholder) or a call other than `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, the number and date functions (`ROUND`, `YEAR`, `DATE` since #3609, `NOW()`, `DATEDIFF` and a few more), the length functions (`LENGTH`, `OCTET_LENGTH`, `BIT_LENGTH`, `CHAR_LENGTH`, `CHARACTER_LENGTH`, since #2918), the map functions the copy answers (`ST_Contains`, `ST_Within`, `ST_Intersects`, `ST_Distance`, `ST_Distance_Sphere`, `ST_X`, `ST_Y` and `ST_GeomFromText`, since #3778; `ST_AsText` too, when its text is only a column of the answer that nothing sorts, groups or compares) and the keywords that open a list. A statement with neither has no text that takes the connection's collation (a column carries its own, and wins against a literal), and the copy answers it under any collation. Under the measured `_general_ci` behavior (`utf8mb4_general_ci`, go-sql-driver's and PyMySQL's default, and `utf8mb3_general_ci`) there is one more exception since #3718: the copy also answers a statement whose string literals are all ASCII when no ordering is decided between two of the connection's own texts. Equality and `LIKE` between ASCII literals were measured to agree with `utf8mb4_0900_ai_ci` on MySQL 8.0 and 8.4, and a comparison against a column uses the column's collation, so an ordinary report (`WHERE status = 'paid'`, `IN`, `LIKE`, `d >= '2026-01-01'`, `d BETWEEN ... AND ...`) is answered by the copy under the drivers' default collation. What stays on MySQL: an ordering between two literals (`'a' < 'B'`), a literal against a subquery or a parenthesized expression, a `BETWEEN` whose subject is not a column, a number or one of the value calls, a `MIN`/`MAX` whose argument is not a column or a number (`MAX('1045')` is a literal in disguise), a `CASE` holding a literal in a `THEN`/`ELSE` branch — its result is the connection's text changing by row — and an alias or a derived column of a literal used in such an ordering. (`REGEXP` and `RLIKE` stay on MySQL under every session, by their own veto, so the rule says nothing new about them.) The trailing-space difference above applies the same way |

   These are session settings whose value MySQL reads when it answers a
   `SELECT` the vetoes of step 3 let through. `group_concat_max_len` and
   `GROUP_CONCAT` is not in the table because step 3 already keeps it on
   MySQL; `default_week_format`
   because `WEEK` and `YEARWEEK` stay there too. `max_execution_time` is not
   read: under it MySQL stops a long `SELECT` that the copy would answer.

   **Zone names.** MySQL converts times with its own `mysql.time_zone`
   tables, the port prints them with the zone data of the host DBTrail runs
   on, and the copy's engine computes with the data built into it. The
   three are updated at different times, and a country that changes its
   daylight saving puts them an hour apart for months. So with the session
   the port asks MySQL for the zone's offset from UTC at noon UTC of one
   day in every week, from the start of last year to the end of the year
   after next, and uses the zone only if its own data and the copy's give
   the same offset at each of them. It asks the same for January and July
   of every fifth year from 1970 to 2020, because zone data also differs on
   the past (measured: MariaDB 11.4's tables and the host's on `EET` in
   1975 and `WET` in 1970, the copy's engine and the host's on
   `Africa/Monrovia` before 1972), and under such a zone an old `TIMESTAMP`
   would print one hour off. Not seen: a difference that begins and ends
   inside one week, and a past rule that held for less than five years and
   missed both months. An offset (`+02:00`) needs none of this.

   **The collation and character set the client asked for.** A client
   names a collation when it connects (the handshake carries its number),
   and since #2810 the port opens the client's session on the source under
   it, as MySQL would have: on MySQL `@@collation_connection` and the three
   `character_set_*` variables read the same through the port as on a
   direct connection, and so does every comparison they decide (`'10:47' <
   '1045'` is false under `utf8mb4_general_ci` and true under
   `utf8mb4_0900_ai_ci`). Before, every forwarded session ran under
   `utf8mb4_0900_ai_ci` whatever was asked, and a `latin1` client read
   UTF-8 bytes (a stored `é` as `C3 A9` instead of `E9`).

   The port's own login to the source asks for `utf8mb4_0900_ai_ci`, so a
   client that asked for that costs nothing more. Any other collation costs
   two statements when the connection opens, before anything of the
   client's: the port asks the source what its collation number means
   (`information_schema.COLLATIONS`) and sends `SET NAMES`. A number the
   source has no collation for, or a `SET NAMES` it refuses, leaves the
   session under `utf8mb4_0900_ai_ci`, and the log says so once per
   connection. A `COM_CHANGE_USER` gives the session the collation it
   carries. After a `COM_RESET_CONNECTION` the session is what the source's
   own reset leaves: on MySQL the server's global character sets and
   collation (measured on 8.0.46: a session opened under `latin1` is under
   `utf8mb4_0900_ai_ci` after a reset), on MariaDB the handshake's
   character set under its default collation (`latin1` stays `latin1`; a
   `utf8mb4_general_ci` session is under `utf8mb4_uca1400_ai_ci` after a
   reset on 11.4 and later).

   Whether the copy answers is the table above: only under a collation that
   compares like `utf8mb4_0900_ai_ci` and with results in `utf8mb4` or
   `utf8mb3` (below). That
   matters for drivers whose default is another collation:
   go-sql-driver/mysql asks for `utf8mb4_general_ci`, so on MySQL and on
   MariaDB 10.11 a Go client that names no collation is answered by
   MySQL on every statement whose text that collation can change (#2836).
   Since #3718 the copy still answers one whose string literals are all
   ASCII, unless the connection's collation orders two of its own texts
   (the table above), so an ordinary report is answered by the copy under
   the driver's default too; MariaDB 11.4 and later give that handshake
   `utf8mb4_uca1400_ai_ci` themselves, which the copy answers under. Ask for
   one the copy reproduces in the DSN: `collation=utf8mb4_0900_ai_ci` on
   MySQL and MariaDB 11.4 and later (PyMySQL, whose default is the same
   `utf8mb4_general_ci`: `collation='utf8mb4_0900_ai_ci'` in `connect()`),
   `collation=utf8mb4_unicode_ci` on
   MariaDB 10.11 (which has no `utf8mb4_0900_ai_ci` and gives a client that
   asks for it `utf8mb4_general_ci`, on a direct connection as through the
   port). A client's own `SET NAMES` later in the session works as before.

   **A session in utf8mb3.** The MariaDB command-line client asks for
   `utf8mb3_general_ci` when it connects, and a client behind ProxySQL that
   names no character set gets ProxySQL's default,
   `mysql-default_charset=utf8` (`utf8mb3`), so such a session is common
   (#2917). utf8mb3 is UTF-8 that stops at three bytes: every character
   below U+10000 (all of Latin, Greek, Cyrillic, Arabic, Hebrew, the common
   CJK) has the same bytes in it as in utf8mb4, and the characters from
   U+10000 up (emoji, rarer CJK, historic scripts) do not exist in it.
   MySQL turns those into `?`. So under `character_set_results = utf8mb3`
   or `character_set_connection = utf8mb3` the copy answers, with two
   exceptions that go to MySQL:

   - a statement that holds such a character anywhere in its text, or bytes
     that are not UTF-8, when the connection's character set or the
     results' is utf8mb3 (MySQL reads it as `?`, the copy as it is). A
     prepared statement's arguments count too, checked as the client sent
     them, except one sent as a `BLOB`, which MySQL takes as bytes. Counted
     as `veto`. (A string literal outside printable ASCII stays on MySQL
     under any session already, see "The copy itself compares text"; this
     also covers a comment, a name and an argument.)
   - an answer of the copy with such a character (or bytes that are not
     UTF-8) in a text cell, when the results are in utf8mb3: MySQL would
     send `?` there, so the copy's answer is not sent and the statement runs
     on MySQL instead. Counted as `session_differs`, and the log says so
     once per connection. The copy's answer is checked whole before any of
     it is sent, a large one read back from its file, so such a session
     pays one more pass over each answer. A `BLOB` is not checked: MySQL
     sends its bytes as they are (a list of them is, being sent as JSON
     text). The connection then remembers the statement (by its shape, its
     values left out, up to 256 of them) and sends it straight to MySQL the
     next times, so it does not cost a run on the copy each time; the
     memory is dropped when the session is read again (after any forwarded
     statement that is not a plain read, such as a `SET`, a write or a
     `CALL`, or a session change the source reports), so a session that
     moves to utf8mb4 gets the copy back.

   Under utf8mb3 results the copy declares each text column as MySQL does,
   in `utf8mb3_general_ci` (33) instead of `utf8mb4_0900_ai_ci`'s 255.
   `utf8mb3_general_ci` itself does not compare like `utf8mb4_0900_ai_ci`,
   so the MariaDB client's default session gets the copy's answers to the
   statements with no string literal and no function that returns text,
   as under `utf8mb4_general_ci` (#2836); under `utf8mb3_unicode_ci`,
   which compares as the copy does, the copy answers those too. MariaDB
   after 11.4 (measured on 11.8 and 12.3; 11.4 keeps `utf8mb3_general_ci`)
   gives a client that asks for `utf8mb3_general_ci` the collation
   `utf8mb3_uca1400_ai_ci` instead (`character_set_collations`), which
   compares as the copy does, so there the copy answers that client's
   statements with a string literal too.

   Not covered: the character set MySQL reads the statement's bytes in,
   `character_set_client`, is not read back. It moves with the other two
   under `SET NAMES` and a client's handshake, and the statement check
   above runs when either of the other two is utf8mb3, which covers a
   client that asked for utf8mb3 and then changed only its collation; a
   session that sets `character_set_client` alone to utf8mb3 while both
   others are utf8mb4 is not detected. Nor are the column names of an
   answer checked: the port sends the source's names for them, and keeps
   the copy's own only when the source cannot say what they are.

   **A setting changed inside a stored function.** A `SELECT` that calls a
   stored function is a read by its text, and the function can run `SET`
   (measured: a function sets `time_zone = '+05:00'`, and the next expensive
   read was answered by the copy five hours off). So the port asks the
   source to say so itself. On each new connection to the source it sends
   one statement, `SET SESSION session_track_system_variables = '...'`,
   naming the settings of the table above (and `max_join_size`, which is
   one of the ways `sql_big_selects` changes). From then on the source marks
   the answer to any statement that changed one of them, on the packet that
   ends the answer, which it sends anyway: a statement that changes nothing
   costs no extra round trip. After a marked answer the port reads the
   session back before the copy answers again, as it does after a `SET`.
   It does the same after a statement that failed on the source: an error
   says nothing about the session, and a function that ran `SET` and then
   failed has set it. The `EXPLAIN` of step 5 is heard the same
   way, because a server can run a function while it plans (MariaDB does,
   for a deterministic function with constant arguments). Measured on MySQL
   8.0 and 8.4 and MariaDB 10.11, 11.4, 11.8 and 12.3; the account needs no
   privilege for it.

   When the source does not do this (a server, or a proxy in front of it,
   that does not offer session tracking, refuses the statement, or does
   not pass the marks on), the connection works as it did before and this
   one change is not seen on it: do not change session settings inside a
   function there. The port finds out on every connection, from the answer
   to its own statement: a source that tracks marks that answer too.
   DBTrail's log says so once per server, at warn level (`Engine Routing:
   this source does not tell the port when a statement changes a session
   setting ...`, with the reason), and `GET /api/flashback` carries the
   reason as `session_untracked` for that server.

   A source, or a proxy in front of it, can also agree to session tracking
   and then send data about the session that the port cannot read. A
   connection that fails that way while it opens is opened once more
   without asking, and works as before; one that fails later is lost like
   any connection whose packets cannot be read (error 2006), and the
   client's next connection works. Either way the port stops asking that
   server for session tracking until DBTrail restarts, and says so in the
   same warning.

   A client that sets `session_track_system_variables` itself (some
   connectors do when they connect) replaces the port's list. The port
   sees it the next time it reads the session and, when any of its
   settings is missing from the list, adds them back to the client's,
   with one more statement.

   Two things the port still does not see. A stored function that changes
   `session_track_system_variables` itself, inside a `SELECT`: from then
   on the source no longer marks its answers on that connection. And a
   prepared statement keeps, on MySQL, the reading it got
   under the SQL mode in force when it was prepared; the copy runs each
   execution under the session of that moment. They differ only for a
   statement prepared under a mode that changes how it is read
   (`HIGH_NOT_PRECEDENCE`, `ANSI_QUOTES`, ...) and executed after the mode
   was set back.

A time-travel statement on a routed connection reads and prints its times
in UTC, so it runs only when the source's session on that connection is in
UTC (the port asks, as in step 7, when it does not know); otherwise it is
refused with error 1235 naming the zone, whatever the connection did
before, and `SET time_zone = '+00:00'` runs it. When the source cannot be
asked:

- The connection had a session on the source and it is lost: the statement
  gets error 2006, like every statement on that connection, and the client
  reconnects.
- The source never let the connection in (it is down, or the forwarding
  account is refused): the statement runs, under UTC. Nothing the client
  sent ever reached MySQL, so there is no session there to differ from, and
  time travel is answered from the index alone. This is what keeps time
  travel working while the source is down.

<a id="past-the-limit-tables-that-have-not-changed"></a>
#### No maximum copy age

By default there is no limit on how old the copy may be. With Engine
Routing on, an expensive read goes to the copy whatever the age of its
snapshot. Earlier versions had a limit for every server (`--route-max-copy-age`)
and, past it, a check of which tables had changed since their snapshot. Both
are gone. A server can have a lag limit of its own, off unless it is saved
([A lag limit per server](#lag-limit) below).

**Fresh mode, the default: the copy answers with what capture has indexed.**
A server answers in fresh mode unless Fast is saved for it.

**Fast mode: the copy answers with its last snapshot.** Each
table is as old as its last refresh, so the refresh cadence on the
Snapshots page (every 5 minutes, 15, an hour...) is how far behind the
answers may be. Nothing is laid over the snapshot, so the router's memory all
goes to the statements and nothing runs in the background between
statements. Choose it for a server whose reports can be minutes old and that
needs the memory or the speed.

Choose either for one server on that server's Snapshots page in the web
interface (Settings, How current SQL answers are, then Save). The router
reads the choice within a few seconds, with no restart, and the card says
when it is applied. Right after a server turns fresh it says the server has not answered with
the newest changes yet: those of a table are gathered after the first
statement that reads it, so until a statement reads every table it asks for
with them, answers can be as old as the snapshot. `/status` says the same as
`sql_mode_warming`, which clears at the first such answer. To decide for every server instead, set `SQL_FRESH=on` or `SQL_FRESH=off` in
the compose `.env` (then `docker compose up -d router`), or
`BINTRAIL_SQL_TAILS` outside Compose: that setting decides for every
server, fresh or fast, and the Snapshots page shows the choice locked while it is there.
The server given on the command line, which has no entry of its own, is fast
unless that setting is `on`.
The router's startup lines, its card on the MySQL clients page and its
`/status` document (`sql_mode` per server) say which mode each server is in.
Fresh mode costs memory taken from the statements: while at least one server
is fresh, the router sets aside a fifth of its memory for the tails and may
run fewer statements at once, and it updates the tails every second while
statements arrive. Once no statement has read a table for 15 minutes its tail
is updated every ten seconds instead, for a day after the last one
([#3645](https://github.com/dbtrail/dbtrail/issues/3645)): the first
statement after a quiet stretch reads the few seconds of changes written
since the last update, not every change since the updates stopped. For each
table a statement
reads, the newest change of each row the
index holds after the table's snapshot (the table's tail) replaces the
snapshot's row, so the answer is about as far behind as capture, usually
seconds, plus about a second more: the tails are brought up to date in the
background, a second after the previous update ends, while statements read
them, and a statement reads the newest version ready instead of waiting for
the index. While an update is slow, the answers are older by as long as it
takes.
A statement reads every table at one moment, with every table's tail, so a
join never pairs a row of now with a row of an hour ago. A newer snapshot
that links the table's file forward, as a snapshot update does, usually
does not rebuild its tail: at the first update over the new snapshot the
tail is trimmed in memory to the changes the snapshot does not hold, with no
read of the index. A tail is built from the index the first time a
statement reads the table in a router's life (or after about a day in which
none did, or when another table needed its memory and no statement had read
it for 15 minutes); after a snapshot that wrote the table's file again instead of
linking it (a full backup, a compaction of its changes, snapshot folders on
two filesystems) or whose file cannot be told apart by the file system; and
when the tail could not go on (over its budget, a changed definition, a
binary log that started again, capture behind the new snapshot). When a table it
reads has its tail on the way (being built), the statement waits for it, up
to 3 seconds, and the router brings it up to date at once instead of after
its pause, both when the statement starts waiting and when the build ends.
When the tail is still not there after that, a statement on a
connection that routes goes to your MySQL (counted as `copy_too_old` in the
router's reasons), and one on a connection that does not route
(`<server>@copy`, Engine Routing off) is answered from the snapshot with a
warning that says so and why (`SHOW WARNINGS`): an answer from the snapshot
alone there would read as fresh and be minutes old.

A table that cannot have a tail is read as of its snapshot, every table of
the statement with it, as in fast mode; the answer's lag (`data_as_of`,
`behind_source_seconds` in the router's `/status`) is that snapshot's, and a
server's lag limit (`max_behind_source_seconds`) decides as always. The
answer comes with a warning that says so and names the tables
(`SHOW WARNINGS`, code 1105), on a connection that routes and on one that
does not. Such a statement is not sent to your MySQL for it: a table can stay
without a tail until its next snapshot, or for good (a text key), and every
heavy report over it would go there meanwhile. The router's `/status` counts
these answers on routing connections per server under
`heavy_older_on_copy`, as `tails_not_ready`. While the index holds no captured
change at all, the warning says that instead (`no change of this server has
been captured yet`), so a capture that never recorded anything shows, unless
capture is known to be caught up with your MySQL and nothing changed since the
snapshot: then nothing is missing and nothing is said. Known means:

- capture was caught up (its last caught-up mark, from your MySQL's
  replication heartbeats) within the last 60 seconds;
- your MySQL writes every change to its binary log: no `binlog-do-db` or
  `binlog-ignore-db`, and, when it is a replica, `log_replica_updates` on.
  The router reads this with capture's account, at most every 30 seconds per
  server. A MariaDB source is not read for this, so it keeps the warning;
- since the snapshot the index records no schema change of the tables, no
  loss in capture, no change of source server, and holds every change from
  before the snapshot on; each table is one capture records.

Anything not known keeps the warning. Right after capture is cut from your
MySQL, or falls behind, the warning comes back within 60 seconds of its last
caught-up mark. A write that reached your MySQL in those seconds and is not
captured yet is not seen, as for the answer's lag. A write made with
`SET sql_log_bin = 0` never reaches the binary log, and nothing can see it.
When capture reads a replica, caught up means caught up with that replica: a
replica that stopped replicating, or one that leaves tables out with
`replicate-*` filters, is behind its own source with nothing said. On a
quiet MySQL, the first caught-up mark can take about a minute after capture
connects (two heartbeats 30 seconds apart, plus a checkpoint), and the router
keeps what it read of capture's state for up to 30 seconds, so the warning
can stay for about the first minute and a half (measured: 84 seconds after
`server add` on a quiet MySQL 8.4). Three
other cases say nothing, as in fast mode: a statement on a routing connection whose
tables the router checked are unchanged on the source (`tables_unchanged`), a
statement whose tables the port cannot tell from its text (below), and one
whose only tables without a tail have a snapshot that does not record its
binary log position (a backup converted with `bintrail baseline` from a dump
that could not read it). A table cannot have a tail when:

- a column of its primary key is not an integer, `DECIMAL`, `DATE`,
  `DATETIME`, `BINARY` or `VARBINARY`. A text key, under any collation, has
  no tail: the copy compares text without MySQL's collation, so a key could
  match another row. A `TIMESTAMP` key has none: the snapshot does not
  record the time zone its dump was read in, so its keys cannot be proven
  to be the instants the binary log carries. Neither has a `DECIMAL ...
  ZEROFILL` key, which a dump prints padded with zeros;
- a change since its snapshot has a key value the copy may store another
  way, until a snapshot newer than that change: a `BINARY(n)` value that
  ends in 0x00 bytes (MySQL pads it, the binary log does not carry the
  padding), an empty binary value, a binary value whose text starts with
  `0x` or `0X`, a zero date, a `DECIMAL` minus zero or one with another
  number of decimals than the column's, or a key its row does not spell the
  way capture stored it;
- its definition changed since its snapshot, capture lost events since, or
  the source server changed. On a Percona XtraDB Cluster with
  `gtid_mode=ON` behind a proxy, a capture restart that lands on another
  node of the same cluster does not count as a change of server for a
  snapshot an update wrote (it records its cut as `bintrail.cut_event_id`):
  capture records that both nodes are in one cluster and that the new node
  holds every transaction it already recorded, and that snapshot's
  recent changes are read in the order capture indexed them, not by binlog
  position. A change to any other server still counts, and so does any
  change with GTIDs off, and any change for a full read before its first
  update. On MariaDB, a move between nodes behind one address records no
  change of server at all;
- capture does not record it, `bintrail index` also wrote the index, or the
  index holds no captured change yet;
- its tail would pass its budget when it is built, or a build of it failed
  and is being tried again (below);
- tails stopped at different moments (one passed its budget, below).

A statement whose tables the port cannot tell apart (a `WITH` that reads
another `WITH`, for one) reads no tails either, and neither does a statement
answered from an earlier snapshot because the newest holds more unmerged
changes than it can read (that answer says so).

A table whose changes since its snapshot pass its budget, or whose tails
together pass theirs (`BINTRAIL_SQL_TAIL_MAX_KEYS`,
`BINTRAIL_SQL_TAIL_MAX_BYTES`, below), keeps its tail, which stops
advancing until the next snapshot. When an update of the tails fails or
runs out of time, statements keep reading the last version that was
brought up to date (older, and the answer's lag says by how much), for up
to 15 minutes. An edit of a server that leaves its index connection alone
(its application login on the port, a setting) keeps its tails. The copy
never answers a connection with less of the index than an earlier answer of
the copy on that same connection held: such a statement goes to MySQL, or,
on a connection that does not route, is answered with a warning that says
so. (An answer of MySQL on a routing connection is MySQL's own, and the next
answer of the copy can be a second or so behind it, as any replica is.) A
statement waiting for a tail holds its place among the statements that run
on the copy at once.

In fast mode (saved for the server, or `off`, `false`, `0`, `no` or `fast`
in the setting for every server) the copy answers as it
was at its last snapshot. A value of the setting that is neither on nor off is named in the
startup line and decides nothing. The console's own SQL card always reads the snapshot.

**Waiting for the source (`BINTRAIL_SQL_FRESH_WAIT`, `SQL_FRESH_WAIT` in
the compose `.env`).** In fresh mode a statement reads the newest tails ready
when it arrives, so a row a client wrote a few milliseconds before can be
missing. With the wait on (`on` is 200 ms; a duration like `500ms` sets it, up
to `10s`), a statement whose tables all have tails first reads where the
source's binary log stands (`SHOW BINARY LOG STATUS`, `SHOW MASTER STATUS` on
older MySQL and MariaDB), waits until capture's saved position reaches it
(capture saves it about every 150 ms while it writes), wakes the tails'
update and waits for it. Past the limit it answers with what is ready, as
without the wait. It is read with the account capture uses, which has
`REPLICATION CLIENT`, over a small pool of the router's own per server; a
source that refuses the read is said once in the log, shown in `/status`,
and tried again after 5 minutes. Statements that arrive while a read is in
flight share it. A statement does not wait when a table it reads has no
tail, when capture is known to be behind (a source position read 2 s ago
not reached yet), when the two positions belong to different binary logs
or capture's position is of another server (by `@@server_uuid`, or
`server_id` on MariaDB: a failover, a replaced source), or when capture saved
no position. Two limits to know: the wait holds only when capture reads the
server your clients write to (with capture on a replica, the replica's
position may not hold a write yet); and after a statement with no row and no
commit of its own (a `GRANT`, a `CREATE USER`, a binary log rotation) on a
source that then goes quiet, capture's saved position stays behind the
source's until the next write, so statements in the meantime run out of the
wait, then skip it as `capture_behind`. A statement
in a transaction goes to MySQL, and a time-travel statement reads no tails,
so neither waits. A waiting statement holds its place among those that run
on the copy at once. The router's `/status` shows per server `fresh_wait`:
`limit_ms`, `statements`, `reached`, `ran_out`, `cancelled`, `skipped` by
reason, `median_wait_ms`, and `position_refused` while the source refuses.
Measured with capture alone (no router): under 10,000 to 19,000 row changes
a second, capture's saved position reached the source's within 200 ms for
96 % of writes (median 0.12 s); with little traffic the floor is the second
complete transactions wait before they are written (`BINTRAIL_COMMIT_WITHIN`),
so a statement there often runs out of a 200 ms wait. Not yet per server
(environment only). PostgreSQL sources do not wait.

**During an update of the recent changes, a statement does not wait, and may
answer from the version before that update, with no notice.** That is usually
seconds behind, and a minute or more in a long update. With
`BINTRAIL_SQL_FRESH_WAIT` on, a statement the wait applies to first waits for
the running update, for at most half of the statement's time limit (30 of 60
seconds by default), and only then for the source. A write captured before
that update began is read; a write made during it needs the next update to
finish within the wait, or the statement answers from the version before it.
A table with no version yet
(the first statement on it) waits for the
running update under the same limit, with the switch on or off; past it the
statement goes on: under routing MySQL answers, and on a connection that does
not route the copy answers from the snapshot with a warning.

**Right after a new snapshot, the snapshot before it answers.** The tails need
an update before they can be laid over a new snapshot. On the MySQL port, until
that update is done, a statement reads every table from the snapshot before,
with the tails already laid over that one, and does not wait. The lag its
answer reports is that data's. It keeps its place among the statements that run on
the copy at once, so a line that filled meanwhile does not refuse it. This lasts at most 60 seconds from when the
index was last read for those tails. Then the statement waits as above. It also
waits when:

- a table it reads had no tail over the snapshot before, or its columns
  changed between the two;
- the snapshot before was already removed (Keep by count set to 1);
- an earlier answer on the connection is newer than those tails, or the
  server's lag limit (`max_behind_source_seconds`) does not allow them;
- it reads several tables (a join) whose tails over the snapshot before end at
  different instants;
- it reads `events`, or `BINTRAIL_SQL_FRESH_WAIT` is on.

On a PostgreSQL server the first statement after a new snapshot waits for the
running update. While the index
holds no captured change at all, the first change can be missing from
statements that run during the update that brings it.

Two budgets bound the tails, because they live in the router's memory:

- `BINTRAIL_SQL_TAIL_MAX_KEYS` is the most keys one table's tail holds,
  500,000 when unset. For a PostgreSQL server whose tails have a memory
  bound (the next setting) it is that bound divided by 176 bytes, the least
  one key counts, never below 2,000,000 and never above 8,000,000: below
  8,000,000 the memory is then what holds them. The ceiling is for the
  write of a table's whole tail, which fresh reads wait for: 6,000,000 keys
  took 31.6 seconds, so 8,000,000 take about 42. A deleted row is held as
  its key and its position only. A table whose changes since its snapshot pass it
  freezes its tail: statements keep reading the changes it holds, nothing
  newer, until the next snapshot is published and the tail is rebuilt. The
  router logs it as "a table's tail is over its budget" with the reason. A
  source that changes more keys than that inside one refresh interval wants
  a higher value, or a shorter interval.
  A scheduled server does not wait for its slot in that case: once a
  minute `watch` counts the changes indexed since the server's last update,
  and at 250,000 (half of the default) it starts the next update right
  away. For a PostgreSQL server the number is 1,000,000, half of the least
  its tails hold under a memory bound; on a machine of about 4 GiB or less
  the memory bound can still freeze a tail first. The count is of every table of the server and every
  change of a row, so the update can come before any one tail is half
  full. It starts at most one such update per snapshot, and none within
  five minutes of the end of the server's last update, so the server is
  free in between for a restore or an export. It counts only for a server
  whose newest snapshot this `watch` made itself with an update: after a
  restart, and after a full read, the slot's update comes first. What it
  starts is an update, and one that fails is not followed by a full read:
  the slot decides. Where the slot would take a full read instead of an
  update, nothing starts early. An update that is still running when its
  slot comes takes the slot's place: the slot is recorded as skipped
  because a job was running, and if that update then fails it is handled
  as the slot's own would be. A server saved as Fast is not counted, and neither is
  one whose every update is sent to S3, where an update before its slot
  would be one more upload; with an upload interval set, it is counted.
- `BINTRAIL_SQL_TAIL_MAX_BYTES` is the most memory every tail of one
  server together may hold, by the router's own estimate: one fifth of the
  memory the process plans with when unset (the machine's, or the share of
  it `BINTRAIL_MEMORY_SHARE` names; none when that is unknown), a size
  such as `2GiB` to set it, `0` or `off` for no bound. A router that serves
  several servers gives each its own share. The table whose fold would pass
  it is the one that freezes, with a reason that says memory, not keys; and
  while the frozen tails keep the total at the bound, every other table's
  tail that changes freezes too, until the next snapshot rebuilds them.
  The estimate counts the rows the tails hold, not every byte Go keeps
  around them, so it is a budget to size, not a ceiling the process cannot
  pass.

A value of either that cannot be read is warned in the router's log when the
port first reads tails, and the default stands.

This is the trade a read/write split through a proxy already makes: on one
connection a cheap statement is answered by MySQL as it is now, and an
expensive one by the copy, as far as capture has indexed. The copy is an
asynchronous replica. Its age is a number to watch, not a rule:

- `SHOW ROUTER STATUS` shows `copy_snapshot` and `copy_age_seconds` for the
  server of that connection.
  On the PostgreSQL port the statement is `SHOW dbtrail.router_status`
  ([PostgreSQL](postgres.md#which-side-answered-a-statement-show-dbtrailrouter_status)).
- `bintrail_read_routing_copy_snapshot_timestamp_seconds` is the same number
  for Prometheus. Alert on `time()` minus it, the way replica lag is alerted
  on ([Observability](observability.md#engine-routing-bintrail_read_routing_decisions_total)).
- For the last statement on that connection, `SHOW ROUTER STATUS` also says
  who answered it (`last_answer`: `copy`, `mysql`, `refused`, or `none`
  before the first). When the copy answered, it shows the instant the data
  it read had been indexed through (`last_answer_indexed_through`) and how
  old that was when the statement finished (`last_answer_age_seconds`). This
  is what capture had indexed by then, not the source at that instant. When
  it cannot be told, both read `unknown`. The number can be older than the
  truth but never newer. Statements on the `_flashback`, `_snapshot` and
  `_diff` schemas are not counted here, as they are not in the statement
  counts.

<a id="who-answered-at-a-terminal"></a>
#### Who answered, at the mysql client or MySQL Shell

At a terminal there is no need to run `SHOW ROUTER STATUS` after each
statement. When the client is the `mysql` command-line client or MySQL Shell
(`mysqlsh`), the port adds one note to every statement the copy or MySQL
answers. The client prints `1 warning` after the result, and `SHOW WARNINGS`
shows the note. `\W` prints the warnings after every statement. This is the
`mysql` client 8.4 with `\W` on, run with `-vvv` (which echoes each
statement) on a routed connection:

```text
--------------
SELECT status FROM orders WHERE id = 1
--------------

+--------+
| status |
+--------+
| live   |
+--------+
1 row in set, 1 warning (0.00 sec)

Note (Code 1105): answered by MySQL: cheap_plan
--------------
SELECT status, count(*) FROM orders GROUP BY status
--------------

+--------+----------+
| status | count(*) |
+--------+----------+
| copy   |        2 |
+--------+----------+
1 row in set, 1 warning (1.04 sec)

Note (Code 1105): answered by the copy
--------------
SET @x = CAST('1a' AS UNSIGNED)
--------------

Query OK, 0 rows affected, 2 warnings (0.00 sec)

Warning (Code 1292): Truncated incorrect INTEGER value: '1a'
Note (Code 1105): answered by MySQL: session_setting
```

MySQL Shell prints the same notes as `Note (code 1105): ...`.

- `answered by MySQL: <reason>`: the reason is the one `SHOW ROUTER STATUS`
  counts under `reason_<reason>`.
- `answered by the copy`: when it is known, the note adds the instant the
  data was indexed through and its age when the statement finished, as
  `answered by the copy, data indexed through <instant> (<n> seconds old)`.
  These are the same values as `last_answer_indexed_through` and
  `last_answer_age_seconds`. When they are `unknown` there, as in the example
  above (a snapshot that does not record its binlog position), the note says
  `answered by the copy` and nothing more.
- A statement with warnings of its own keeps them: `SHOW WARNINGS` and `\W`
  list them, then the note, and the count is MySQL's plus one.
- Statements the port answers itself get no note: `SHOW ROUTER STATUS`,
  `SHOW WARNINGS`, a `USE` typed in the `mysql` client, a `SELECT DATABASE()`
  on a `<server>@copy` connection, and the `_flashback`, `_snapshot` and
  `_diff` schemas. Errors and prepared statements get none either.

The port goes by the name the client sends when it connects, the
`program_name` connection attribute. It must be exactly `mysql` or `mysqlsh`.
Applications, drivers (Go, JDBC, Python) and every other program get no new
warning on either side, because some client libraries show warnings to their
users or treat them as problems. A client that logs in with a different
authentication method than the port's (for example
`--default-auth=caching_sha2_password` against a port that uses
`mysql_native_password`) does not get the note: the port does not read the
client's name on that kind of login. Without `--default-auth`, both clients
use the port's method.

If an application cannot read a result as far behind as capture, give its
server a lag limit (below), or have it connect straight to MySQL and not
through this port.

<a id="lag-limit"></a>
#### A lag limit per server

A server can have a limit on how far behind the source the copy may answer,
in seconds. It is off by default (0), and then nothing changes: the copy
answers whatever its lag. With a limit, a statement that would read the
copy's tables is answered there only if the data it would read is at most
that far behind the source. Past it:

- on a routed connection, MySQL answers the statement, counted under the
  reason `copy_behind_source` in `SHOW ROUTER STATUS` and on the MySQL
  clients page;
- on a connection that does not route (`<server>@copy`, or Engine Routing
  off), nobody else can answer it, so the client gets error 1105 with the
  lag and the limit: `the copy is 7201 s behind the source, more than this
  server's limit of 300 s (max_behind_source_seconds), so it does not answer
  this statement`.

Save it from the terminal, on the machine DBTrail runs on:

```sh
dbtrail port max-behind shop 5m     # or 300, in seconds
dbtrail port max-behind shop        # say the limit saved, or off
dbtrail port max-behind shop off    # remove it (the same as 0)
```

It takes whole seconds (`300`) or a duration (`90s`, `5m`, `1h30m`), and
refuses a negative value, a fraction of a second and anything else. A limit
under 90 seconds is saved, and the command says why it is not kept to the
second (below). It changes only the limit: the server's fresh or fast mode
and its LIKE switch stay as they were. `dbtrail port status` lists the limit
of each server, `off` when there is none.

Or with the web interface's API, beside the server's other choices for the
port (there is no control for it on the page yet):

```sh
curl -X PUT -H "Authorization: Bearer $CONSOLE_TOKEN" -H 'Content-Type: application/json' \
  http://127.0.0.1:8090/api/servers/7f4d577430b48821/sql-mode \
  -d '{"max_behind_source_seconds": 300}'
```

`0` removes it. A negative number, a fraction, or more than a year
(31536000) is refused. The server given on the command line has no entry of
its own and cannot have one. The limit is read for every statement, so a
change applies to open connections within the few seconds the router takes
to read the servers file again; no connection is closed. `SHOW ROUTER STATUS`
shows it as `max_behind_source_seconds` (`off` when there is none), and the
server list (`GET /api/servers`) as `sql_max_behind_source_seconds`.

The lag is the number `behind_source_seconds` reports after an answer, read
like MySQL's `Seconds_Behind_Source`, measured before the statement runs:

- What the data reaches. In fresh mode, when every table the statement reads
  has its tail, the tails' instant: a server whose snapshot is hours old and
  whose tails are caught up is within the limit. Otherwise the instant the
  snapshot was cut at, read once per snapshot from the index; the older of
  the two when a statement reads both.
- Capture. When capture is caught up with the source and the data holds
  every event the index holds, the lag is 0: a quiet source whose data is
  old but still current is answered from the copy. Otherwise it is how far
  the data is from the newest indexed event, or from now when capture is not
  caught up.
- Capture's state is read from the index at most every 30 seconds, and is
  counted as caught up for a minute after its last stamp. So for up to about
  a minute and a half after capture stops, a statement can still be answered
  from the copy, and with capture healthy the events of the last 30 seconds
  can be missing from data that reads 0 behind. A source whose clock runs
  ahead of the router's reads as that much less behind. Pick a limit of a few
  minutes or more: under about a minute and a half it is not kept to the
  second.
- When the router cannot read the server's index, its log warns about it
  now and then, so a copy that stops answering under the limit is not
  silent.
- When the lag cannot be told (the router cannot reach the server's index, a
  snapshot whose cut was not recorded, a copy read through the moving
  `current` link), it is not within any limit: MySQL answers, counted under
  `copy_age_unknown`, and a connection that does not route gets the reason.
  A PostgreSQL source has no caught-up stamp, so its lag is always the
  data's age.
- The change log (`events`) is history, not the tables' state: a statement
  that reads none of the copy's tables is not held to the limit.

What this is and is not:

- **The copy's answer is as fresh as its snapshot, or as capture in the
  fresh mode.** A heavy read served from the copy sees what the last
  snapshots hold, however long ago that was, and in the fresh mode what
  capture has indexed, except over a table that has no tail ([No maximum copy age](#no-maximum-copy-age) above).
  A `SELECT` that must see the last second belongs in a transaction, which
  MySQL always answers.
- **The copy's grants are nobody's; the forwarded ones are the forwarding
  account's.** Forwarded statements run with the server's forwarding
  account, never with the account DBTrail captures with. Give this port
  to people who may do on MySQL whatever the forwarding account is granted.
  To bound it, give that account only the grants the port should have and
  keep the port read-only, as it starts (both below).
- **Two things are translated: backtick-quoted names and `STRAIGHT_JOIN`.** DuckDB does not read
  MySQL's backtick-quoted names, and most ORMs and drivers quote every name
  that way. So a statement reaches the copy, routed or on the plain port, with each
  `` `name` `` written `"name"`, which is how the copy quotes a name:
  ``SELECT `orders`.`id` FROM `orders` `` is sent as
  `SELECT "orders"."id" FROM "orders"`. Every other byte is the client's.
  A backtick inside a string literal or a comment is left alone.
  `STRAIGHT_JOIN`, MySQL's join that reads the left table first, is written
  as the join it means: `a STRAIGHT_JOIN b ON ...` (or `USING`) is sent as
  `a JOIN b ON ...`, `a STRAIGHT_JOIN b` with no condition (MySQL filters in
  `WHERE`) as `a CROSS JOIN b`, and the modifier in `SELECT STRAIGHT_JOIN`
  is dropped. The order is kept when the statement fixes it for every
  join: when each join of each `FROM` is a `STRAIGHT_JOIN` (no other
  `JOIN`, no tables listed with commas), the statement runs on the copy
  with its join reordering off, so the copy too joins the tables in the
  order they are written. That matters on queries written for their
  order: the copy's planner sees the tables through views and guesses
  their sizes, and on such a query it can pick an order whose intermediate
  results grow past every limit (a CH-benCHmark Q5 that wrote 351 GB of
  spill and never answered took 5 seconds in the written order). The copy
  can only keep the order for all the joins of a statement or for none,
  where MySQL keeps it for the joins `STRAIGHT_JOIN` names; so a statement
  that mixes `STRAIGHT_JOIN` with other joins, or uses it only in a
  subquery, is planned on the copy as any other, since keeping the written
  order for the joins the client left open could pair tables that share no
  condition. If the condition cannot
  be read (a prepared statement whose placeholder sits inside the right side
  of the join), the copy refuses the statement and MySQL answers it. MySQL
  always gets the statement as the client wrote it.
  **The join order of a list of tables, picked before it runs.** A routed
  statement with no `STRAIGHT_JOIN` anywhere (as a join or as `SELECT
  STRAIGHT_JOIN`; one in a comment, a string or a name does not count)
  whose `FROM` is a list of tables
  separated by commas (`FROM a, b, c`, every condition in `WHERE`) does not
  get the copy's own join order. When the order written is connected
  already (each table has a condition with one of the tables before it), it
  runs in that order, with the copy's join reordering off. Otherwise the
  copy writes it again with the largest table first and, each time, the
  smallest table a condition joins to those already placed, and runs that.
  The new text must parse back to the same statement and give the same
  columns; it is the copy's alone, and the client, MySQL and the audit
  record keep the statement as written. Anything else (one table, an
  explicit `JOIN`, a subquery in `FROM`, `WITH`, an `OR` at the top of
  `WHERE`, `*`, `COLUMNS(...)`, a column the copy cannot place in exactly
  one table) is planned as any other statement. The copy's planner, which
  reads the tables through views, picked orders for CH-benCHmark Q5, Q8 and
  Q21 that ran out of memory, and MySQL then answered them later than it
  would have alone; picked this way they answered in 2.9 s, 0.67 s and
  1.8 s on a copy of 100 warehouses, every answer the same, and no other
  report of the 22 was more than 1.6 times slower. A statement whose order
  written is connected but slow can take longer than in the copy's own
  order; a statement that runs out of memory in the order picked is not
  run again in another one, and MySQL answers it as before. A statement
  with `STRAIGHT_JOIN` keeps the order written where the copy can keep it
  (above) and is planned as any other where it cannot, never reordered.
  `/status` counts, per server under `join_orders`, the copy's answers the
  client got this way (an answer the port threw away and sent to MySQL is
  not one): `written`, `connected`, and `failed` when picking the order
  failed on an error, which is also logged as a warning, and the statement
  ran in the copy's own order. The port without routing plans every
  statement as before.
  **The filter an `OR` implies, added beside it.** When a routed statement's
  `WHERE`, or the `ON` of an inner join, holds an `OR` whose every branch
  says `col = literal` or `col IN (literals)` among its conditions, the copy
  runs it with `col IN (every one of those literals)` added in `AND`, so it
  can filter the table as it reads it. CH-benCHmark Q19 says
  `ol_w_id IN (...)` in each of its three branches; with
  `ol_w_id IN (1, 2, 3, 4, 5)` added it went from 1.07 s to 0.42 s on a
  copy of 100 warehouses, with the same answer. The filter is implied by
  the `OR`, so no row changes; and `IN` compares text exactly as `=` does on
  the copy (case folded, a `_bin` column by its bytes, a trailing space
  counted). It is left out when a branch does not restrict that column,
  when the column is written differently in two branches (`ol_w_id` and
  `order_line.ol_w_id`), when the column is a select item's alias, when a
  value is a placeholder, `NULL`, a subquery, a cast or an expression, when
  the literals are of two types or are numbers against a text column, and for
  `NOT IN`, `<>`, `IS NULL`, an `OR` under `NOT`, in the select list, in a
  `CASE`, in `HAVING`, and in the `ON` of an outer join. Each subquery, `WITH`
  and part of a `UNION` is read on its own. The router decides with the
  statement as written; only the text the copy runs changes, never what
  MySQL, the client or the audit record see. If a step of the rewrite
  fails, the statement runs as it is and the log says so in a warning.
  **LIKE without case, a switch per server, off by default.** MySQL
  compares `LIKE` without case under its default collations; the copy
  compares it with case, so `name LIKE 'pr%'` finds "PRODUCT" on one and
  not on the other, and a statement with `LIKE` stays on MySQL. With the
  switch on, such a statement may go to the copy and each `LIKE` is sent
  as `ILIKE`, the copy's `LIKE` without case, which is how the copy already
  compares `=`. Differences are left, and they are why the switch is off
  by default: MySQL's collation decides what matches, and the copy has
  none. Measured on MySQL 8.0, where `ILIKE` on the copy answered
  otherwise than `LIKE` on MySQL:
  - `utf8mb4_0900_ai_ci` (MySQL 8's default): accents (`'é' LIKE 'e'` is
    true on MySQL), some letters that are not accents (`'đ'`, `'ø'`, `'ł'`
    match `d`, `o`, `l`), and a few letter forms (Greek final sigma `ς`
    matches `Σ`, `ſ` matches `s`);
  - `utf8mb4_general_ci` (the default of MySQL 5.7 and of MariaDB) and
    `utf8mb4_unicode_ci`: the same, plus, under `general_ci`, `ß` matching
    `s` and the dotless `ı` matching `I`; both ways, the copy also finds
    `ß` for `ẞ` and some Cherokee letters MySQL keeps apart;
  - a case-sensitive collation (`_cs`): MySQL compares with case, the copy
    without, as it already does for `=` on such a column.
  A table with a column under a `_bin` collation is the exception the copy
  does not take: the copy compares such a column byte for byte for `=`, and
  a statement with `LIKE` over that table stays on MySQL. So does a `LIKE`
  whose pattern is not written in the statement or passed as `?` (a column
  or an expression can hold a backslash, an escape in the pattern on MySQL
  and a character on the copy), a prepared statement with `LIKE` whose
  argument holds a backslash, `SOUNDS LIKE`, `REGEXP` and `RLIKE`. Turn it
  on with `PUT /api/servers/{id}/sql-mode` and `{"like_ignores_case":
  true}`. A connection reads the switch when it opens; changing it closes
  the server's open connections on the port, so the change is in force at
  once (turning it off is how to stop an answer that is not MySQL's).
  Nothing else of MySQL's
  dialect is translated: a function, an operator or a clause the copy does
  not have is still refused by the copy and answered by MySQL. That costs
  the failed attempt on the copy before MySQL answers (37 to 55 ms measured
  on a statement MySQL answers in under 1 ms), so three spellings that ORMs
  and drivers send, and that the copy always refuses, stay on MySQL without
  trying the copy, as text and as prepared statements. The counter shows
  them as `mysql` / `veto`: before, `copy_refused` when the plan was
  expensive, and `cheap_plan` or `bounded_limit` when MySQL answered
  anyway.
  - `LIMIT` with the offset first and a comma: `LIMIT 0, 20`, `LIMIT ?, ?`
    (what SQLAlchemy sends), in the statement or in a subquery. The copy
    only reads `LIMIT 20 OFFSET 0`, which is not kept back;
  - `ORDER BY NULL` (what Django sends after `GROUP BY`, to ask for no
    sort), also as `ORDER BY NULL, id` and `ORDER BY NULL DESC`. The copy
    refuses to sort by a constant. A window written `OVER (ORDER BY NULL)`
    or `OVER (PARTITION BY a ORDER BY NULL)` is not kept back: the copy
    answers it, with the same rows. `NULL` further down the list (`ORDER BY id, NULL`) and
    other constants (`ORDER BY 'x'`, `ORDER BY 1.5`) are not recognized:
    the copy refuses them and MySQL answers after the attempt, as before;
  - `_binary` before a string (`= _binary'x'`, how some drivers write a
    bytes argument). `LIKE BINARY`, `BINARY col` and `= BINARY 'x'` were
    already kept on MySQL. A cast (`CAST(col AS BINARY)`) is not kept
    back: the copy answered the same in every statement compared, and
    refuses a cast of a number, a date or text outside ASCII.

  The rewrite
  is not attempted, and the statement stays on MySQL without trying the
  copy, when it would be a guess:
  - a name that holds a backtick (written doubled, `` `a``b` ``) or a double
    quote (`` `a"b` ``), or an empty name (` `` `);
  - a quoted name right before a parenthesis (`` `sum`(x) ``): MySQL
    refuses a quoted `COUNT` and takes a quoted `sum` for a stored
    function, where the copy would call its own. A common table expression
    with a column list (``WITH `t` (`a`) AS ...``) has the same shape and
    stays on MySQL too;
  - a quoted name right before a string literal (`` `text` 'Label' ``):
    the column `text` under the alias `Label` on MySQL, the constant
    `'Label'` of type `text` on the copy, and both answer. The same holds
    for `` `int` '5' ``, `` `date` '2024-01-01' `` and every other name the
    copy has a type for. The unquoted spelling (`text 'Label'`) is kept on
    MySQL too, by the two rules for a word before a string further down;
  - a quoted name right after `U&` (two columns and an operator on MySQL,
    one Unicode-escaped name on the copy);
  - a string, a quoted name or a comment that never ends, and a comment
    with another `/*` inside it (MySQL ends it at the first `*/`, the copy
    at the matching one);
  - a carriage return inside a `-- ` comment that is not the end of the
    line (MySQL ends the comment at the line feed, the copy at the carriage
    return), MariaDB's executable comment `/*M! ... */`, and a `$...$`
    pair such as `$$` (a name on MariaDB and MySQL 8.0, the start of a
    dollar-quoted string on the copy; MySQL 8.4 refuses it). These three stay on MySQL with or without quoted names;
  - a double-quoted string or a backslash inside a string, which were
    already kept on MySQL. A double-quoted name under the source's
    `ANSI_QUOTES` is not recognized as one: it stays on MySQL as well.

  The names of the result's columns are the source's. Left to itself the
  copy names a column its own way: an expression with no alias by its own
  text (`count_star()` where MySQL says `COUNT(*)`, `(count_star() + 1)`
  for `count(*) + 1`), a column as the table stores it where MySQL repeats
  the statement's spelling (``SELECT `ID` `` is `ID` on MySQL and `id` on the
  copy), a string literal with its quotes. A program that reads a result by
  column name would then find one name or another depending on who answered.
  So for a statement the copy answers, the port asks the source how it names
  the statement's columns (it prepares the statement there, which runs
  nothing, and closes it) and sends the copy's answer under those names. A
  prepared statement already has them, from its own `PREPARE`. The question
  costs one more exchange with the source, only for statements the copy
  answered, and has a time limit of its own. If the source
  cannot say (it refuses to prepare the statement, or counts other columns
  than the copy returned), the answer keeps the copy's names and the log
  says so, once per connection. The plain port without Engine Routing
  (`<server>@copy`) has no source to ask: it reads the names from the
  statement as the client wrote it, as MySQL does. An expression with no
  alias is headed with its own text (`count(*)`, `n + 1`, `COUNT( * )`), and
  a prepared statement's column with its template's (`?+1`). Where that
  reading is not sure (an alias, a bare column, a string on its own, a
  leading `+`, a `*` in the list, and the copy's own SQL such as
  `* EXCLUDE (...)`, `COLUMNS(...)`, `DISTINCT ON` or `total: sum(x)`), the
  column keeps the copy's name. That
  port translates only backtick-quoted names and `STRAIGHT_JOIN`, as above.
- **Where the copy answers differently without an error.** The veto list
  keeps the known cases on MySQL (a column position written with a plus
  sign in `ORDER BY` or `GROUP BY`: `+3`, `(+3)`, `+(3)` and `++3` are the
  third column on MySQL and a constant on the copy, which would sort by
  nothing (`3` and `(3)` are the third column on both, and `3+0` a constant
  on both, so those go to the copy); `GROUP_CONCAT`, the clock forms the copy
  does not have,
  `LIKE`/`REGEXP` (`LIKE` can go to the copy with a server's switch, see
  "LIKE without case" above), `COLLATE`, `DIV`, `||`, `^`, double-quoted string
  literals, a backslash inside a string literal (an escape on MySQL, a
  plain character on the copy: `'a\\b'` and `'it\'s'` name different
  strings), `--` with no space after it (two minus signs on MySQL, where
  `5--3` is 8; a comment on the copy), a `#` comment (a comment on MySQL; on the copy `#2` is the table's second column), `count(DISTINCT ...)` over text, an
  expression or a column whose type is not known (over a bare whole-number or
  exact `DECIMAL` column, `COUNT(DISTINCT ol_w_id)`, the copy answers: both
  count the same values; a date stays on MySQL, since the copy holds the
  zero date as NULL; a name a subquery or `WITH` defines, or the aggregate in
  `HAVING` or `ORDER BY`, stays on MySQL), `INSTR`/`LOCATE`,
  `CONCAT`, `LEAST` and `GREATEST` (one NULL argument makes them NULL on
  MySQL, and the copy skips it: `CONCAT('a', NULL)` is `'a'` there;
  `CONCAT_WS` skips it on both and goes to the copy), a binary column turned
  into text, whatever the plan (#3741): `CONCAT`, `CONCAT_WS`, `LEAST`,
  `GREATEST` or a `CAST` to anything but `BINARY` over a `BLOB`, `BINARY`,
  `VARBINARY`, `BIT` or spatial column, or over the bytes `UNHEX` and
  `FROM_BASE64` return, also under a name a subquery or `WITH` gives it
  (MySQL uses the bytes, and the copy writes `\x00` for each one that is not
  printable), and `HEX` of a `BIT` column (`801` on MySQL, `0801` on the
  copy); `HEX`, `MD5`, `SHA1` and `TO_BASE64` of the others go to the copy,
  a `BIT` column compared with anything but that same column, whatever the
  plan (#3802): `=`, `<>`, `<`, `IN`, `BETWEEN`, `CASE bt WHEN`, `NULLIF`, a
  join's `ON` or `USING`, a comparison with a subquery's rows, and a `UNION`,
  `INTERSECT` or `EXCEPT` that puts it in one column with something else,
  also under a name a subquery or `WITH` gives it (MySQL compares the `BIT`
  as a number, and a string beside it as one too, so `bt = 'a'` is true for
  `b'0'`; the copy compares the bytes it holds). The column with itself
  (`x.bt = y.bt` in a self join, `bt IN (SELECT bt ...)`) goes to the copy;
  two different `BIT` columns do not, nor one whose name another column of
  the statement's tables has, the value of a `BIT` column returned through
  something that is not the column itself, whatever the plan (#3816): `MIN`,
  `MAX`, a window function (`MAX(bt) OVER ()`, `LAG`, `FIRST_VALUE`),
  `COALESCE`, `IFNULL`, `IF`, a `CASE`, `ANY_VALUE` or a subquery in the
  select list, also in a query of the `FROM` or of a `WITH` and under a name
  one gives it, and any `BIT` column a `SELECT DISTINCT` with an `ORDER BY`
  returns (the source returns the number in some of these and the bytes in
  others, by its plan: MariaDB's `MAX(bt)` is `2049` with no `GROUP BY` and
  the bytes with one, MySQL's `MAX(bt) OVER ()` is `2049`; the copy always
  returns the bytes it holds). A `MIN` or a `MAX` that is compared or
  counted and not returned (`bt = (SELECT MAX(bt) ...)`, `HAVING`) goes to
  the copy, and so does the column itself, sorted or grouped,
  `ROUND` of a `FLOAT`, a `DOUBLE` or text (a half rounds to even on
  MySQL and away from zero on the copy: `ROUND(2.5e0)` is `2` on MySQL and
  `3` on the copy, `ROUND(0.125e0, 2)` is `0.12` and `0.13`; over a whole
  number or an exact `DECIMAL` both agree, so `ROUND(SUM(total), 2)` over a
  `DECIMAL` column goes to the copy. The copy answers only when the first
  argument is such a column, `SUM`, `MIN` or `MAX` of one, or a number
  written without an exponent, and the digits are a whole number written in
  the statement; `ROUND(AVG(total), 2)`, `ROUND(SUM(qty * price), 2)` and
  any other expression go to MySQL, even where the two would agree, and so
  does `ROUND` of any column beside a table whose snapshot has no table
  definition),
  any statement that names a `FLOAT` column, or has a star over a table
  with one (MySQL compares and computes a `FLOAT` as a double, the copy as
  a single-precision float: a `FLOAT` holding `3.14` is
  `3.140000104904175` on MySQL, so `WHERE f = 3.14` finds no row there and
  the row on the copy, and `f * 2` near the type's limit is a number on
  MySQL and `-Infinity` on the copy; a statement over the same table that
  does not name the column still goes to the copy, and a `DOUBLE` column
  is the same type on both),
  arithmetic on an `UNSIGNED` whole-number column (`TINYINT` to `BIGINT
  UNSIGNED`), on `ROW_NUMBER`, `RANK`, `DENSE_RANK` or `NTILE`, or on
  `YEAR`, `MONTH`, `DAY`, `DAYOFMONTH`, `DAYOFYEAR`, `QUARTER`, `HOUR`,
  `MINUTE` or `SECOND` (MySQL 8.4 types `YEAR` as unsigned: `YEAR(dt) -
  3000` is refused there and is `-974` on the copy): one of
  them, or a group or call that holds it, next to `+`, `-`, `*`, `/`, `%`,
  `MOD` or `DIV`, or anywhere in a statement with a subquery or a `WITH`,
  or in its `GROUP BY`, `HAVING` or `ORDER BY`, where an alias can stand
  for it (#2848). MySQL computes such arithmetic as a `BIGINT UNSIGNED` and
  refuses a negative result with error 1690, unless `sql_mode` has
  `NO_UNSIGNED_SUBTRACTION`; the copy holds `TINYINT` to `INT UNSIGNED` as
  signed numbers, so `b - u` over a `BIGINT` and a `BIGINT UNSIGNED` is a
  `DECIMAL` there, `ui - 4` over an `INT UNSIGNED` holding 3 is `-1` where
  MySQL refuses it, `-u` comes back as `18446744073709551613` where MySQL
  answers `-3`, and `ROW_NUMBER() OVER (...) - 10` is `-9` where MySQL
  refuses it. Comparisons stay on the copy (`u > -1`, `u BETWEEN -5 AND
  5`), and so do `SUM(ui) - 1`, `COUNT(ui) - 1` and arithmetic on an
  `UNSIGNED` `DECIMAL` or `DOUBLE`, which were measured equal. A prepared
  statement with an argument bound as an unsigned integer (go-sql-driver
  binds every `uint64` so) goes to MySQL when a placeholder stands in such
  arithmetic: MySQL types that argument as a `BIGINT UNSIGNED`, so `k - ?`
  with 10 bound over a `k` of 3 is refused there. Read without
  arithmetic, an `INT UNSIGNED` column or a `ROW_NUMBER` has MySQL's value
  and is declared a signed `BIGINT` ([#2856](https://github.com/dbtrail/dbtrail/issues/2856)),
  any statement that names a `FLOAT` or `DOUBLE` column declared with its
  digits (`DOUBLE(10,2)`, `FLOAT(7,2)`) or with `ZEROFILL`, or that may
  print every column of its table without naming one (a star other than
  `COUNT(*)`, `TABLE t`), because MySQL prints such a column with that many
  decimals (`0.10` in a `DOUBLE(10,2)`, and an `AVG` over it with four
  more) or padded with zeros, and the copy's answer carries neither. The
  port without routing answers from the copy and warns: the answer's
  warning count is 1 or more, and `SHOW WARNINGS` reads a `Warning` with
  code 1105 (the port's own, as for an answer from an earlier copy) that
  names each such column of the tables read and says a value there is
  written without its decimals (`0.1` where MySQL writes `0.10`). It is
  sent for every statement over such a table, whether or not the column is
  printed, since the copy's dialect reaches a column in more ways than a
  name or a star. A `FLOAT` or `DOUBLE`
  declared without digits prints on the copy as MySQL prints it, on both
  ports: six significant digits for a `FLOAT` (`3.14`, `0.333333`,
  `123457000`), the shortest exact text for a `DOUBLE`, the fixed form
  down to `0.000000000000001` and up to 15 digits, and an exponent with no
  `+` past that (`1e38`, `1.23457e-38`). A prepared statement gets the
  exact value, as MySQL sends it. NaN and an infinity, which MySQL never
  returns, are not sent: under routing MySQL answers the statement, and
  the port without routing returns error 1690,
  a date and time column of the answer whose fractional seconds the copy
  cannot tell as MySQL declares them (#2849). MySQL declares a `DATETIME`
  column with no fraction, a `DATETIME(3)` with three and so on, prints
  every value with exactly that many (`12:00:00.120`), and a client that
  formats a value by the declaration (some JDBC drivers, a tool that pads
  to the declared digits) shows what it says. The copy reads them from the
  table's definition for a column, `MIN`, `MAX` or `ANY_VALUE` of one (a
  `TIMESTAMP` column stays a `TIMESTAMP` there), a star, and `COALESCE`,
  `IFNULL`, `CASE`, `IF`, `GREATEST`, `LEAST` and a step by an `INTERVAL`
  of a whole number written in the statement over such columns (the most
  digits among them, six for a step in `MICROSECOND`s), and it knows
  `NOW()`, `UTC_TIMESTAMP()` and `FROM_UNIXTIME` of a whole number (no
  fraction). Anything else that returns a date and time (a `CAST`, a
  `TIMESTAMP '...'` literal, a column of a derived table or of a `WITH`, a
  subquery) is answered by MySQL, but one, and only in an expensive statement
  sent as text in a session in UTC: a `FROM_UNIXTIME` that a derived
  table, the only one in its `FROM`, gives a name
  (`SELECT h FROM (SELECT FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(c) / 3600) * 3600)
  AS h ...) t`), when its argument is `UNIX_TIMESTAMP` of a `DATE`, or of a
  `DATETIME` or `TIMESTAMP` column declared without a fraction, as it is,
  inside `FLOOR` or `CEIL` over a whole number up to 19999, or times one (from
  20000 on, MySQL 9 puts a second at a bucket's edge in the next bucket and
  MySQL 8 and MariaDB do not). A `DATE` stepped by a day or more, which
  MySQL returns as a `DATE`, is MySQL's too. This one is decided once the copy
  has answered, since only then is it known which columns are dates and
  times: such a statement costs the copy's run as well. On a MariaDB 11.8
  or 12.3 source `FROM_UNIXTIME` is a `TIMESTAMP`, and the copy declares it
  a `DATETIME`, as MySQL and MariaDB 10.11 and 11.4 do (#2858),
  `SUBSTRING`, `SUBSTR` and `MID` unless the position is a positive whole
  number or `-1` and the length a whole number, both written in the
  statement (`SUBSTRING('abc', 0, 2)` is `''` on MySQL and `'a'` on the
  copy; so is a negative position that reaches before the start, `-4` over
  `'abc'`, and a negative length, `SUBSTRING('abc', 2, -1)`; every negative
  position but `-1` goes to MySQL, since how long the text is depends on the
  row, and so does a position from a column or a placeholder; the copy has
  no `MID`, so MySQL answers that one anyway),
  `LEFT` and `RIGHT` unless the length is a whole number written in the
  statement (a negative length is `''` on MySQL and cuts from the other end
  on the copy: `LEFT('abc', -1)` is `'ab'` there and `RIGHT('abc', -1)` is
  `'bc'`; a length from a column or a placeholder goes to MySQL, since it may
  be negative on some row),
  a space character outside ASCII outside the statement's strings, quoted
  names and comments (a no-break space, an ideographic space, a zero-width
  space and the other Unicode spaces the copy reads as white space: MySQL
  reads them as part of a name, so over a column whose name holds a no-break
  space between `a` and `b`, writing that name unquoted reads the column on
  MySQL and column `a` under the alias `b` on the copy; the same character
  anywhere in a statement goes to MySQL too when a `/* */` comment holds a
  quote or the statement holds a `$`, since the copy then may take a string's
  character for one outside it and turn it into a plain space),
  a zero date (the copy holds `0000-00-00` as NULL: in a `DATE`, `DATETIME`
  or `TIMESTAMP` column declared `NOT NULL`, or whose default is the zero
  date, a NULL on the copy can only be one, and a statement that names such
  a column, or a star that brings it in, is checked for a NULL there first
  and goes to MySQL when one is found; a column that allows NULL and has no
  such default is not checked, since its NULLs may be the source's own, so a
  source that writes zero dates into one gets the copy's NULL for them),
  `UNION`, `INTERSECT` and `EXCEPT` when they remove duplicates (the copy
  does not compare the rows by MySQL's collation there: `SELECT 'é' UNION
  SELECT 'e'` is one row on MySQL and two on the copy, and `SELECT 'a' UNION
  SELECT 'A'` keeps either spelling; `UNION ALL` is not kept back),
  variables, ...). Five more shapes are kept on MySQL, for text and
  prepared statements alike; each was measured on MySQL 8.4 and MariaDB
  11.4 against the copy:
  - a word that starts with a digit and is not a number. `0x10` and `0b101`
    are a hexadecimal and a bit literal on MySQL, and `2fa` or `1_000` can
    be the name of a column; the copy reads the digits as a number and the
    rest as its alias, so `SELECT 0x10` is `0` in a column named `x10`
    there and `SELECT 2fa FROM users` is the number 2 in a column named
    `fa`. The same goes for an underscore inside a number, which the copy
    takes for a digit separator (`1.5_5` is 1.5 under the alias `_5` on
    MySQL and 1.55 on the copy), and for a decimal that ends in a bare `e`
    (`1.5e`: MySQL refuses it, the copy answers 1.5 under the alias `e`).
    Numbers (`10`, `1.5`, `1e5`, `1e-5`) and the same name in backticks
    (`` `2fa` ``) are not kept back;
  - `x`, `b` or `e` written right against a string: `x'41'` is a
    hexadecimal string and `b'1'` a bit string on MySQL, the texts `x41`
    and `b1` on the copy, and `e'x'` is the column `e` under the alias `x`
    on MySQL and an escaped string on the copy;
  - an `INTERVAL` whose amount the two sides read differently, in three
    spellings. A quoted amount that is not a whole number: MySQL cuts it at
    the first character that is not a digit and the copy reads a number,
    so `INTERVAL '1e2' DAY` is one day on MySQL and a hundred on the copy
    (`'1.5'`, which both cut to one, is kept back with the rest; `'1'`,
    `'-2'` and `' 12 '` are not). An amount in parentheses, or a
    placeholder: MySQL rounds it and the copy cuts it, so `d + INTERVAL
    (1.5) DAY` is two days later on MySQL and one on the copy, and a
    prepared `INTERVAL ? DAY` bound to the text `'1.5'` is two days on
    MySQL 8.4 and one on the copy. So a prepared statement with `INTERVAL
    ?` always stays on MySQL. And a quoted amount with a two-part unit
    (`INTERVAL '90' MINUTE_SECOND`): the copy has no two-part units and
    reads the unit as the column's alias (`d + INTERVAL '1:30'
    MINUTE_SECOND` is 00:01:30 on MySQL and 01:30:00 on the copy). A bare
    number with a one-word unit (`INTERVAL 1 DAY`, `INTERVAL 7 DAY`) is
    not kept back;
  - `~`: bitwise NOT over 64 unsigned bits on MySQL (`~1` is
    18446744073709551614), `-2` on the copy, where between two operands it
    is also a regular expression match;
  - a `+` or a `-` next to something the statement itself says is a date
    or a time: `DATE '...'`, `TIMESTAMP '...'`, `TIME '...'`, `DATE(...)`,
    or a `CAST` to `DATE`, `DATETIME` or `TIME`, with or without
    parentheses around it. MySQL
    turns the date into the number its digits spell (`DATE '2026-01-01' +
    1` is 20260102, and `DATE '2026-02-01' - DATE '2026-01-31'` is 70); the
    copy answers the date `2026-01-02`, one day, or an interval. The date
    may sit inside something that is added to as a whole: `GREATEST(DATE
    '...', d) + 1`, `(SELECT DATE(ts) FROM t) + 1`, `CASE WHEN a THEN
    DATE(ts) END + 1`, `MAX(DATE(ts)) OVER () - 1`. So a `+` or `-` next to
    any pair of parentheses or any `CASE ... END` that holds such a date
    keeps the statement on MySQL too, and so does `AVG` over one (`AVG` of
    a date or a time is a number on MySQL, 100000.0000 for ten o'clock,
    and a date and time or a time on the copy). That
    rule does not know what the group returns, so it also keeps back
    statements both sides would answer alike, such as `SUM(IF(d >= DATE
    '...', amount, 0)) - 1` or `YEAR(DATE '...') + 1`. A `+` or `-`
    elsewhere in the statement does not count (`WHERE d >= DATE
    '2026-01-01' AND qty + 1 > 2` goes to the copy), and a date plus or
    minus `INTERVAL` is not kept back. The same arithmetic on a column is
    not in the statement's text: the copy declines it from the column's
    type, see "A statement that does arithmetic on a date column" below;
  - `|`, `&`, `>>` and the functions `BIT_COUNT`, `BIT_AND`, `BIT_OR` and
    `BIT_XOR`. MySQL and MariaDB compute them over 64 unsigned bits and the
    copy over signed numbers: `-1 | 0` is 18446744073709551615 on MySQL and
    `-1` on the copy, `-8 >> 1` is 9223372036854775804 and `-4`,
    `BIT_COUNT(-1)` is 64 and 32, and `WHERE n | 0 > 0` keeps other rows.
    Over no rows `BIT_AND` is 18446744073709551615 and `BIT_OR` and
    `BIT_XOR` are 0 on MySQL, and all three are `NULL` on the copy. On
    numbers that are not negative both sides agree, and the text does not
    say what a column holds, so every statement with one of them stays on
    MySQL. `<<` is not kept back: where it would differ (a negative
    number, a result past 31 bits) the copy refuses the statement and
    MySQL answers;
  - `CAST(... AS DATETIME)` and `CAST(... AS TIME)`, with or without a
    precision. A value with more decimals of a second than the type keeps
    is rounded by MySQL, cut by MariaDB and kept whole by the copy:
    `CAST('2026-01-01 10:00:00.6' AS DATETIME)` is `10:00:01` on MySQL 8.4,
    `10:00:00` on MariaDB 11.4 and `10:00:00.6` on the copy, and a
    `DATETIME(6)` column under the same cast likewise. `CAST(... AS DATE)`
    is the same day on both and is not kept back, and neither is an alias
    written `AS time`;
  - a string written as a date with a two-digit year: two digits, `-` or
    `/` or a space, one or two digits, the same again, a digit
    (`'26-01-15'`, `'26/1/5'`, `'26-01-15 10:00:00'`). MySQL and MariaDB read the year as 2026 (00 to
    69 are 2000 to 2069, 70 to 99 are 1970 to 1999) and the copy as the
    year 26: `DATE '26-01-15'` is `2026-01-15` on MySQL and `0026-01-15` on
    the copy, and `WHERE created_on = '26-01-15'` finds the row on one and
    nothing on the other. Whether the string is used as a date is not
    read: any string written that way keeps the statement on MySQL, and so
    does one bound to a prepared statement. A year of four digits is not
    kept back;
  - `DAYOFWEEK`, `WEEKDAY`, `MICROSECOND` and `EXTRACT(MICROSECOND ...)`.
    The copy numbers the days of the week another way (`DAYOFWEEK` of a
    Thursday is 5 on MySQL and 4 on the copy, `WEEKDAY` of it 3 and 4), and
    its microseconds hold the seconds too (`MICROSECOND` of `10:20:30` is 0
    on MySQL and 30000000 on the copy);
  - `CURRENT_USER` written without parentheses, and `CURRENT_ROLE` with or
    without them: the user and the role on MySQL and MariaDB
    (`root@localhost`; `NONE` on MySQL and `NULL` on MariaDB for the role),
    the copy's own (`duckdb`) there. With parentheses `CURRENT_USER()`,
    `USER()` and the others were kept on MySQL already, and so were `NOW()`
    and every other clock function, written either way, so the copy's
    clock and time zone never answer for the source's;
  - the name of a type on the copy right before a string, with a space, a
    comment or nothing between them: `text 'Label'`, `json'1'`, `datetime
    '2026-01-01'`, `uuid '...'`, `bool '1'`. MySQL and MariaDB read the
    column, or the alias, called `text`, shown under the name `Label`; the
    copy reads the constant `'Label'` of type `text`, and both answer:
    `SELECT text 'Label' FROM (SELECT 'body' AS text) t` is `body` on MySQL
    and `Label` on the copy. The words are every type name the copy's
    engine has (a test asks the engine for the list, so a new type cannot
    be missed). `DATE '...'`, `TIME '...'`, `TIMESTAMP '...'` and `INTERVAL
    '...'` are not kept back: MySQL reads those as the copy does, also over
    a table with a column called `date`. Write the alias with `AS` to have
    the copy answer;
  - a word the copy keeps for itself and MySQL takes for a name, written
    as a name without quotes: `at`, `end`, `offset`, `full`, `any`, `some`,
    `cast`, `do`, `only`, `array`, `semi`, `anti`, `isnull`, `notnull`,
    `pivot` and about thirty rarer ones (44 in all; `window` and `lateral`
    among them are a name on MariaDB only). The copy cannot read
    such a name bare. For a column it refuses the statement (`WHERE at >=
    '2026-01-02'` over a column called `at` is a syntax error there), which
    used to cost a failed attempt on the copy before MySQL answered, on
    every such statement. In two places it does not refuse, it answers
    something else. `FROM a full JOIN b USING (id)` is the table `a` under
    the alias `full`, joined, on MySQL (the rows both tables hold) and a
    `FULL OUTER JOIN` on the copy (every row of both); the same for `semi`,
    `anti`, `asof` and `positional`. And `SELECT v isnull FROM t` is `v`
    under the alias `isnull` on MySQL and the test `v IS NULL` on the copy.
    All of these stay on MySQL now. The copy still answers when the name is
    quoted (`` `at` ``), comes after a name and a dot (`ev.at`; after a
    number the dot is a decimal point, and `SELECT 1. isnull` stays on
    MySQL: `1` there, `false` on the copy), or is the alias of a
    column right after `AS` (`SELECT made AS at`), and where the word is
    the keyword on MySQL too: before a parenthesis (`CAST(`, `= ANY (`),
    the `END` of a `CASE`, `OFFSET` before a number, `ROWS ONLY`, and
    `WINDOW w AS (...)`. One statement the copy might have answered stays
    on MySQL for it: `AT TIME ZONE`. A column named with a word both sides
    reserve (`order`, `group`, `left`, `desc`) is not part of this: MySQL
    only takes it quoted.

  The
  copy itself compares text close to the way MySQL's default collation
  does in one respect only: **case**. `'Paid'` and `'paid'` are equal in
  `WHERE`, `GROUP BY`, `SELECT DISTINCT`, `IN` and `ORDER BY`, and NULLs
  sort first on an ascending `ORDER BY` and last on a descending one
  (DuckDB's built-in `default_collation = 'nocase'` and
  `default_null_order`, fixed in the copy's locked session). **Accents are
  not folded**: `'café'` and `'cafe'` are two values on the copy and one on
  MySQL. A column MySQL declares under a `_bin` collation (`utf8mb4_bin`,
  `utf8mb4_0900_bin`, `latin1_bin`, ...), by its own definition or by its
  table's default, is compared byte by byte on the copy as well: the copy
  reads each column's collation from the `CREATE TABLE` stored with the
  snapshot.

  This is a choice, made for speed (#2532): before it the copy used ICU's
  accent-insensitive collation (`nocase.icu_noaccent`), which matched
  MySQL on 56 of 57 measured pairs of strings but cost 1.6 to 1.8 times
  what no collation costs on the text-grouping query it was measured on,
  and up to ten times on an equality filter over a column where every
  value is different. `nocase` cost 1.1 to 1.4 times on the same query.
  Statements over numbers and dates were never affected.

  **Under Engine Routing these differences go to MySQL** (#2533). On the
  MySQL port with routing on, the copy answers a statement that compares
  text only where its answer is MySQL's, and MySQL answers the rest. These
  go to MySQL, each counted as `copy_columns_differ`:
  - a string in the statement with a character beyond plain ASCII (an
    accent, `ß`, a full-width letter) or a trailing space;
  - a column the statement names under a collation the copy never compares
    as MySQL does: one that tells case apart (`_cs`), one with a language's
    rules (`utf8mb4_tr_0900_ai_ci`, `utf8mb4_danish_ci`,
    `utf8mb4_spanish2_ci`, `latin1_german2_ci`, ...: Turkish `I` is not
    `i`, Danish `aa` is a letter of its own), and one that is not known;
  - an `ENUM` or `SET` column in an `ORDER BY`;
  - a string put in order (`name > 'a_b'`, `ORDER BY COALESCE(name,
    '~')`, the select item an `ORDER BY` number or alias points at, or any
    string at all when a `UNION`, `INTERSECT` or `EXCEPT` sorts its result) that holds anything but letters, digits and inner spaces,
    unless what it is compared with is a date or number column;
  - `GREATEST`, `LEAST` or a row comparison (`(name, id) > ('bob', 2)`)
    over text: the copy compares those by bytes, case included;
  - a table whose column types the copy does not know;
  - a text column the statement names (or a `SELECT *` brings in) whose
    values, read on the copy right
    before the statement runs (fresh-mode changes included), hold a
    character beyond printable ASCII or a trailing space; or, when the
    statement puts that column in order (`ORDER BY`, `MIN`, `MAX`, `<`,
    `>`, `BETWEEN`, a window's or an aggregate's `ORDER BY`), anything but
    letters, digits and inner spaces. MySQL sorts signs (`_`, `-`, `@`,
    `.`) by weights of its own, and not the same ones in every collation.
    Under a collation that ignores trailing spaces (every one but the `0900`
    ones on MySQL, every one but the `_nopad_` ones on MariaDB, its default
    included), a column the statement passes through a call that can cut it
    (`LEFT`, `SUBSTRING`, `REPLACE`, a `CAST`, ...) is held to no space at
    all: `LEFT('Jo Ann', 3)` is `'Jo '`, which MySQL compares as `'Jo'`.
    A UTF-8 `_bin` column (`utf8mb4_bin`, ...) is held only to no control
    character and no trailing space: it compares code points on both sides.
    Another character set's `_bin` (`latin1_bin`) is held to printable
    ASCII, since its byte order is not Unicode's past it.

  Equality and grouping on printable ASCII, and order on letters, digits
  and inner spaces, were measured to agree with the copy on every pair of
  389 strings under `utf8mb4_0900_ai_ci`, `utf8mb4_0900_as_ci`,
  `utf8mb4_general_ci`, `utf8mb4_unicode_ci`, `utf8mb4_unicode_520_ci`,
  `utf8mb3_general_ci`, `utf8mb3_unicode_ci`, `latin1_swedish_ci`,
  `latin1_general_ci` and `ascii_general_ci` (MySQL 8.0). Also trusted:
  the `utf8mb3` and `utf8` spellings of those (the same rules over fewer
  characters) and MariaDB's default, `utf8mb4_uca1400_ai_ci`, which its
  integration tests compare. Any other collation is treated as one with a
  language's rules. A column a statement
  only shows counts as named: a table of names with accents sends every
  routed statement that names the name column to MySQL. The check reads
  every value of each such column on every statement, about 0.1 to 0.3
  seconds per column of ten million rows, more than a light report takes
  on its own. Without routing (the SQL card, the port with routing off, a
  DuckDB of your own) nothing changes, and the differences below are the
  copy's answer.

  What differs from MySQL's `utf8mb4_0900_ai_ci` where the copy answers
  without routing:
  - **Texts MySQL holds equal and the copy does not (the common case).**
    Of 57 pairs of strings measured against MySQL 8.4, the copy differs on
    36, and on every one MySQL holds the two equal and the copy does not.
    What that does depends on the statement, and it goes both ways:
    - an equality (`=`, `IN`, a join on equal values) matches **fewer**
      rows on the copy: `WHERE name = 'cafe'` misses `'café'`;
    - anything built on NOT being equal matches **more**: `<>`, `NOT IN`,
      `NOT EXISTS` and `LEFT JOIN ... IS NULL` keep `'café'` when asked to
      drop `'cafe'`, so an exclusion report ("customers with no order")
      can list rows MySQL does not;
    - `SELECT DISTINCT` and `GROUP BY` return **more** rows, each with a
      smaller count: `'café'`, `'cafe'` and `'Cafe'` are two groups here and
      one on MySQL;
    - a range on text (`> 'y'`, `BETWEEN`) can take accented words MySQL
      leaves out, because they sort after `z` (below), and `ORDER BY ...
      LIMIT`, `MIN` and `MAX` can pick other rows.

    The pairs:
    - accents and other marks: `'café' = 'cafe'`, `'Ñ' = 'N'`, `'ü' = 'u'`
      are true on MySQL and false here;
    - `'ß' = 'ss'`, ligatures (`'æ' = 'ae'`, `'œ' = 'oe'`), letters with a
      stroke (`'ø' = 'o'`, `'đ' = 'd'`);
    - full-width letters against the plain ones (`'Ａ' = 'A'`), and kana
      (hiragana against katakana, small against normal);
    - a letter written in two parts against the same letter in one: `e`
      followed by a combining acute accent against `é`, and the same for
      `ñ`, `Å` or a Hangul syllable written as its two jamo. Text that
      arrives decomposed (macOS file names often do) does not match its
      composed form on the copy;
    - enclosed and mathematical letters, symbols against their spelling
      (`'℃' = '°C'`, `'№' = 'No'`).

    If a report has to treat these as equal, normalize them in the query
    (`strip_accents(lower(x))`, `nfc_normalize(x)`), or send it to MySQL.
  - **Texts the copy holds equal and MySQL does not: one known rule.** A
    case pair Unicode added after version 9, which MySQL's `0900`
    collations do not know and so weigh apart, folds to one on the copy:
    a Georgian Mtavruli capital (U+1CA0) is equal to the ordinary Georgian
    letter (U+10E0) here and not on MySQL. An equality on such text matches
    MORE rows here. The rule covers every case pair added after Unicode 9;
    only the Georgian one was measured, and how many there are was not
    counted. Of the eight families measured one pair each where the
    previous collation held texts equal that MySQL keeps apart (an `l` with
    a middle dot, Thai and Lao vowel order, combining marks newer than
    Unicode 9, ...), this is the only one left.
  - **`ORDER BY` differs on text.** Punctuation sorts by its code point
    (MySQL puts it before the digits), accented letters, `ß`, `æ`, `ø` and
    full-width letters sort after `z`, and `é` after `f`. `MIN`, `MAX`
    and `<` on such text follow the same order.
  - **`_cs` columns.** A column MySQL declares `_cs`
    (`utf8mb4_0900_as_cs`) is case-insensitive on the copy. Bytes would
    compare it right and sort it wrong: `_cs` puts `a` before `B`, bytes
    do not.
  - **Trailing spaces.** A column under a PAD SPACE collation ignores
    trailing spaces on the source, so `'bob ' = 'bob'` there and not here.
    On MySQL that is every collation older than the `0900` ones
    (`utf8mb4_general_ci`, `utf8mb4_unicode_ci`, `utf8mb4_bin`,
    `latin1_*`); the default, `utf8mb4_0900_ai_ci`, does not pad. On
    MariaDB it includes the default collation (`utf8mb4_uca1400_ai_ci` on
    11.4), so on a MariaDB source every text column that was not declared
    with a `nopad` collation differs this way.
  - **`ENUM` and `SET` in `ORDER BY`.** MySQL and MariaDB sort them by the
    position of the value in the column's definition (`enum('z','a')`
    gives `z`, `a`); the copy sorts the text (`a`, `z`).
  - **MySQL against MariaDB.** The 57 pairs were measured on MySQL 8.4
    and again on MariaDB 11.4 under its default collation. The two agree
    on each of them except the two that differ by a trailing space (the
    point above), so on a MariaDB source the copy differs on 38 of the 57
    where it differs on 36 on a MySQL source. A Hangul syllable written as
    its two jamo is equal to the one-character syllable on MySQL and
    different on MariaDB 11.4 and on the copy.
  - **`_bin` outside UTF-8.** A `_bin` column in a multi-byte character
    set other than UTF-8 sorts by that character set's bytes on MySQL and
    by Unicode code point here. Equality is the same.
  - **A collation changed since the last full snapshot.** A column's
    collation is the one it had then: a refresh carries the table
    definition forward, so an `ALTER` that changes a collation is seen at
    the next full snapshot.
  - **A table with no definition to go by.** A table whose snapshot file
    carries no `CREATE TABLE`, or one that cannot be read, has no
    collations to go by, so all its text columns fold case, `_bin` ones
    included, and its decimal columns read as text. That is a MySQL or
    MariaDB table whose snapshot was written by a version before 0.5, and
    a file whose footer could not be read at that moment. (A table of a
    PostgreSQL source is read from the shape its snapshot records: its
    text compares with regard to case and its numbers are numbers.) The router's log says so once per table (`this
    table's snapshot file carries no CREATE TABLE`), naming the first ten
    at warning level and the rest in the debug log, and counts the files
    it could not read; a new full snapshot of a MySQL or MariaDB source
    records the definition, and an unreadable file is tried again within
    minutes.
  - **`AVG` and `/` return a double** on the copy (on the port without
    routing and in the console; under Engine Routing an `AVG` of a
    whole-number or `DECIMAL` column is the copy's exact average since #2920
    and #3388, and a `/`
    of whole numbers and `DECIMAL`s the copy's exact division since #3384,
    and the rest stay on MySQL), where MySQL returns a
    `DECIMAL` with four decimals more than the operand has (for `DECIMAL`
    and integer operands; a `DOUBLE` operand gives a double on both):
    `AVG(amount)` over a `DECIMAL(12,2)` is `1.8` on the copy and
    `1.800000` on MySQL, `ROUND(AVG(points), 1)` is `0` and `0.0` (Engine
    Routing keeps that one on MySQL since #2641),
    `qty / 3` is `1.3333333333333333` and `1.3333`. The same value in a
    different text and under a different column type, exact to about 15
    significant digits on the copy. It stays this way because nothing is
    rewritten for the copy and a double carries no scale to print by.
    Division and modulo by zero are `NULL` on both.
  - **`LENGTH` and `OCTET_LENGTH` count characters** on the copy (on the
    port without routing and in the console), where MySQL counts the bytes
    of the text in the column's character set: `LENGTH('é')` is `1` there
    and `2` on MySQL, and `OCTET_LENGTH` of a text is an error there. Under
    Engine Routing (#2918) the port sends both as the copy's `strlen`, which
    counts bytes, and the copy answers them, `BIT_LENGTH`, `CHAR_LENGTH` and
    `CHARACTER_LENGTH` only when each call's one argument is a `CHAR`,
    `VARCHAR` or `TEXT` column in `utf8mb4`, `utf8mb3` or `ascii`, whose
    bytes are the copy's. Then the numbers are MySQL's, four-byte characters
    and combining accents included, and a `CHAR` counts without its trailing
    spaces on both (`PAD_CHAR_TO_FULL_LENGTH` keeps the session on MySQL).
    Everything else stays on MySQL, counted as `copy_columns_differ`: a
    `latin1` column (`é` is one byte there and two on the copy), a binary,
    `JSON`, `ENUM` or `SET` column, a number or a date, an expression, a
    string or a placeholder, a call after `GROUP BY`, `HAVING` or `ORDER BY`,
    and a statement with a subquery or a `WITH`.
  - **`CASE` and `IF` over a `DECIMAL` and an integer.** A `DECIMAL`
    prints as on MySQL, with its scale and trailing zeros
    (`ROUND(SUM(amount), 2)` is `117329550.00` on both), with one
    exception: a `CASE` or `IF` that mixes a `DECIMAL` branch and an
    integer branch prints the integer rows as `4.00` on the copy and as
    `4` on MySQL 8.4, which declares the column with two decimals and does
    not pad them. MariaDB 11.4 prints `4.00`, as the copy does.
  - **A `DATE` plus or minus `INTERVAL`, selected.** `created_on + INTERVAL
    1 DAY` over a `DATE` column is the date `2026-01-02` on MySQL and the
    date and time `2026-01-02 00:00:00` on the copy, and so is
    `DATE_ADD(created_on, INTERVAL 1 DAY)`. The same day: inside a `WHERE`
    it compares the same on both, and a client that reads the value as a
    date and time gets the same one. It is not kept on MySQL: a date plus
    an interval is how most reports write a range, and keeping it back
    would keep them all off the copy.
  - **A `DATETIME` or a `TIMESTAMP` column turned into text.**
    `CAST(dt AS CHAR)` is `2026-01-01 10:00:00` on
    MySQL and `2026-01-01 10:00:00+00` on the copy, which holds the column
    as a moment with a zone (`CONCAT(dt, '')` is too, but `CONCAT` is kept
    on MySQL for its NULLs, #2633). A `DATE` column gives the same text on both,
    and `LEFT` and `SUBSTRING` over a date are refused by
    the copy, so MySQL answers those.
  - **A `DATETIME(6)` or `TIMESTAMP(6)` value, selected.** MySQL prints
    every decimal the column declares (`10:00:00.600000`) and the copy
    drops the trailing zeros (`10:00:00.6`). The same moment.
  - **A two-digit year the text does not show.** A string with a two-digit
    year keeps a statement on MySQL when it is written in the statement or
    bound to it. One that comes out of a column or of an expression
    (`CONCAT('26', '-01-15')`) is read as the year 26 by the copy.

  If a workload depends on one of these, keep the copy for the reads where
  they do not matter, or leave routing off.
- **`SELECT *` is the copy's only where it returns MySQL's columns.** The
  copy lists a table's columns in the order its `CREATE TABLE` declares
  them. Three kinds of table do not have MySQL's columns on the copy: a
  table whose snapshot carries no `CREATE TABLE` (so every table of a
  PostgreSQL source), a table with a generated column, and a table with an
  invisible column. Over such a table the copy declines, and MySQL answers
  (`mysql` / `copy_columns_differ` in the counter, apart from the copy's
  faults under `copy_refused`):
  - **a star that expands that table**: `SELECT *` or `t.*` over it, in the
    statement or in a subquery or derived table of it. A star over ANOTHER
    table of the same statement does not count (`SELECT l.*, g.id FROM lines
    l JOIN gen g ...` is the copy's when `lines` has MySQL's columns), nor
    does a star directly under `EXISTS (...)`, nor a star over a derived
    table whose own columns are named (`SELECT * FROM (SELECT id, a FROM gen)
    x`). `count(*)` is not a star. Where the port cannot tell which table a
    star expands, every table the statement reads counts;
  - **a `NATURAL JOIN` anywhere in a statement that reads that table**, with
    or without a star: it pairs on every column the tables share by name, so
    over other columns it returns other ROWS. Write the join with `ON` or
    `USING` to keep it on the copy.

  Whatever the tables, an unqualified star over a join written with `USING`
  or `NATURAL` is MySQL's: MySQL puts the join's columns first and the copy
  does not (`t.*` over such a join is the same on both). The same statement
  with its columns named can still go to the copy. The order is the one the
  table had at its last full snapshot: a column moved or added since by an
  `ALTER` is seen at the next one, and until then a statement with a star
  over that table can return the columns as they were declared at that
  snapshot.
- **A statement that does arithmetic on a date column is MySQL's, and so
  is one that names a `TIME` or a `YEAR` column.** The copy holds a `DATE`,
  a `DATETIME` and a `TIMESTAMP` as what they are, where MySQL and MariaDB
  turn one into the number its digits spell wherever a number is asked for.
  Both answer, with no error: `created_on + 1` over a `DATE` column is the
  number 20260102 on MySQL and the date `2026-01-02` on the copy;
  `MAX(created_on) - MIN(created_on)` is the difference of two such numbers
  (102 from January 1 to February 3) and a count of days (33); `AVG` of a
  date column is a number on MySQL and a date and time on the copy. The
  statement's text does not say that `created_on` is a date, so the copy
  reads each table's column types from the `CREATE TABLE` stored with its
  snapshot, and under Engine Routing it declines and MySQL answers
  (`copy_columns_differ`):
  - **a statement where the name of a `DATE`, `DATETIME` or `TIMESTAMP`
    column of a table it reads stands next to a `+` or a `-`, or under
    `AVG`** (or MariaDB's `MEDIAN`), directly or inside something that is
    added to as a whole: `created_on + 1`, `1 + o.created_on`,
    `(created_on) - 1`, `GREATEST(created_on, d2) + 1`,
    `LAST_DAY(created_on) + 1`, `MAX(created_on) - MIN(created_on)`, `CASE
    WHEN a THEN created_on END + 1`, `AVG(created_on)`, with the name quoted
    or not and with or without the table's name in front. A `+` or `-` that
    `INTERVAL` follows does not count, nor one elsewhere in the statement:
    `SELECT amount + tax FROM orders WHERE created_on >= '2026-01-01'` is
    the copy's. Neither does one around a call that is a number on both
    sides whatever it is given: `YEAR`, `MONTH`, `DAY`, `DAYOFMONTH`,
    `DAYOFYEAR`, `QUARTER`, `HOUR`, `MINUTE`, `SECOND`, `EXTRACT`, `COUNT`
    and `SUM` (each measured equal on MySQL 8.4 and MariaDB 11.4; the copy
    refuses `SUM` of a date). So `YEAR(created_on) * 100 +
    MONTH(created_on)`, `COUNT(*) - COUNT(paid_at)` and `SUM(CASE WHEN
    created_on >= ... THEN amount END) - SUM(amount)` reach the copy. Any
    other call counts, so `IFNULL(created_on, d2) + 1` stays on MySQL, and
    so does one both sides would answer alike. `*`, `/`, `%`, `ABS`, `ROUND`
    and a comparison with a number are not part of it: the copy refuses
    those over a date, and MySQL answers;
  - **a statement with a subquery, a derived table or a `WITH` that holds
    a `+` or a `-`, or an `AVG`, anywhere**, when it names such a column or
    has a star (`SELECT *`, `t.*`, `TABLE t`) that could bring one in. An
    alias of the date used from outside its subquery (`SELECT d + 1 FROM
    (SELECT created_on AS d FROM orders) x`, `SELECT AVG(d) FROM (...) x`)
    and a column list over a star (`WITH q(a, b, c) AS (SELECT * FROM
    orders) SELECT b - 1 FROM q`: 20260100 on MySQL, 2025-12-31 on the copy)
    are a date under a name the text cannot follow. Three kinds of `+` and
    `-` do not count here: one that `INTERVAL` follows, the sign of a number
    (`amount > -1`, `BETWEEN -5 AND 5`, `1e-5`), and one between two things
    that are numbers whatever the names in them mean (a number, or a call of
    one of the functions above: `SUM(a) - SUM(b)`, `YEAR(x) + 1`). `amount -
    tax` counts: either name could be the date;
  - **a statement that names such a column and has a counted `+` or `-` at
    or after its first `GROUP BY`, `HAVING` or `ORDER BY`**: MySQL takes a
    select-list alias for its expression there (`SELECT d1 AS x, d2 AS y
    ... HAVING x - y > 5`). `ORDER BY total - 1` stays on MySQL for that
    reason, whatever `total` is;
  - **a statement that names a `TIME` or a `YEAR` column of a table it
    reads**, anywhere. The copy holds a `TIME` as text, so `tm >=
    '9:00:00'` compares letters there and finds nothing where MySQL finds
    every row after nine, and a `YEAR` as a plain number, so `yr = 26` is
    not the year 2026 there. On a table with such a column that is most of
    what an ORM sends. A star over such a table (`SELECT *`, `t.*`, `TABLE
    t`) stays on MySQL as well: it reaches the column without its name, so
    `SELECT * FROM v ORDER BY 2` sorts the times as text on the copy (two
    negative times in the other order, `100:00:00` before `99:00:00`), and
    a column list over the star (`(SELECT * FROM v) q(a, b)`) gives the
    column another name to compare by;
  - **any statement that reads a table with a date, time or year column
    whose name is not made of letters, digits, `_` and `$` alone** (a
    space, a dot), and a statement that is not valid UTF-8; a column of a
    type DBTrail does not know is treated as a date could be.

  The names are looked for as whole words, the way MySQL compares the names
  of columns: the same letters up to case, in any script, with accents kept
  (`AÑO` is the column `año`, `ano` is not). So another table's column of
  the same name, an alias or a function called that (a `YEAR` column named
  `year` keeps every statement that calls `YEAR()` over its table on MySQL)
  keeps the statement back too, and a name outside ASCII that is not such a
  column (an alias `número`) keeps nothing back. A prepared statement is read by its
  template, so `created_on + ?` stays on MySQL whatever is bound. To count
  the days between two dates write `DATEDIFF`, which MySQL always answers.
  On the port without routing, and in the browser, the copy answers these
  as it always did, with its own values.
- **A statement that names a generated column is MySQL's.** A snapshot
  holds no generated column (`STORED` or `VIRTUAL`, invisible or not), so
  the copy does not have it. A statement that names one does not always
  fail on the copy: the name is taken by whatever else answers to it there,
  and the copy returns other rows with no error. Measured on the copy with
  `gen(id, twice GENERATED ALWAYS AS (id * 2), a)` and `g2(id, twice, b)`:
  `SELECT o.id, (SELECT twice FROM gen g WHERE g.id = o.id) FROM g2 o`
  returns `g2.twice` for every row; `SELECT a AS twice FROM gen WHERE twice
  = 2` filters on the alias; `SELECT twice FROM gen AS twice` returns the
  whole row as one value; and a generated column named `user` or
  `current_date` is answered by the function of that name. One table is
  enough for the last three. So, under Engine Routing, the copy declines and
  MySQL answers (`copy_columns_differ`):
  - **a statement whose text holds the name of a generated column of a
    table it reads**, anywhere: in the select list, `WHERE`, `ORDER BY`,
    `GROUP BY`, `HAVING`, a window, `USING`, a subquery, with or without
    the table's name in front. The text is searched, not parsed, so the name
    inside a longer word, a string or a comment keeps the statement on MySQL
    too (a table with a generated column called `a` sends nearly every
    statement over it to MySQL). A statement over the same table that does
    not hold the name is the copy's, alone or joined to other tables;
  - **a statement with any character outside ASCII that reads a table with
    a generated column**, in a name, a string or a comment: which accented
    or look-alike letters a server takes for an ASCII one when it compares
    names depends on the server, so such a statement is not searched;
  - **any statement that reads a table whose missing columns are not known
    by name**: a table whose snapshot carries no `CREATE TABLE` (a full
    snapshot taken before v0.5.0, every refresh that builds on one, since a
    refresh keeps the definition of the snapshot it started from, and a file
    whose footer could not be read at that moment), a
    file that does not hold exactly the columns its `CREATE TABLE` lists, a
    column whose definition could not be read (a name holding a backtick),
    and a generated column whose name is not plain ASCII letters, digits,
    `_` and `$`. Not known is never read as "nothing is missing". Such a
    table used to be answered by the copy whenever the statement had no
    star: it is MySQL's now, until a new full snapshot records its
    definition. The Connect page counts those statements under "the snapshot
    holds no table definition", and DBTrail's log names each such table
    once (`carries no CREATE TABLE`);
  - a MariaDB table created `WITH SYSTEM VERSIONING` answers to `row_start`
    and `row_end` whether or not it declares them, and the copy holds
    neither: a statement over it that holds one of those names is MySQL's;
  - `_rowid`, the other name MySQL and MariaDB give a key made of one
    integer column, is in no snapshot: a statement that holds it is MySQL's,
    over any table. So is one that holds `my_row_id`, the key MySQL
    generates for a table created without one
    (`sql_generate_invisible_primary_key`), over a table whose snapshot does
    not hold that column: with
    `show_gipk_in_create_table_and_information_schema=OFF` the server lists
    it in no definition;
  - **a statement that reads a table whose name differs from another
    table's only by letter case** (`Gen` and `gen`, on a source with
    `lower_case_table_names=0`): the copy does not tell the two names apart
    and would read one table for both;
  - **a statement with the name of a column of a table it reads right
    before a string**, with a space, a comment or nothing between them:
    `SELECT status 'Label' FROM orders`. MySQL reads the column under the
    alias `Label`; the copy reads a constant of a type called `status`, has
    no such type and refuses. The copy is no longer tried for it, and the
    statement is counted as a decision about the table's columns instead of
    a refusal by the copy. (When the copy does have a type of that name,
    the statement is kept on MySQL from its text: see the list of
    constructs above.)

  An invisible column is not part of this: a snapshot holds it, and both
  sides resolve its name the same way (only `SELECT *` and `NATURAL JOIN`
  differ, above). The port with routing off and the SQL card decline
  nothing: there the copy answers as it always did, and a statement that
  names a generated column either fails (`column not found`) or is answered
  as described here.
- **The thresholds are knobs, not truths.** The optimizer's cost is its
  own estimate; it misleads on cached data and on skewed values (and on
  `LIMIT`, which is why steps 4 and 5 read the statement, not the cost).
  Start with the defaults, read the router's log (every decision is logged
  with its reason at debug; a copy that never answers, a failing EXPLAIN or
  an unreadable snapshot time is a warning, once per connection) and the
  audit trail (a copy-served statement carries `route: copy` and the
  reason), and move the thresholds.
- **The copy has a fixed number of workers.** A heavy read that
  arrives while every worker is busy does not go to MySQL: it waits its turn
  on the copy. See
  [A busy copy](#a-busy-copy-the-read-waits-its-turn) below for the rule and
  its numbers. The limits of the section above are the copy's; MySQL's are
  MySQL's.
- **The port accepts writes under routing only when read-only is turned
  off.** The router is read-only by default. Started with
  `--route-read-only=false`, `INSERT`, `UPDATE`, `DELETE`,
  DDL, `GRANT`: everything that is not a `SELECT` reaches the source, as
  the server's forwarding account: anyone holding a password of the port
  can do on the source what that account is granted. Each forwarded write is
  logged at info level with its leading keyword (never the statement). Two
  settings bound this, and they are meant to be used together: the grants
  of the forwarding account, and `--route-read-only`, so a write is
  refused before it is sent (the next two points).
- <a id="the-forwarding-account"></a>**The forwarding account is the only
  account the port uses, and a server needs one to be routed.** It is a
  second account on the server's source, used only by this port.
  Everything the port does on that server's MySQL (forwarded statements,
  the `EXPLAIN` the decision reads, prepared statements, `USE`) runs as
  that account. The account DBTrail captures with is never opened by
  the port: it reads whatever capture needs, which with `SELECT ON *.*`
  includes the `mysql` schema and the password hashes of every account,
  and a credential handed out to read history must not reach that. So a
  server with no forwarding account is not forwarded for: the
  copy answers it alone, the light reads too, and `SHOW ROUTER STATUS` says
  so (`forwarding_account` is `none`, and `forwarding_account_reason` says
  why; with one it is `forwarding user <name>`). A forwarding
  account saved as the capture account itself, or one that cannot be read,
  counts as none. A server can also be allowed to forward with the capture
  account (`dbtrail server forward-user <server> --capture-account`), which
  the PostgreSQL port does, behind a check that sends only a `SELECT` of the
  copy's own tables
  ([PostgreSQL](postgres.md#forwarding-with-the-capture-account)). This port
  does not do that yet: the answer is saved, a server with it and no
  forwarding account is still not forwarded for, and `SHOW ROUTER STATUS`
  says so. Its grants are the most the port can do there:

  ```sql
  CREATE USER 'report_ro'@'%' IDENTIFIED BY <choose a password>;
  GRANT SELECT ON shop.* TO 'report_ro'@'%';
  ```

  Set it on the server: in the web interface, **Forwarding user** and
  **Forwarding password** on the server's edit form (to remove it, tick
  **Remove the forwarding account** there; a save that does not touch
  these fields leaves the account as it is); in the API, `route_user` and
  `route_password` on `POST` / `PUT /api/servers` (fields left out keep
  what is saved; an empty `route_user` removes it; a password left out
  keeps the saved one; `route_dsn` takes a whole DSN instead, for an
  account reached at another address). The user name cannot contain a
  colon, and it cannot be the account the server captures with: that
  would separate nothing. That check compares user and address as they
  are written (host names without case or a trailing dot, IP addresses by
  value, `localhost`, `127.0.0.1` and `::1` as one); it does not resolve
  names, so the same server written as a name in one place and as an IP
  address in the other is not recognised. A source reached over a unix
  socket cannot carry a forwarding account: statements are forwarded over
  the network.

  It connects to the source's own address and database, and follows the
  source when those are edited. Whether the connection is encrypted is
  not part of the account: the port uses the server's TLS settings, the
  ones capture uses, with either account. An account given as a
  `route_dsn` to another address keeps that address, and the edit form and
  the **Connect a SQL client** panel show it.

  **Saving, changing or removing the forwarding account closes that
  server's open connections on the port**, and so does any other edit
  that changes the address or account the port forwards with, or
  deleting the server. Clients see a lost connection at once, reconnect, and get the
  account in force. An edit that changes neither closes nothing.

  A statement that was running on the source when its connection was
  closed does not stop there by itself: the source only notices a closed
  connection when the statement next touches the network, so a long
  statement would run to its end as the previous account, and a write
  would complete. The port therefore ends them: right after the edit it
  opens one short-lived connection with the PREVIOUS account and sends
  `KILL` for the source thread of each connection it closed (an account
  may kill its own threads). This takes about a second, runs in the
  background, and never delays or fails the edit. It cannot be done when
  the previous account can no longer log in (its password was changed on
  the source first, or it was dropped or locked) or the source cannot be
  reached: the log then says so at warning level, and a statement that
  was running keeps running as the previous account until it finishes or
  the source notices the closed connection. To be certain in that case,
  look at the source's process list. A transaction that was open is
  rolled back by the source in every case.

  **Test connection** on the server's form logs in with the forwarding
  account too, the saved one or the one being typed, and names it in its
  answer. A console started as `serve` has no port and so no client to
  log in with: there the answer says the login was not tried. If the
  source later turns the port's login away (a changed password, a host
  that is not allowed, a locked account, on MySQL an expired password),
  clients get error 2006 on every statement, and the **Connect a SQL
  client** panel says, under **The router's numbers**, that MySQL refused
  the router's login for that server; the router's log names the account
  and the source's own error. A **Test connection** of that forwarding
  account, on the server's form, tries the login. An expired password on MariaDB is
  different: MariaDB lets the account log in and answers every statement
  with its own error 1820 ("You must SET PASSWORD before executing this
  statement"), which the port passes to the client as it is, so nothing
  is shown on the panel.

  The password is stored in the registry file like the source's and never
  shown again. MySQL and MariaDB sources only. The **Connect a SQL
  client** panel names the user the port runs statements as. If the saved
  value cannot be read (a registry file edited by hand), the port does not
  forward for that server and never falls back to the capture account;
  the form and the panel say so, and other edits of the server still
  save. The server given on the command line (`--source-dsn`) is not
  routed, so it has no such setting.
- **The port is read-only unless you say otherwise.** The router starts
  with `--route-read-only` on. A statement that is not a read is
  refused with MySQL error 1290 and a message that names the flag, and it is
  never sent to the source, not even to be explained or prepared. `SHOW
  WARNINGS` right after shows that refusal. To forward writes, start the
  router with `--route-read-only=false` (or
  `BINTRAIL_CONSOLE_ROUTE_READ_ONLY=0`; `ROUTER_READ_ONLY=0` in the Docker
  stack's `.env`). It matters only with Engine Routing on: with it off,
  nothing is forwarded at all.
  - **Allowed**: `SELECT`, `WITH ... SELECT`, `TABLE`, `VALUES`, `SHOW`,
    `DESCRIBE`, `EXPLAIN` (and `EXPLAIN ANALYZE`, or MariaDB's `ANALYZE`, of a
    read), `USE`, `BEGIN`,
    `START TRANSACTION`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE
    SAVEPOINT`, `SET TRANSACTION`, and a `SET` of session settings and user
    variables (`SET NAMES`, `SET autocommit`, `SET SESSION sql_mode`,
    `SET @x = ...`), which covers what drivers send when they connect.
    Prepared statements (the binary protocol) of those work too.
  - **Refused**: everything else. `INSERT`, `UPDATE`, `DELETE`, `REPLACE`,
    DDL (`CREATE TEMPORARY TABLE` included), `GRANT`, `KILL`, `CALL`, `DO`,
    `HANDLER`, `LOCK TABLES`, `LOAD DATA`, `XA`, text `PREPARE` / `EXECUTE`,
    and any statement the port does not recognise; `SET GLOBAL`, `SET
    PERSIST`, `SET @@global.x`, `SET PASSWORD`, `SET ROLE` and `SET
    gtid_next`; a read that writes or locks (`INTO OUTFILE`, `INTO
    DUMPFILE`, `INTO @variable`, `FOR UPDATE`, `FOR SHARE`, `LOCK IN SHARE
    MODE`, `GET_LOCK`, a sequence's `NEXTVAL`); `WITH ...` in front of a
    `DELETE`, `UPDATE` or `INSERT`; `EXPLAIN ANALYZE` of a write (it runs
    it); a line with more than one statement; and any statement holding
    MySQL's executable comment (`/*!50000 ... */`), since the server runs
    what is inside. A statement with `--` right before a non-ASCII byte is
    refused as well: the server reads that as the start of a comment under
    `latin1` and not under `utf8mb4`, and the port cannot know which. A `SET NAMES` to a character set other than `utf8mb4`,
    `utf8`, `latin1`, `ascii` or `binary` is refused too: under `gbk` or
    `sjis` the port could not tell where a string ends. For the same
    reason a client that asks for such a character set when it connects
    does not get it on a read-only port: its session stays under
    `utf8mb4_0900_ai_ci`, and the log says so.
  - **The session on your MySQL is read-only too.** On a read-only port
    every connection the router opens to the source starts with `SET
    SESSION TRANSACTION READ ONLY`, before anything of the client's. From
    then on MySQL itself refuses a write, with its own error 1792, whatever
    the statement's text was. What would take that back never reaches the
    source, and the port answers it as a MySQL server running with
    `read_only=ON` answers an ordinary account: `SET SESSION TRANSACTION READ
    WRITE`, `SET TRANSACTION READ WRITE` and a `SET` of
    `transaction_read_only` (`tx_read_only`) get OK from the port, with no
    error, and writes stay refused; `START TRANSACTION READ WRITE` gets
    error 1290. So a driver or a pool that switches a connection back from
    read-only (a Java application does it after each read-only transaction)
    works as before. Two things to know: `SELECT
    @@session.transaction_read_only` on the port answers 1 even after such a
    `SET`, because that is what the session on the source is; and those `SET`
    statements are answered only as plain statements, alone or in a list of
    unquoted settings (as a prepared statement, or in a `SET` that also holds
    quoted text, they are refused with error 1290). If the source refuses
    the first statement, the connection to it is not opened, the client
    gets the error rather than a session that is not protected, and the
    router's log says why.
  - **What it cannot see.** The check reads the statement's text. A
    `SELECT` that calls a stored function, or reads a view built on one,
    looks like a read and is forwarded; if the function writes, MySQL
    refuses it (error 1792), because the session is read-only there. A
    read-only transaction still lets a function do what is not a write to
    a table: take a named lock, sleep, or write to the session's own
    temporary tables. The grants of the account the
    port forwards with are what bounds the rest, which is what the
    forwarding account above is for. Refusals are counted as
    `route="refused"`, `reason="read_only"`, and the **Connect a SQL
    client** panel says which mode the port is in.
- **Replication statements never reach your MySQL.** `CHANGE REPLICATION
  SOURCE TO` / `CHANGE MASTER TO`, `CHANGE REPLICATION FILTER`, `START` and
  `STOP REPLICA` / `SLAVE` and `RESET REPLICA` / `SLAVE` are answered by the
  port itself, with MySQL's error 1227 ("you need (at least one of) the
  SUPER or REPLICATION_SLAVE_ADMIN privilege(s)"), on every connection and
  whether the port is read-only or not. Before, with `--route-read-only=false`
  they were forwarded to the source as written, password included. The rule
  is conservative: a statement is refused when its words (`CHANGE MASTER`,
  `CHANGE REPLICATION`, `START` / `STOP` / `RESET` followed by `REPLICA`,
  `SLAVE`, `REPLICATION` or `GROUP_REPLICATION`) appear anywhere in it: after a
  label, inside a compound statement or a `SET STATEMENT ... FOR`, inside an
  executable comment, in any statement of a multi-statement packet, and
  inside a quoted value, read as MySQL builds it (`'CHANGE ' 'MASTER TO ...'`,
  hex and bit literals, UTF-16). So a row's text that holds those words
  (`INSERT ... VALUES ('remember to stop slave first')`) is refused too, with
  an error that says why; send such a statement to your MySQL directly.
  `SHOW REPLICA STATUS` changes nothing and is forwarded as before. With
  `--route-read-only=false` the port also refuses, with error 1235, what it
  cannot read: a `PREPARE ... FROM @variable` or from an expression, MariaDB's
  `EXECUTE IMMEDIATE` of anything but a literal, and MariaDB's compound
  statements (`BEGIN NOT ATOMIC`, `IF`, `CASE`, `LOOP`, `REPEAT`, `WHILE`,
  `FOR`). With the read-only screen on, every `PREPARE`, `EXECUTE` and
  compound statement is refused already (1290).
  **This screen reads text; it is not the guard.** A stored routine that
  runs a replication statement, or SQL built in pieces it cannot follow, is
  outside what any text screen sees. The guard is the forwarding account:
  give it no `REPLICATION_SLAVE_ADMIN`, no `SUPER` and no `ALL PRIVILEGES`.
  The web interface reads what that account holds, as `SHOW GRANTS` says
  (`GET /api/servers/{id}/route-grants`, where `SUPER` and
  `REPLICATION_SLAVE_ADMIN` are listed under `other`).
- **The web console's login on the port** (replication statements). With
  `--console-url` (`BINTRAIL_ROUTER_CONSOLE_URL`) set, the router takes one
  more login: the web console's own username and password. It checks the
  password with the web interface's login (`POST /api/auth/login`), keeps the
  session it opens for as long as the MySQL connection lives, and keeps no
  password. That login works **over TLS only**, through
  `caching_sha2_password`; the port always offers TLS, and `mysql` uses it by
  default; give a driver its TLS option, and have every client check the
  port's certificate (see "TLS on the port": `bintrail-console port cert` and
  `--ssl-mode=VERIFY_CA`): without that check, whoever sits in the middle
  could read the console's password. Without TLS it gets the same error 1045
  as a wrong password (the router's log says it was refused for not using TLS),
  so the answer does not tell the console's username apart.
  Checked with `mysql` 8.0 and 8.4, `mariadb` 10.11 and 11.4, PyMySQL,
  mysql-connector-python and the Go driver. The connection is bound to no
  server and answers replication statements only (`CHANGE REPLICATION
  SOURCE TO`, `CHANGE REPLICATION FILTER`, `SHOW REPLICA STATUS`, `START
  REPLICA` and `STOP REPLICA`, below; `RESET REPLICA` answers error 1235);
  anything else gets 1227.
  Five failed logins from one address within
  a minute block that address for the rest of the minute, on top of the web
  interface's own limit; past 30 failures from every address together, each
  login waits a little longer before it is checked (up to 3 seconds), and is
  never refused for it, so nobody can keep the real admin out from addresses
  of their own. A server cannot be named like the console login, and
  a username that also names a server (a hand-edited file) turns this login
  off, with a line in the router's log. Since the router sends the password
  to the web interface, give an address on the same machine, a private
  network (the Docker stack's) or https. Over plain http to a name (the
  Docker stack's `http://bintrail:8090`) the router tells the web interface
  it is `localhost`: the web interface takes only IP addresses, `localhost`
  and the names it is given (`console-allowed-hosts`), which keeps a web page
  from reaching it under a name of its own (DNS rebinding), and the router is
  not a browser. Over https it sends the address's own name, which the web
  interface must then accept. When the web interface refuses a login before
  it checks the password (a name it does not accept, or no password login
  set up), the client gets the same error 1045 as for a wrong password, and
  the router's log says what the web interface answered. A new Linux
  installation's settings file (`/etc/bintrail/bintrail-console.env`) sets
  `BINTRAIL_ROUTER_CONSOLE_URL=http://127.0.0.1:8090`. A file made by a
  version before 0.163.1 is kept by every upgrade, and an upgrade to a version
  after 0.163.1 adds that line to it, and says so, unless the file already names the variable in any form (an address of your
  own, empty, which turns it off, or commented out) or the option file sets
  it; and only while the web interface is at `127.0.0.1:8090` over plain
  http. Otherwise it prints a line saying to set the web interface's address
  yourself and run `sudo systemctl restart bintrail-router`.
  **What changes while the MySQL port is turned off:** before, nothing
  listened on the port and no login opened it, the access token included.
  With `--console-url` set, the router listens while the port is off too, and
  takes the web console's login alone, over TLS, for replication statements
  alone. Every other username goes down the same path and gets the same
  error 1045 as a wrong password, after about the same time, so the console's
  username cannot be found by trying names. Without
  `--console-url`, nothing changes: the port is closed while it is off.
- **`SHOW REPLICA STATUS` on the web console's login.** It answers one row
  per MySQL or MariaDB source DBTrail records, with the columns a replica
  answers with, in MySQL's order and with its types, so a tool reads them by
  name or by position:
  - `SHOW REPLICA STATUS` with MySQL 8.0.22+'s names (`Source_*`,
    `Replica_*`), the same 60 columns MySQL 8.0 and 8.4 send;
  - `SHOW SLAVE STATUS` with the old names (`Master_*`, `Slave_*`), as
    MySQL 8.0 answers it;
  - `SHOW SLAVE 'name' STATUS` (MariaDB's syntax) with MariaDB's 54 columns,
    and `SHOW ALL SLAVES STATUS` with its 62, the connection's name first.

  The channel is the server's name in DBTrail, compared ignoring case as
  MySQL compares channels; `Channel_Name` shows it as it is saved. With no
  channel (or `FOR CHANNEL ''`) every source is listed, none when there is
  none; a channel that names none gets MySQL's 3074 (`Replica channel 'x'
  does not exist.`), or MariaDB's 1617 for MariaDB's syntax; a PostgreSQL
  source is never listed, and naming one gets 1235. The router asks the web
  interface (with the login's session) for the sources and what capture is
  doing, and reads each source's saved position from its index itself:
  - `Replica_IO_Running` is `Yes` while capture reads the source,
    `Connecting` while it starts or waits to connect again, `No` when it is
    stopped or gave up; `Replica_SQL_Running` is `Yes` whenever capture is
    not stopped (DBTrail reads and records in one step).
  - `Seconds_Behind_Source` is `NULL` unless capture reads the source; then
    0 when it was caught up within the last minute, else how old the newest
    recorded change is.
  - `Source_Log_File` / `Read_Source_Log_Pos` (and `Exec_Source_Log_Pos`,
    the same) are the saved position, `Retrieved_Gtid_Set` /
    `Executed_Gtid_Set` the saved GTID set in GTID mode, `Auto_Position` 1
    then; `Source_UUID` and `Source_Server_Id` the source's, when the index
    knows them.
  - `Last_IO_Errno` / `Last_IO_Error` (and `Last_Errno` / `Last_Error`) say
    capture's error, a loss of events, or why a part of the row could not
    be read (its index does not answer), as error 1593; one source's
    trouble never fails the whole statement.
  - `Replicate_Do_DB` is the schemas the source records, when only some.
  - The TLS columns come from the source's `ssl_mode`, `ssl_ca`, `ssl_cert`
    and `ssl_key`: `Source_SSL_Allowed` is `Yes` for `required`,
    `verify-ca` and `verify-identity`, `Source_SSL_Verify_Server_Cert` `Yes`
    for `verify-identity`.
  - `Connect_Retry` is 15, the first wait before capture connects again (it
    doubles from there up to 5 minutes); `Source_Retry_Count` 0: capture
    counts no attempts, and gives up after 6 hours of failing.
    There is no relay log, so its columns are empty or 0.

  No column holds a password. On a connection opened with a server's name
  the statement goes to that server's MySQL, as before.
- **`START REPLICA` and `STOP REPLICA` on the web console's login.** They are
  the web interface's Start and Stop buttons, asked of it with the login's
  session: `START` runs the startup checks again and starts capture, `STOP`
  stops it; both record what was asked, so a restart of the web interface
  keeps it. `STOP` keeps everything captured so far, and the next `START`
  picks up from the saved position: the changes made on the source while
  capture was stopped are captured then, none twice, as long as the source
  still keeps the binary logs that hold them. If it purged them meanwhile,
  those changes are lost: the loss is recorded, `SHOW REPLICA STATUS` shows
  it in `Last_IO_Error`, and the server's page in the web interface too. With no channel they
  act on every MySQL and MariaDB source, as MySQL does; `START SLAVE 'name'`,
  `START REPLICA 'name'`, `START ALL SLAVES` and `STOP ALL SLAVES` are read
  as MariaDB writes them. The answers are MySQL's and MariaDB's, word for
  word (measured on MySQL 8.0.46 and 8.4.13 and MariaDB 11.4.14):
  - with no source, `START REPLICA` is error 1200 (`The server is not
    configured as replica; ...`) and `STOP REPLICA` a note 3084; MariaDB's
    syntax gets MariaDB's 1200 (`Misconfigured slave: ...`) and note 1255;
  - a source already running gives note 3083 (`... are already runnning.`,
    MySQL's spelling), or 1254 for MariaDB's syntax; one already stopped note
    3084, or 1255; the `ALL SLAVES` forms give 1937 / 1938 per source they
    start or stop, and nothing for one that already was, as MariaDB does;
  - a channel that names none: 3074 (`Replica channel 'x' does not
    exist.`), or 1617 for MariaDB's syntax.
  - A source whose startup checks fail is not started: error 1593 names the
    first failed check and its fix, and `SHOW WARNINGS` lists every one. With
    several sources, the others are still started, and the error says how many
    failed.
  - `IO_THREAD` or `SQL_THREAD` alone act on capture whole, with a warning:
    DBTrail reads and records in one step.
  - `UNTIL`, and `USER` / `PASSWORD` / `DEFAULT_AUTH` / `PLUGIN_DIR`, get error
    1235; the password is never repeated.
  - A capture that is failing and will retry on its own, or is stalled,
    counts as running (`START` answers 3083 and does not restart it; `STOP`
    and then `START` does). One that gave up counts as stopped: `START`
    starts it again, and `STOP` answers 3084 and still clears the intent to
    capture it, so the web interface does not start it again at its next
    restart.
  - `STOP` on a source that lost events nobody acknowledged acknowledges the
    loss when it stops a capture, as the Stop button does, and says so in a
    note naming the loss: the loss stays recorded and still refuses a
    snapshot update or a reconstruction across it. The router reads the
    record in the source's index before stopping and again after, and says
    the loss was acknowledged only when the record shows it: with no capture
    running to stop, nothing is acknowledged and a warning says the loss
    stands. When the record cannot be read, or the Stop answered an error,
    a warning says the loss may have been acknowledged.
  - MySQL 8.0 also warns (1287) that `START SLAVE` and `STOP SLAVE` are
    deprecated; DBTrail does not, as it does not for `SHOW SLAVE STATUS`.

  Two admin connections on one router starting or stopping the same channel
  take turns. Each source's `START` waits up to two minutes for its checks;
  past that the error says the start may still be happening.
- **`CHANGE REPLICATION SOURCE TO` on the web console's login** (`CHANGE
  MASTER TO`, and MariaDB's `CHANGE MASTER 'name' TO`). A channel is a
  server's name. On a channel that does not exist it adds a server the way
  `server add` and the Connect screen do: the same startup checks, run
  before anything is saved, and the server is saved with its capture
  **stopped**, as MySQL keeps a new channel until `START REPLICA`. It needs
  `SOURCE_HOST`, `SOURCE_USER` and `SOURCE_PASSWORD` (`SOURCE_PORT` is 3306
  when left out); without a channel name the server is named after its
  address. The statement cannot name databases, so the server records the
  ones `SOURCE_USER` can read, as `server add` without `--schemas` does
  ([console.md](console.md)): every one when it has `SELECT` on `*.*`, else
  the ones it reads now, which a `Note` in `SHOW WARNINGS` lists with the
  `server edit --schemas` that adds one created later. A user that reads no
  whole database is refused with 1593 and the `Readable databases` check. On a channel that exists it changes what the statement names and
  keeps the rest, as MySQL does. With no channel it edits the one MySQL or
  MariaDB source, adds one when there is none, and with several answers
  3079 (`Multiple channels exist on the replica. ...`), as MySQL does.
  Channels compare ignoring case, as on MySQL, and are kept in lower case; a
  name with a space at either end or longer than 64 characters gets 3076.
  What each option does:
  - used: `SOURCE_HOST`, `SOURCE_PORT`, `SOURCE_USER`, `SOURCE_PASSWORD`;
    the TLS to the source from `SOURCE_SSL` (1: `required`, 0: `preferred`),
    `SOURCE_SSL_CA` (`verify-ca`), `SOURCE_SSL_VERIFY_SERVER_CERT = 1`
    (`verify-identity`), `SOURCE_SSL_CERT` and `SOURCE_SSL_KEY`. The files
    are paths on the machine the web interface runs on. An option the
    statement leaves out keeps what the server had, as MySQL keeps it.
  - ignored, with one warning each in `SHOW WARNINGS`: `SOURCE_CONNECT_RETRY`,
    `SOURCE_RETRY_COUNT`, `SOURCE_HEARTBEAT_PERIOD`, `SOURCE_DELAY`, the
    compression options, `GET_SOURCE_PUBLIC_KEY`, `PRIVILEGE_CHECKS_USER`,
    `REQUIRE_ROW_FORMAT`, `REQUIRE_TABLE_PRIMARY_KEY_CHECK`,
    `ASSIGN_GTIDS_TO_ANONYMOUS_TRANSACTIONS`, `IGNORE_SERVER_IDS`,
    `SOURCE_AUTO_POSITION = 0`, and MariaDB's `MASTER_USE_GTID = no`,
    `DO_DOMAIN_IDS` and `IGNORE_DOMAIN_IDS`.
  - refused with error 1235, because ignoring them would leave you with
    less than you asked for: `SOURCE_SSL_CAPATH`, `SOURCE_SSL_CRL`,
    `SOURCE_SSL_CRLPATH`, `SOURCE_SSL_CIPHER`, `SOURCE_TLS_VERSION`,
    `SOURCE_TLS_CIPHERSUITES`, `SOURCE_PUBLIC_KEY_PATH`, `SOURCE_BIND`,
    `NETWORK_NAMESPACE`, `SOURCE_CONNECTION_AUTO_FAILOVER = 1` and MariaDB's
    `MASTER_DEMOTE_TO_SLAVE = 1`. Given the empty value (`''`, `0`), which
    asks for nothing, they are taken without a word.
  - a starting point is refused with error 1235: `SOURCE_LOG_FILE`,
    `SOURCE_LOG_POS`, `RELAY_LOG_FILE`, `RELAY_LOG_POS`, `GTID_ONLY = 1` and
    MariaDB's `MASTER_USE_GTID = slave_pos | current_pos`. DBTrail starts
    copying at the moment `START REPLICA` starts its capture, as when a
    server is added in the web console.
  - `SOURCE_AUTO_POSITION = 1`: DBTrail follows GTIDs whenever the source has
    them, and binary log positions when it does not. On a source already
    captured by position it is error 1777, as MySQL answers without GTIDs;
    otherwise a note says which one is read when capture starts.

  The answers MySQL gives (measured on MySQL 8.0.46 and 8.4.13 and MariaDB
  11.4.14): an option given twice keeps its last value; `MASTER_` and
  `SOURCE_` names mixed in one statement are error 1064, as on MySQL 8.4
  (8.0 takes them); an empty host or user is 1210 (`Incorrect arguments to
  SOURCE_HOST`). DBTrail also refuses with 1210 a port that is not a whole
  number from 1 to 65535 and a host or user with a space at either end,
  which MySQL takes. A channel whose capture runs (also while it is
  stalled, has lost its position, or failed and is retrying, since it would
  carry on with the old settings) refuses a change of what it connects
  with: error 3021 (`This operation cannot be performed with a running
  replica io thread; run STOP REPLICA IO_THREAD FOR CHANNEL 'x' first.`), or
  MariaDB's 1198 for its syntax. A statement with only ignored options is
  taken on a running channel too. A source that fails the startup checks is
  not added: error 1593 names the first failed check and its fix, `SHOW
  WARNINGS` lists each, and nothing is saved. The source's password is never
  in the router's log, an error, a warning or `SHOW REPLICA STATUS`.

  The first source added turns the MySQL port on, as it does from the web
  console. Its password is not sent over this connection: a warning says the
  port was turned on, and `sudo dbtrail port new-password` (`./dbtrail port
  new-password` with Docker) makes the one to use.
  `CHANGE REPLICATION FILTER` is taken with one warning per filter: DBTrail
  filters nothing this way (to record some schemas only, set **Schemas** on
  the server's page or `server edit --schemas`). `RESET REPLICA ALL` is error
  1235: remove a source in the web console or with `server remove`, which
  asks first; `RESET REPLICA` too.
- **The port reaches the source over the TLS capture uses.** Its
  connection to a server's MySQL follows that server's `ssl_mode` (and
  `ssl_ca`, `ssl_cert`, `ssl_key`), the same settings capture connects
  with: by default (`preferred`) it is encrypted whenever the source offers
  TLS and falls back to an unencrypted connection only when the source
  offers none, with a warning in the log; with `required`, `verify-ca` or
  `verify-identity` it is encrypted or it fails, and the client gets error
  2006. A `tls=` parameter inside the source DSN (only a DSN written by
  hand has one) wins over `ssl_mode`, as it does for capture, and when
  `ssl_mode` demands encryption the log says once per server that the
  DSN decides instead. `tls=preferred` there means the same as the mode
  `preferred`: encrypted when the source offers TLS, the logged fallback
  when it offers none. A TLS setting that cannot be used (a misspelled
  mode, a CA file that cannot be read) turns routing off for that server,
  and the **Connect a SQL client** panel says so.
- **A lost connection to the source is not hidden.** If the upstream
  connection drops (the source closes an idle connection, a network error,
  a statement past the query deadline that could not be stopped on the
  source, below), every later statement on that client connection
  fails with MySQL error 2006 ("MySQL server has gone away") until the
  client reconnects. The port never reconnects on its own: that would be a
  new session with the transaction rolled back, the `SET`s gone and the
  database reset, while the client believes nothing happened.
- Forwarded statements run under the port's query deadline
  (`QueryTimeout`, 5 minutes by default), the same as a copy statement.
  **A forwarded statement past it is stopped on MySQL and the connection is
  kept**, the way MySQL's own `max_execution_time` does it: the client gets
  error 1317 ("the query ran longer than this port's cap of 300 s on MySQL;
  it was stopped and this connection is still open"), and its session
  (`SET`s, the database, an open transaction) is still there for the next
  statement. The port opens a second connection to the source with the same
  account, checks that it reached the same server as the client's connection
  (host name, port and `server_id`, read when that connection opened) and
  that the source's process list shows this connection running this very
  statement, and sends `KILL QUERY` for it; an account may stop its own
  statements, so one that may only read is enough. When the process list
  shows anything else (the second connection reached another server, behind
  a load balancer or a proxy, or after a failover), nothing is sent; when the
  statement has not stopped 10 seconds after it was told to, and the
  process list still shows it, its connection is ended on the source with
  `KILL`. In both cases the client connection is lost as below (error 2006)
  and the router's log says why, in a line that starts with "a statement
  past the query deadline could not be stopped on the source". A statement
  whose time ran out before it was sent (the plan took it) is not sent, and
  answers the same 1317. A client that leaves mid-statement loses its
  connection as before. Measured on MySQL 8.0: a `KILL QUERY` that arrives
  just after the statement ended does nothing to the connection's next one.
- `SHOW WARNINGS` after a forwarded statement is MySQL's; after a statement
  the copy served it is the copy's. The warning count on a forwarded answer
  is MySQL's too.
- A server with no source DSN (the capture process's own command-line
  source, a server registered without one), or whose copy is unavailable,
  keeps the copy-only behaviour and says so once per connection in the
  router's log.

Servers added in the web interface mid-session are reachable within a few
seconds (the router reads the servers file again when it changes). The port
takes a password of its own, created when the port is turned on in the web
interface: MySQL-protocol auth cannot use the web interface's password
store. The default `127.0.0.1` bind keeps it host-local; do not expose it to
untrusted networks.

**The port does not filter by schema.** Anyone with the port's password (or
the access token, when the router has one) can read
the full history of every schema on every monitored server through it. There is
no `allowed_schemas` here. When you need per-schema filtering, run the standalone
`bintrail shim` (or `bintrail-pg flashback`) instead, with one tenant per
application and an `allowed_schemas` list on each (see
[Isolating tenants with `allowed_schemas`](#isolating-tenants-with-allowed_schemas)).

The web interface shows the port on **Settings → MySQL clients**, in the **Connect a
SQL client** panel: whether the port is on, its address, the user and password
rules, and a ready-to-copy `mysql` line for the server picked in the sidebar.
When the port is off, the panel turns it on.

`_snapshot.*` parity: each server reads the baseline configured on its registry
entry, exactly as the web interface's Time-travel tab does. A server configured
with *both* a local folder and an S3 destination is read folder first and
bucket second on this port too (#2678): the folder holds the newest few
snapshots, so a moment older than those is answered from the bucket. The
bucket is read by the process that serves the port, which needs S3 access of
its own (in the compose stack the `router` service gets the same `AWS_*` and
`BINTRAIL_S3_*` variables as the `bintrail` service). When it cannot read the
bucket the query fails with an error that names the bucket; it is not answered
"no snapshot". A read from the bucket lists the server's prefix once and reads
the table's Parquet file over the network, under the port's query time limit
(5 minutes by default).

#### What the port tells a driver about its session and about the server
MySQL sends two bytes of status with its handshake and with every answer:
whether the session is in autocommit mode, whether it is inside a
transaction, and a few more. Drivers act on them. PyMySQL and mysqlclient
send `SET AUTOCOMMIT` only when the last status says the mode differs from
the one they want; Connector/J with `useLocalTransactionState` skips a
`COMMIT` the flags say is not needed; Connector/J, the C library and the Go
driver read `NO_BACKSLASH_ESCAPES` from them to decide how to escape a
string. The port's flags describe the session the client really has:

- **Under Engine Routing**, the session on the source, as the source last
  reported it, on every answer, whoever produced it. A `SELECT` the copy
  answered, a time-travel statement, a `SHOW WARNINGS` or `USE` the port
  answered itself and a `PING` all say "in a transaction" between `BEGIN`
  and `COMMIT`, and "autocommit off" after `SET autocommit=0`. (One packet
  is a statement behind: the end-of-columns marker in the middle of a result
  forwarded from the source carries the state from before that statement;
  the packet that ends the result carries the state after it.) The flags
  passed on from the source are autocommit, in a transaction, in a read-only
  transaction, `NO_BACKSLASH_ESCAPES`, and four about the statement itself
  (no index used, no good index used, slow query, database dropped). The
  flags that announce something the port does not deliver are never sent:
  more result sets, an open cursor, session-state data.
- **On a connection that is not routed**, autocommit and never in a
  transaction. The copy has no transactions: `SET autocommit=0` is accepted
  as connection chatter and changes nothing, `SELECT @@autocommit` keeps
  answering 1 and the flags keep saying autocommit.
- **A `PING` on a routed connection is answered by the source** once the
  connection has a session there (from its first forwarded statement on).
  Only the source knows whether that session is still alive, and its answer
  carries the state as it is now: after an `INSERT` the source refused with
  autocommit off, an error that carries no flags, the source has opened a
  transaction and the `PING` says so. Before the first forwarded statement
  there is no session on the source; a `PING` then opens none and is
  answered by the port ("autocommit, no transaction", which is what a
  connection that has run nothing holds). A `PING` costs one round trip to
  the source and is bound by the port's statement deadline.
- **Once the connection to the source is lost, every command answers error
  2006** ("MySQL server has gone away"), not only the forwarded ones: the
  time-travel statements, `SHOW WARNINGS`, `USE` and `PING` too. The source
  ended the session (a `KILL`, a restart, an idle timeout), or the port's own
  statement deadline cut a statement it could not stop on the source, and
  the transaction the client was in went with it. An OK from the port could only say "autocommit, no
  transaction", which tells a driver that there is nothing to roll back and
  a connection pool that the connection is healthy. Reconnect to continue;
  on a connection that is not routed nothing changes. A source that never
  let the connection in (unreachable, or the login refused) is a different
  case, because no session existed and nothing was lost: forwarded
  statements and `PING` answer 2006, and the time-travel statements, which
  need no source, keep answering. That helps only a client whose connect
  sequence forwards nothing: under routing every `SET` goes to the source,
  so with the source unreachable a driver that sends a `SET` when it
  connects (PyMySQL with its default settings, Connector/J, mysqlclient)
  gets 2006 and cannot finish connecting to a routed server. What works
  while the source is down: the `mysql` client, a driver that sends no `SET`
  when it connects, or a port started without Engine Routing.
- **The handshake** announces autocommit and no `NO_BACKSLASH_ESCAPES`, as
  MySQL and MariaDB do by default. It is written before the port knows which
  server the client asked for, so it cannot carry that server's state, and
  the port opens its own connection to the source only for the first
  statement it forwards. For a source configured to open its sessions in
  another state the announcement is therefore wrong, and the port's answers
  carry the real state from that first forwarded statement on. Whether that
  is enough depends on when the driver looks:
  - **PyMySQL looks once, when it connects**, and compares the flag with the
    mode it was asked for. Against a source that opens sessions with
    autocommit off, a PyMySQL connection opened with `autocommit=True` is
    told "already on", sends no `SET`, and the session on the source stays
    with autocommit off: **every write is discarded when the connection
    closes, with no error**. Measured with PyMySQL 2.2.8, `autocommit=True`,
    one `INSERT`, then `close()`:

    | Source opens sessions with autocommit off through | Connected directly | Through the port | Through the port, with `init_command="SET autocommit=1"` |
    | --- | --- | --- | --- |
    | MariaDB 11.4, `autocommit=0` in its configuration | row kept | **row lost** | row kept |
    | MariaDB 11.4, `init_connect='SET autocommit=0'` | row lost | row lost | row kept |
    | MySQL 8.4, `init_connect='SET autocommit=0'` | row lost | row lost | row kept |
    | MySQL 8.4, `autocommit=0` in its configuration | row lost | row lost | row kept |

    Only the first row is the port's doing: MariaDB's own handshake says
    "off" there, and the port's cannot. In the other three the server itself
    announces autocommit when the client logs in (an `init_connect` runs
    after that, and MySQL announces autocommit whatever its configuration,
    MySQL bug 66884), so PyMySQL loses the row connected directly too.
  - **PyMySQL with its default (`autocommit=False`) now sends
    `SET AUTOCOMMIT = 0` when it connects**, because the handshake says
    autocommit is on, as it does connected to MySQL. Its writes and its
    `rollback()` then behave as on MySQL. Two things follow under Engine
    Routing. Every statement of such a connection, reads included, runs
    inside a transaction on the source, and inside a transaction nothing
    goes to the copy: **the copy does not answer a PyMySQL connection left
    on its defaults**. (Before the fix it did, by accident of the wrong
    flag, and that connection's `rollback()` undid nothing.) And each such
    connection opens its connection to the source when it connects, not at
    its first query. To let the copy answer the heavy reads of a reporting
    client, open its connection with `autocommit=True`.
  - **mysqlclient (and Django on it) is corrected**: it sends `SET NAMES`
    before it looks, the port forwards it, and the source's answer carries
    the real flag. Read from its source, not run.
  - **Connector/J** always sends `SET autocommit=1` when it connects, and
    the Go driver never looks; neither depends on the announcement.
  - **MySQL with `autocommit=0` in its configuration** announces autocommit
    in its handshake and in its first answer although `@@autocommit` is 0
    (measured on 8.4), so the port has nothing truer to pass on and cannot
    detect it.
  - **`NO_BACKSLASH_ESCAPES` in the source's global `sql_mode`**: MySQL and
    MariaDB announce it in their handshake, the port only from the first
    forwarded statement on. A driver that escapes strings itself by this
    flag (PyMySQL, mysqlclient, the C library, the Go driver with
    `interpolateParams`, Connector/J with client-side prepared statements)
    writes the first statement of a connection with backslash escapes the
    source does not read as escapes.

  What to do with such a source: have every client send `SET autocommit=1`
  (or `0`) itself when it connects (PyMySQL: `init_command`), which also
  makes the first statement one without string arguments; or make
  autocommit, and a `sql_mode` without `NO_BACKSLASH_ESCAPES`, the source's
  default. The port says it in its log, once per server, when the first
  answer of a session on the source shows a state that differs: `Engine
  Routing: the source opens its sessions with autocommit off, and the
  port's handshake tells every client autocommit on and backslash escapes`.
  (When a connection's first statement is itself a `SET` of `autocommit`
  or of `sql_mode`, the setting it sets is the client's and is not counted;
  the other one still is.) MySQL's
  `autocommit=0` cannot be detected, for the reason above.

Until this was fixed (#2110) the handshake announced status 0, and so did
most answers the port wrote itself. PyMySQL, whose default is autocommit off, read
that as "already off", did not send `SET AUTOCOMMIT = 0`, and the session on
the source stayed in autocommit: an `INSERT` followed by `rollback()` left
the row in the table.

**The server version in the handshake is always `8.0.11`**, whatever the
source is. It is fixed on purpose, for the same reason: the handshake is
written before the server is chosen, and one port serves every server.
What a client reads by asking is the source's own under Engine Routing
(`SELECT VERSION()`, `@@version` and `@@version_comment` are forwarded, so a
MariaDB source answers `11.4.x-MariaDB`), and the port's own on a
connection that is not routed (`@@version` is `8.0.11`, `@@version_comment`
is `DBTrail time-travel port`). The consequence is for a driver that
chooses its behaviour from the handshake version rather than from a query:

- Connector/J picks the names of the variables it reads when it connects
  from that version: told 8.0.11 it asks for `@@transaction_isolation` and
  not `@@tx_isolation`, and leaves out the query cache variables. MySQL 5.7.20
  and later, MySQL 8 and MariaDB 11.1 and later know that name; under Engine
  Routing, an older MariaDB (10.11 for example) or MySQL source does not,
  and Connector/J's connect statement fails there with error 1193. Not
  measured; read from the driver's source.
- A driver that recognises MariaDB by the `-MariaDB` suffix of the handshake
  version (mysql2 for Node, MariaDB's own connectors) treats the port as
  MySQL even when the source is MariaDB, and does not use its MariaDB-only
  protocol extensions. The port does not offer those extensions anyway.
- PyMySQL, mysqlclient, the Go driver and the frameworks on top of them
  (SQLAlchemy, Django, GORM) either ignore the handshake version or ask
  with `SELECT VERSION()`, and get the source's.

#### A busy copy: the read waits its turn

A heavy read that finds the copy busy is not sent to MySQL. It waits for the
copy, and the client sees a slower answer, not a different one. The rule,
as the router applies it:

- **How many run.** The router works out how many statements run on the
  copy at once from the cores and the memory it may use, unless you set the
  number with `--concurrency`
  ([The router](#the-router-the-process-that-serves-the-port)). Statements
  for the same server can run at the same time. `SHOW ROUTER STATUS` shows
  the number as `pool_workers`. Up to as many more may start while the
  machine has memory free for them, with no memory ceiling or share of the
  router's own and outside Kubernetes: `pool_workers_if_memory` says how many,
  `pool_if_memory_started` how many statements started that way, and
  `pool_if_memory_no_room` how many times the router looked and found no
  room, at least four times a second while statements wait and each time
  one ends
  (`pool_if_memory_unreadable`, how many times it could not tell). The four
  are absent when there are none. `pool_running` above `pool_workers` means
  some of them run; equal to it with statements waiting, the pool is full.
- **The rest wait.** A read that finds every worker taken waits until one
  comes free, then runs on the copy. The turn is in order of arrival.
- **A read waits for as long as its client stays connected.** There is no
  time limit by default, the way a statement waits for a thread on a busy
  MySQL: 256 clients sending heavy reads to a copy that runs 4 at once are
  all answered, slowly, and none gets an error. The read is not handed to
  MySQL: a port that exists to keep expensive reads off the source does not
  send them there when they are many.
- **A time limit, if you want one.** Start the router with `--max-wait 30s`
  (`BINTRAIL_ROUTER_MAX_WAIT`, or `ROUTER_MAX_WAIT` in the Docker stack's
  `.env`). A read that has waited that long gets MySQL error 1040, "too many
  connections", which drivers and pools retry (`copy_wait_timeout` in the
  counter, under `route="refused"`). At least `1s`: a refusal that cost the
  client no time would be repeated as fast as the client can send, and each
  attempt asks the source for a plan first. Empty or `0` is no limit.
- **The line is long.** Up to 4,096 statements may wait at once. One more
  gets error 1040 without waiting (`copy_queue_full`), or error 1203 on a
  connection that is not routed.
- **How many clients connect.** At most 256 clients are connected to the
  router at once. One more is refused before it logs in with MySQL error
  1040, "Too many connections", the answer a MySQL server gives at its
  `max_connections`, which drivers and pools know. The router's log says
  so at most once every 10 seconds, with how many were refused. Change the
  number with `--max-connections` (`BINTRAIL_ROUTER_MAX_CONNECTIONS`, 1 to
  1024; in the Docker stack, a line under the `router` service's
  `environment:`). A pool in front of the router (ProxySQL, an application's
  own) should be given a maximum at or under this number.
- **30 seconds to log in.** A client that connects and does not finish
  logging in within 30 seconds is disconnected. When the port is full and
  a new client arrives, the connection that has gone longest without
  logging in is closed to make room, if it has gone more than one second;
  a client that logged in is never closed for this. This is not a firewall: the port
  forwards statements to your MySQL, so keep it on `127.0.0.1` or on a
  network only your applications reach.
- **What else ends a wait.** The client disconnecting: the statement leaves
  the line at once and nothing runs, on the copy or on MySQL (`cancelled`
  in the counter). A statement waiting when the router is stopped is
  treated as running: it has `--drain-timeout` to get its turn and finish
  (see [Stopping the router](#stopping-the-router-the-drain-and-readyz)).
- **The wait is not counted as the statement running.** The port stops a
  statement after 5 minutes in all, and one on the copy after 60 seconds
  there. The 60 seconds start when the statement gets its turn, and the 5
  minutes stand still while it waits and go on from where they were.
- **What a waiting read holds.** Its client connection and its idle
  connection to MySQL, nothing else: no place on the copy, no process, no
  memory worth counting. That connection to MySQL is idle for the whole
  wait: one longer than the source's `wait_timeout` (8 hours by default)
  loses it, and the client then has to reconnect.
- **Waiting does not exempt a read from the copy's other refusals.** A read
  that waited, ran on the copy, and was then refused there (a result past
  2 GB, a construct DuckDB lacks) is run by MySQL afterwards under
  that refusal's own reason: it paid the wait, the attempt and MySQL's time.
- **On a connection that is not routed** (routing off, a server that cannot
  be forwarded for, a `@copy` user) there is no MySQL behind the statement.
  It waits the same way. Under `--max-wait`, past the wait the client gets
  error 1203.

What to watch ([Observability](observability.md)):
`bintrail_sql_slot_wait_seconds` is how long statements wait and how each
wait ended, `bintrail_sql_slot_waiting` is how many wait right now, and
`copy_queue_full` and `copy_wait_timeout` in
`bintrail_read_routing_decisions_total` count the reads refused because the
copy was busy. `SHOW ROUTER STATUS` shows `pool_running` and `pool_waiting`
at that moment. Those counts climbing means the port is asked for more heavy
reads than the router's workers serve: give the router more cores and
memory, or point some readers at their own DuckDB on the bucket
([Dashboards](dashboards.md)).

#### Seeing who answered
Every routing decision is counted, per server, since the router started.
Decisions, not successes: a statement MySQL then fails was still MySQL's.
The router does the counting, so the numbers are read from the router:

- `SHOW ROUTER STATUS` on any connection to the port
  ([The router](#the-router-the-process-that-serves-the-port)).
- The web interface: on **Settings → MySQL clients**, the panel **Connect a SQL
  client** shows, for the server picked in the sidebar, how many statements
  MySQL answered and how many the copy did, as two figures over a bar. The
  count per reason is folded under **Why each side**, and the router's other
  numbers under **The router's numbers**. It needs the
  capture process to know the router's address (`--router-url`; the Docker
  stack and the packages set it). **Refresh** re-reads the counts. The same
  numbers are in `GET /api/router`.
- Prometheus (`router --metrics-addr`):
  `bintrail_read_routing_decisions_total{server, route, reason}`. `server`
  is the registry id, `route` is `copy`, `mysql` or `refused` (a statement
  nobody ran), and `reason` is one of
  a closed set: `expensive_plan` (the copy answered), `heavy_on_copy` (the
  copy answered an expensive statement sent as text that a veto, or one of
  the copy's own refusals, would have kept on MySQL for how the copy
  computes, sorts or prints a value: its answer may differ from MySQL's),
  `cheap_plan`, `bounded_limit` (a small `LIMIT` MySQL answers
  without reading past it), `result_over_row_cap` (an expensive plan whose
  result is estimated above the copy's row cap while the router's temporary
  directory has no room for a result file: MySQL answered, and the copy was
  not tried), `not_a_select`, `write`, `session_setting`,
  `session_differs` (the source's session on that connection holds a setting
  the copy does not reproduce; the router's log names the setting and its
  value once per connection), `connection_pinned` (a `CREATE TEMPORARY
  TABLE`, `LOCK TABLES` or `PREPARE` ran earlier on that connection),
  `in_transaction`, `veto`, `explain_failed`,
  `copy_refused`, `copy_queue_full` (refused with error 1040: the copy was
  busy and the line for it was full, so this one
  did not wait), `copy_wait_timeout` (refused with error 1040: the copy was
  busy and the statement
  waited the whole `--max-wait` for its turn; never counted when no time
  limit is set), `cancelled` (refused: the client left, or the router was
  stopping, while the statement waited its turn or ran on the copy; it is
  not handed to MySQL), `copy_results_held` (the port was still
  sending as many results as it keeps in memory at once, and MySQL
  answered), `copy_spatial_value` (a [map
  function](#map-functions-on-the-mysql-port) met a value the copy does not
  answer as MySQL does, in this statement or in one of its shape earlier on that
  connection, and MySQL answered), `copy_columns_differ`
  (the copy works and declined a `SELECT *` or a `NATURAL JOIN` over a table
  whose columns there are not MySQL's, a statement that names a column
  the copy does not hold, one that does arithmetic on a date column, or one
  that names a `TIME` or `YEAR` column), `show_warnings`,
  `upstream_lost` (nobody answered: the port's connection to the source is
  lost or could not be opened, and the client got error 2006),
  `read_only` (refused: not a read, on a read-only port, which is how the
  router starts unless told otherwise; the client got error 1290), and
  `copy_hint` (the statement asked for the copy with
  [`/*+ DBTRAIL_COPY */`](#the-copy-for-one-statement-dbtrail_copy): under
  `route="copy"` the copy answered it, under `route="refused"` the copy could
  not and the client got the reason; never under `route="mysql"`),
  `other_server` (the statement names
  [a table of another server](#tables-of-another-server-in-the-same-statement),
  which only the copy reads: counted as `copy_hint` is), and `deleted_rows`
  (the statement reads
  [the rows deleted since a moment](#rows-deleted-at-the-source-table_since),
  which only the copy has: counted as `copy_hint` is).
  `copy_behind_source` (MySQL answered: the copy was further behind the
  source than the server's [lag limit](#lag-limit)) and `copy_age_unknown`
  (MySQL answered: the server has a lag limit and how far behind the copy
  is could not be told) are counted only for a server with a lag limit.
  Three more names are part of the set and are not counted by the port any
  more. `copy_too_old` and `tables_unchanged` belonged to the maximum copy
  age for every server, which no longer exists. `routing_off` is listed
  for completeness: a connection made while routing is off is not routed, so
  it counts no decision. A copy that never answers shows up as `copy_refused`
  or `session_differs` climbing while
  `expensive_plan` stays flat; `explain_failed` climbing means MySQL refuses to `EXPLAIN` what the
  client runs (a table it cannot see, a statement it cannot plan);
  `upstream_lost` climbing means the source is unreachable or the forwarding
  account's credentials are wrong. Each routed statement counts exactly once,
  a `USE` sent as a statement included. Not counted, because they are no
  routing decision: the schema seeded when the connection opens and the
  mysql client's `\u` (sent as `COM_INIT_DB`, not as a statement), `SHOW
  WARNINGS` right after a statement the copy answered (the copy's own
  warnings), and the `_flashback`/`_snapshot`/`_diff` time-travel shapes.

A server whose connections cannot route (no forwarding account, no source
database to forward to, or no SQL on the copy) is served from the copy
alone. `SHOW ROUTER STATUS` says so on its first line, the router's status
document marks that server `cannot_route`, and the metric has no series for
it.

#### A heavy report runs on MySQL instead of the copy
The router sends a `SELECT` to the copy when MySQL's own plan says it is
expensive: a `query_cost` of at least `--route-cost-threshold` (10,000 by
default; step 5 above). That cost is an estimate, and MySQL builds it from
the statistics InnoDB keeps for each index, which it gets by reading a sample
of the index's pages: 20 pages by default
(`innodb_stats_persistent_sample_pages`). On a large table whose values are
spread unevenly, 20 pages can be far off. A report that reads millions of
rows is then planned as a cheap one, counted as `cheap_plan`, and MySQL
answers it, as slowly as it would without DBTrail.

An example, measured on a TPC-C schema with 100 warehouses (30 million rows
in `order_line`) on MySQL 9.7. Read with 20 pages, InnoDB estimated 154,192
distinct `(ol_w_id, ol_d_id)` pairs in `order_line`'s primary key, where
there are 1,000. A best-sellers report over 10 warehouses was planned at
about 192 order lines per district instead of about 30,000, with a cost of
4,227, so MySQL ran it: 1.5 to 8.4 seconds. Read with 2,000 pages, the estimate
is 995 pairs, the cost 652,447, and the copy answers it.

**How to see it.**

- `SHOW ROUTER STATUS`, on a connection to the port, has a row
  `reason_cheap_plan`: the statements MySQL answered because their plan was
  cheap.
- Ask your MySQL for the report's plan and read `query_cost`. Under 10,000
  (or your `--route-cost-threshold`), the router leaves it on MySQL:

  ```sql
  SET SESSION explain_json_format_version = 1;  -- MySQL 9.x only
  EXPLAIN FORMAT=JSON SELECT ...;
  ```

- Compare InnoDB's estimate with the real number. `n_diff_pfx02` is its
  estimate of the distinct values of the first two columns of the key, and
  `sample_size` the pages it read for it:

  ```sql
  SELECT stat_name, stat_value, sample_size
  FROM   mysql.innodb_index_stats
  WHERE  database_name = 'tpcc' AND table_name = 'order_line'
         AND index_name = 'PRIMARY';
  SELECT COUNT(DISTINCT ol_w_id, ol_d_id) FROM tpcc.order_line;
  ```

**The fix: have InnoDB read more pages of that table.**

```sql
ALTER TABLE order_line STATS_SAMPLE_PAGES = 2000;
ANALYZE TABLE order_line;
```

- The number stays with the table, so InnoDB's automatic recalculation of
  the statistics (after about a tenth of the rows change) uses it too.
- In the example, 200 pages were not enough (153,421 pairs); 2,000 were.
- It costs time: `ANALYZE TABLE` reads that many pages of each index of the
  table. On the 30 million rows above it took about half a second, against
  0.06 seconds with 20 pages.
- To go back: `ALTER TABLE order_line STATS_SAMPLE_PAGES = DEFAULT;`
- These statements work as written on MySQL 8.0, 8.4 and 9.7 and on MariaDB
  10.11 and 11.4. On MariaDB the router reads the rows the plan expects, not
  its cost (step 5).

Or lower `--route-cost-threshold` (`BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD`):
more statements of every server then go to the copy.

**For one report, right away:** connect as `<server>@copy`. The copy answers
everything on that connection, and the router asks MySQL nothing
([The router](#the-router-the-process-that-serves-the-port)). Nothing is
translated there: a report written in plain SQL, as this one is, runs as
it is. Or keep the connection routed and put `/*+ DBTRAIL_COPY */` after the
report's `SELECT`
([The copy for one statement](#the-copy-for-one-statement-dbtrail_copy)).

#### Tables of another server in the same statement

Where one DBTrail watches several servers, a statement on the port can read a
table of another server, named with three parts:
`<server>.<schema>.<table>`, by that server's name or its id. The username
still picks the connection's own server, and names of one or two parts are
that server's.

```sql
-- connected as user "east"
SELECT e.id, e.total, w.total AS west_total
FROM shop.orders e JOIN west.shop.orders w ON w.id = e.id;
```

- **Only a connection opened with the port's own password** (or the access
  token) may name another server: that password opens every server already.
  A connection opened with a server's application login
  reads that server and no other, and such a statement is refused there. A
  connection changed to an application login (`COM_CHANGE_USER`) is under the
  same rule from then on.
- **The copy answers it, never MySQL.** No source holds another server's
  table. With Engine Routing on, a statement that names another server right
  after `FROM` or `JOIN` is answered as one with the
  [copy hint](#the-copy-for-one-statement-dbtrail_copy): no plan is asked of
  the source, and what the copy cannot answer is refused with the reason and
  not sent to MySQL. `SHOW ROUTER STATUS` counts it under
  `reason_other_server`.
- **Named somewhere else** (after a comma in the `FROM` list), or in a
  prepared statement on a routed connection, the port does not see it and
  MySQL answers with a syntax error: write it with `JOIN`, or add the copy
  hint.
- **The other server is read from its last snapshot**, each server from its
  own copy, so the answer is not one instant. `SHOW WARNINGS` after the
  statement says which servers were read and each snapshot's time.
- **What the other server hides stays hidden**, and at most 4 other servers
  go in one statement: the rules of the SQL page, listed under
  [Tables of another server in the same statement](console.md#tables-of-another-server-in-the-same-statement).
- **`SHOW DATABASES`, `USE` and the catalog** keep describing the
  connection's own server.
- A first part that is no server is refused with the servers there are, on a
  connection the copy answers alone; on a routed connection that statement
  is MySQL's, and gets MySQL's syntax error.

#### A group of servers on the port

Servers that hold the same tables (shards) can be read as one. Name them as a
[server group](console.md#a-group-of-servers-that-hold-the-same-tables), then
connect with the group's name as the username and the port's own password:

```bash
bintrail-console server group set shards east west
mysql -h 127.0.0.1 -P 3309 -u shards -p shop
```

```sql
SELECT dbtrail_server, count(*), sum(total) FROM orders GROUP BY dbtrail_server;
```

- **Each table holds the rows of every server of the group**, with one more
  column in front, `dbtrail_server`. The rules of a group are on the
  [web interface's page](console.md#a-group-of-servers-that-hold-the-same-tables):
  every server answers or the statement is refused, by name.
- **Only the copies answer.** There is no one MySQL behind a group, so Engine
  Routing is off on such a connection, and `<group>@copy` is the same
  connection. `SHOW ROUTER STATUS` says `routing off` and lists the servers.
- **Each server answers in its own mode**, as on its own connection: in fresh
  mode, its newest captured changes are laid over its snapshot; in fast mode,
  its snapshot alone answers. The answer is not one instant. `SHOW WARNINGS`
  after a statement lists the servers read, each snapshot's time and the last
  change captured, and says which server was read without its newest changes
  and why.
- **A server's own limit on how far behind its answers may be holds**: when
  that server is further behind, the group's statement is refused, with its
  name.
- **The port's own password opens a group**, as it opens any server. An
  application login opens its server and no group.
- **A server, a login and a group cannot share a name.** If they ever do (a
  registry file changed by hand), the username is the server or the login.
- **`_flashback`, `_snapshot` and `_diff` read every server of the group**,
  each from its own history, with `dbtrail_server` in front:

  ```sql
  -- the row with this id on every shard, as it was then
  SELECT * FROM _snapshot.orders AS OF '2026-05-24 13:55:00' WHERE id = 42;
  ```

  The same id can be a different row on two servers, so a read by primary key
  can return one row per server. A server that cannot answer (it hides tables
  or columns, it does not have the table, the moment is older than what it
  keeps) refuses the statement, with its name. A whole table is held in memory
  to put the servers' rows together, so it returns at most 100,000 rows for
  the group; with more, add a `LIMIT` or connect to one server. Rows come one
  server after the other, in the group's order.
- **`SHOW DATABASES` and `SHOW TABLES`** list the tables every server of the
  group has.
- Without a database in the connection, names of one part resolve in the
  database of the first server's own connection, when it names one.

On the PostgreSQL port a group is a database:
[A group of servers on the PostgreSQL port](postgres.md#a-group-of-servers-on-the-postgresql-port).

#### Rows deleted at the source: `<table>_since`

A purge (`pt-archiver`) takes rows out of MySQL and out of the copy. On a
server whose snapshots go to S3, with
`baseline-keep-deleted-rows = true`, a report can still count them:

```sql
SELECT count(*), sum(total) FROM shop.orders_since('2026-01-01');
```

This is `shop.orders` as it was at that moment plus every row inserted or
changed since, with no delete applied, and one row per primary key. The copy
answers it, in fresh mode with the changes after its last snapshot too, and
`SHOW WARNINGS` says when the moment is
older than the deleted rows DBTrail has. With Engine Routing on it is never
sent to MySQL, and `SHOW ROUTER STATUS` counts it under `reason_deleted_rows`.
The rules are in [Rows deleted at the source](analytics.md#rows-deleted-at-the-source).

#### The copy for one statement: `DBTRAIL_COPY`

An application or a BI tool usually has one connection setting for
everything, so it cannot connect as `<server>@copy` for its reports alone.
Put the hint right after the statement's `SELECT` instead: the copy answers
that statement, and the rest of the connection stays routed.

```sql
SELECT /*+ DBTRAIL_COPY */ state, COUNT(*) FROM oms_order
WHERE time_stamp < 639289926507833271 GROUP BY state;
```

- The statement is answered as on a `<server>@copy` connection: MySQL is
  not asked for its plan, no cost rule applies, and the statement is read
  the way that connection reads it
  ([The router](#the-router-the-process-that-serves-the-port) has what it
  rewrites and what it refuses).
- If the copy cannot run it, the client gets the error a `<server>@copy`
  connection gets for it, with the reason. The statement is never sent to
  MySQL: it asked for the copy, and an answer from MySQL would hide why the
  copy gave none.
- The server's [lag limit](#lag-limit) applies: a copy further behind the
  source than the limit refuses the statement, as it does on a
  `<server>@copy` connection.
- The port still reads the connection's session settings from MySQL (time
  zone, SQL mode, character set, locale), as it does before any statement goes to the
  copy, so the copy answers under the settings the client chose. A setting
  the copy does not reproduce refuses the statement and names the setting.
- Inside a transaction, the copy answers as long as the transaction has
  not changed anything. A driver that turns autocommit off when it
  connects (PyMySQL, mysql-connector) can use the hint up to its first
  write. Once the transaction may have changed data, the statement is
  refused until `COMMIT` or `ROLLBACK`, because the copy does not see what
  the transaction changed
  ([The copy hint in a transaction](#the-copy-hint-in-a-transaction) has
  the rules).
- A prepared statement with the hint is not prepared on MySQL. Each
  execution runs on the copy with its arguments written in, as on a
  `<server>@copy` connection. One whose `?` MySQL and the copy would read in
  different places (after a `#` comment, after a backslash in a string) is
  refused when it is prepared.
- On a connection that is not routed (`<server>@copy`, or Engine Routing
  off) the copy answers every statement already: the hint's comment is
  taken out and the statement runs as it would without it.
- `SHOW ROUTER STATUS` counts these statements under `reason_copy_hint`,
  apart from the router's own reasons: in `statements_copy` when the copy
  answered, in `statements_refused` when it did not. `last_answer` says
  `copy`, and the `mysql` client and MySQL Shell get the note
  `answered by the copy`.

Where the hint counts: in a `/*+ ... */` comment right after the
statement's first word, `SELECT`, as a word of its own, in any case
(`dbtrail_copy` too). Comments before the `SELECT` are fine. It does nothing
in a plain `/* ... */` comment, in a string, as the argument of another hint
(`QB_NAME(DBTRAIL_COPY)`), in a subquery, after a plain comment that follows
the `SELECT`, or in a statement that starts with `WITH`, a parenthesis or
anything but `SELECT`: the port decides where a whole statement goes, and
MySQL applies a hint to the part of the statement it follows. With
`DBTRAIL_AT`, time travel's hint, in the same comment, the statement is
refused: write one of the two.

Run on MySQL directly, the statement still runs. MySQL 8.0.46, 8.4.13 and
9.7.4 and MariaDB 12.3 answer it with warning 1064, `Optimizer hint syntax
error near 'DBTRAIL_COPY */ ...'`; MariaDB 10.11 and 11.4 read the comment as
a plain one and say nothing. MySQL reads only the first hint comment after
the `SELECT` (a second one is ignored, with or without `DBTRAIL_COPY`), and in
it ignores every hint after one it does not know. So put MySQL's own hints
in the same comment, before `DBTRAIL_COPY`:
`SELECT /*+ MAX_EXECUTION_TIME(1000) DBTRAIL_COPY */ ...`.

The `mariadb` command-line client of MariaDB 10.11 and 11.4 takes comments
out of a statement before it sends it, this one included, unless it is
started with `--comments` (`-c`). The `mysql` client of MySQL 8.0, 8.4 and
9.7 and the `mariadb` client of MariaDB 12.3 send it as written.

##### The copy hint in a transaction

The port does not read from MySQL whether a transaction has written
anything, so the port goes by what the client sent in it, and by MySQL's
own flag for whether a transaction is open:

- Any statement other than a read, a `SET`, `USE` or transaction control
  counts as a change, even one that failed: writes (to any table, not only
  the one the hinted statement reads), `CALL`, `DO`, DDL, `LOCK TABLES`
  with autocommit off, and locking reads (`FOR UPDATE`, `FOR SHARE`,
  `LOCK IN SHARE MODE`). A locking read changes nothing, but the port
  refuses on the safe side.
- `COMMIT`, `ROLLBACK`, a new `BEGIN` or `START TRANSACTION`, and a
  statement that commits by itself (DDL) end the transaction, and the copy
  answers again. `ROLLBACK TO SAVEPOINT` and `COMMIT AND CHAIN` do not:
  MySQL still reports an open transaction, and the port cannot tell what a
  rollback to a savepoint undid.
- A read can change data too, through a stored function it calls or a
  view that calls one. After a read in the transaction, the port asks
  MySQL whether the account it forwards with can see any view or stored
  function other than the ones the server comes with. If it can (an
  account on a database with views, for one), or if MySQL does not
  answer, the statement is refused. A hinted statement sent before the
  transaction's first read never asks.
- The copy's answer is not part of the transaction's snapshot. It comes
  from the copy's point in time, so in one transaction a read MySQL
  answers and a hinted read can disagree, as they would with a replica.
- A hinted locking read is refused everywhere, as on a `<server>@copy`
  connection: the copy takes no locks.
- With autocommit on and no transaction open, nothing of this applies: a
  write is committed when MySQL answers it, and the copy shows it once it
  has caught up, within the lag limit.

#### Map functions on the MySQL port

Over a MySQL 8 or 9 source, the copy answers these functions with the bytes
MySQL returns. All of them take geometries in SRID 0, and `ST_Distance` and
`ST_Distance_Sphere` take points in SRID 4326 (GPS coordinates) too:

| Function | Over | Where in the statement |
|---|---|---|
| `ST_AsText(g)` | any geometry but `MULTIPOINT` | a column of the select list |
| `ST_X(g)`, `ST_Y(g)` | a point | a column of the select list, a whole `ORDER BY` item, or compared with a number in `WHERE` or `ON` |
| `ST_Distance(a, b)` | two points, both in SRID 0 or both in SRID 4326 (not over MySQL 8.0 on x86-64, see below) | the same |
| `ST_Distance_Sphere(a, b)` | two points, both in SRID 0 or both in SRID 4326 | the same |
| `ST_Contains(area, p)`, `ST_Within(p, area)`, `ST_Intersects(a, b)` | a polygon or multipolygon, and a point | a condition of `WHERE` or `ON`, alone or joined with `AND`, or a column of the select list |

Each argument is a column, or a geometry written in the statement:

```sql
SELECT z.name, COUNT(*)
FROM zones z JOIN trips t ON ST_Contains(z.area, t.pickup)
GROUP BY z.name;

SELECT id, ST_AsText(pickup)
FROM trips
WHERE ST_Within(pickup, ST_GeomFromText('POLYGON((0 0,40 0,40 25,0 25,0 0))'));

SELECT id, ST_Distance_Sphere(place, ST_GeomFromText('POINT(4.6 -74.08)', 4326)) AS meters
FROM shops
ORDER BY meters LIMIT 10;
```

`ST_GeomFromText` is read there and nowhere else, with one argument, a
`POINT`, a `POLYGON` or a `MULTIPOLYGON`; or, inside `ST_Distance` and
`ST_Distance_Sphere`, a `POINT` with the SRID 4326, whose text MySQL reads as
latitude, then longitude.
These go to the copy by the rules above, so a cheap one is still MySQL's.

MySQL keeps the SRID with each value, and the copy reads it there. A statement
that meets a value in an SRID the function is not answered in is MySQL's,
whether the column declares an SRID or holds several. So is one that meets:

- For `ST_AsText`, a number other than 0 below 0.0001 or with 16 digits or more
  before the point, which MySQL prints its own way.
- For any of them, a coordinate that is not a finite number.
- For `ST_Distance_Sphere`, a point in SRID 0 and one in SRID 4326, a geometry
  that is not a point, or a longitude or latitude out of range. MySQL fails with
  an error for all of these but a `MULTIPOINT`, which it answers.
- For `ST_Distance`, a point in SRID 0 and one in SRID 4326, or a longitude or
  latitude out of range in SRID 4326, which are errors on MySQL; and a geometry
  that is not a point, which MySQL answers.
- For the three predicates, a point on a side of the polygon or within
  0.0000001 of it, unless the polygon and the point are whole numbers of up to
  six digits; a polygon that crosses itself; a side shorter than a ten-millionth
  of the polygon's width (or than 0.0000001); a coordinate past 25,000,000.

One such value is enough to send the whole statement to MySQL, and the copy
finds it only by running the statement. MySQL then has the whole time limit of
the port ahead of it, so that statement can take almost twice the limit in all.
It happens once: from then on, a statement that differs from it at most in the
numbers and texts written in it goes straight to MySQL until the client connects
again. The log gives the reason and the statement, without its numbers and
texts, once per connection, and both are counted as `copy_spatial_value`.

The last digit of `ST_Distance_Sphere` depends on the math library of the
machine MySQL runs on. The MySQL 8.0.30 image and the 8.0.46 one differ by it in
986 of 3 million distances, with the same formula. So before the copy answers
the first of these on a connection, the port asks the source for 256 distances
picked because libraries disagree on them, and the copy computes them too. If
either side gives another digit in any, MySQL answers all of them on that
connection, and the log says once which side it was. The images of MySQL
8.0.46, 8.4.13 and 9.7.4 agree with the copy; in 3 million pairs of points for
each version and SRID, no answer was different. A proxy that sends one
connection's statements to servers with different libraries is not told apart.

`ST_Distance` in SRID 4326 is checked the same way, with 256 distances of its
own. **Over MySQL 8.0 on x86-64 the source answers it**, because its answers to
those distances are not the copy's: the 8.0.46 image differs in 1,297 of 3.3
million. Most differ by less than a millimeter; between two points on almost
opposite sides of the Earth, by up to kilometers. The images of MySQL 8.4.13 and
9.7.4 agree with the copy in all 3.3 million, on x86-64 and on arm64, and so does
8.0.46 on arm64; 8.0.30 does not on either. When the check fails, the log says it
once per connection, and the copy still answers `ST_Distance` over points in
SRID 0. The copy finds the SRID of a column by reading it, so the first statement of
each shape over a column in SRID 4326 is tried on the copy and then answered by
MySQL, as above. A source that does not answer the 256 distances is asked again
by the next statement, and after three times in a row it is taken for one that
differs, for the rest of the connection.

A statement MySQL fails with an error can get an answer from the copy, when
another condition leaves out the row that fails: with a line in row 7,
`WHERE ST_X(g) > 0 AND id + 0 < 5` is an error on MySQL, which reads the
conditions in that order, and the copy may read `id` first. So it is with
`ST_Distance`, `ST_Distance_Sphere` and a row with two SRIDs or a longitude out of
range.

MySQL also answers, without trying the copy: any other spatial function, alone
or inside one of these; `ST_GeomFromText` with an SRID anywhere else;
`ST_Length` in any SRID (in SRID 4326, MySQL adds up the parts of the line with
more digits than the copy has); `ST_Distance_Sphere` with a radius, or
`ST_Distance` with a unit (the third argument); `ST_Distance_Sphere` of two
points written in the statement, or `ST_Distance` of two when one is in SRID
4326; a predicate written
`= 1` or under `NOT`; one of these calls in a condition with an `OR` outside
parentheses (`ST_Contains(a, b) AND x OR y`; with `AND (x OR y)` the copy can
answer); a value inside another expression or an aggregate, or beside
`DISTINCT`, `GROUP BY`, `HAVING`, `UNION` or a window; one in the select list of
a subquery or a `WITH`; `ST_AsText` sorted or compared; a sort by a column's
place written in parentheses or with a sign (`ORDER BY (2)`, `ORDER BY +2`); a
value whose name is used in an expression or a `WHERE` (`ST_X(g) AS x` with
`ORDER BY ABS(x)`); a prepared statement; and everything spatial on MariaDB or
on MySQL 5.7. The port asks the server for its version, so a proxy in front of
one is not taken for MySQL 8 by the version the proxy announces.

The predicates run on DuckDB's `spatial` extension
([where it is looked for](rotation-and-status.md)). Without it they are MySQL's,
and the log says so. The other five do not need it. With `@copy`, or the
`DBTRAIL_COPY` hint, a statement is in the copy's own SQL and none of this
applies.

#### Finding where the copy answers differently: `sql-compare`
Before turning routing on for a workload, play that workload through both
sides and read the differences:

```
bintrail-console sql-compare \
  --source-dsn 'app:pw@tcp(db.internal:3306)/shop' \
  --copy-dsn   '<server id or name>:<password>@tcp(127.0.0.1:3309)/shop' \
  --sample 200            # or --statements queries.sql (';'-terminated)
```

`--copy-dsn` is the MySQL port on a connection the copy answers alone, so
every statement runs on the copy: the port with routing off, or, with
routing on, the user written `<server>@copy`. `--sample N` takes the N most recent distinct `SELECT`s the source
ran (`performance_schema.events_statements_history_long`; the error names
the consumer to enable when it is off). The command is read-only: anything
that is not a plain read is skipped before it runs (writes, a `WITH` that
writes, `SELECT ... INTO`, locking reads, `GET_LOCK`/`SLEEP`/`BENCHMARK`,
two statements in one line); a stored function with side effects cannot be
screened by its text, so do not point `--sample` at a workload that calls
one. The run refuses to start when its connection to the copy port is routed (it
would be comparing MySQL with MySQL), and exits 1 when no statement reached
a comparison at all.

Per statement it prints `EQUAL`, `DIFFERENT` (and how: `columns`, `rows`,
`order`, `case`, `null`, `precision`, `text`, with the first differing cell;
`columns` is a different number of columns, a column both sides name
standing at another position, or a position where the two sides return two
different plain column names; it is checked before any cell, so that two
columns holding equal values, or a result with no rows, cannot hide it. A
position where either side's name is an expression's text is left to the
cells, since each engine names an expression its own way),
`NOT_ON_COPY` (the copy refused it: the router would forward it; the copy
is sent what the router would send it, backtick-quoted names in double
quotes, so a statement an ORM wrote is compared and not just refused),
`SOURCE_ERROR`, `INCONCLUSIVE` (the copy cut the result at its cap, the
source returned more than `--max-rows`, or the source's own answer changed
between two reads: a live write, not a difference) or `SKIPPED`, plus what
the router would do with it and why. Any other warning of the copy (an answer
from the snapshot without the newest captured changes, for one) does not
change the verdict and is listed under it as `copy warning:` (`copy_notes` in
JSON). The number that matters is the last
line: statements the router **would send to the copy** that answer
differently. Each is a veto to add or a difference to document; the command
exits 1 when there is at least one. `--format json` for scripts.

The copy answers from its last snapshot, so run this on a quiet source or
right after a snapshot: a copy that is behind the source shows up as a
`DIFFERENT`, since the tool does not model the port's copy-age check (nor
its "inside a transaction" forwarding or its check of the session's
settings, nor the copy refusing a `SELECT *` it cannot answer with MySQL's
columns: such a statement is reported `DIFFERENT (columns)` here and is
MySQL's under routing). To compare under a session time zone, give it to
both sides in the DSNs, the way a driver sets it when it connects
(`...?time_zone=%27Europe%2FMadrid%27` on `--source-dsn` and on
`--copy-dsn`). A table written
DURING the run shows up as `INCONCLUSIVE: source changed`. Same rows in a
different order are counted apart and never fail the run: ties in an `ORDER
BY` resolve differently on each engine, and so does a collation difference
in the sort key; read those by hand.

#### When the router stops

The table below was measured before the router drained on a stop. Since
then, a stop (`docker compose stop router`, `systemctl stop`, a pod
deleted) no longer cuts the statement in flight: it has `--drain-timeout`
to finish, and past it the client gets error 1053 (server shutdown). See
[Stopping the router](#stopping-the-router-the-drain-and-readyz). A kill
and a freeze behave as measured.

An application that connects to this port depends on the router, which is
one process. While the router is down the application gets errors on this
port with MySQL up: nothing on the port sends it to MySQL another way. MySQL
itself is not touched. DBTrail does not run two routers over one list of
servers, and capture moving to another host is a different subject.

What follows was measured in one run on one host: DBTrail 0.137.0 from the
Docker Compose stack, a MySQL 8.0.46 source, the router forwarding writes
(`ROUTER_READ_ONLY=0`), and a Python client (PyMySQL) that inserted a row
and read one by key ten times a second, plus a `GROUP BY` over 300,000 rows
once a second, which the copy answers.

**The application connected straight to the port.**

| What was done to the router | What the client got | For how long |
|---|---|---|
| Stopped (`docker compose stop router`), started 30 seconds later | The statement in flight: `2013 Lost connection to MySQL server during query`. A long `SELECT` in flight: `2006 MySQL server has gone away (the port's connection to the source was lost: context canceled); reconnect to continue`. Every new connection: `2003 Can't connect to MySQL server on '127.0.0.1' ([Errno 111] Connection refused)`, answered in 1 ms | Until it was started. It took connections again within the same second |
| Killed (`kill -9` of its process) | `2013` on the statement in flight, then two failed connections: one refused, one cut during the handshake (`2013`) | Under a second. Docker restarted the container in 0.3 seconds (the stack's `restart: unless-stopped`) and the client's third attempt connected |
| Frozen for 30 seconds (`docker compose pause router`): the process does not run, the port still accepts connections | No error from the port. A statement waited until the client's own read timeout, 20 seconds there (`2013 Lost connection to MySQL server during query (timed out)`), and a new connection waited 10 seconds, until the router ran again. On clients with a 60 second timeout, statements waited 22 seconds and were then answered | As long as the freeze, or the client's timeout |

- **Open connections are closed, not left waiting**, when the router stops
  or is killed: the next statement on an idle connection failed with `2013`
  at once. Only the frozen router left clients waiting, so give the
  application a connect timeout and a read timeout.
- **A transaction that was open is rolled back** when the router stops or is
  killed. Its next statement failed with `2013`, and none of its rows were
  on MySQL. Across the freeze it stayed open, and committed once the router
  ran again.
- **Every write the client had an answer for was on MySQL**: 694 of 694 with
  the stop, 995 of 995 with the kill. The one `INSERT` in flight each time
  ended in `2013` and was not on MySQL. That is what this run saw, not a
  rule: treat a write that ended in `2013` as unknown, as with any MySQL
  connection lost during a statement.
- **MySQL was not touched.** A second client writing straight to MySQL
  during each of those runs had 1,000 of 1,000 inserts answered, the slowest
  in 16 ms.
- Under the deb and rpm packages it is systemd that starts the router again
  (`Restart=always`, `RestartSec=5` in `bintrail-router.service`). That was
  not part of the run.

**A proxy in front that falls back to MySQL.** DBTrail does not send the
application to MySQL when its router stops. A proxy the application connects
to can. ProxySQL checks every backend, and takes one that does not answer
out of use until it answers again. The port is made to sit behind ProxySQL:
it takes [an application login](#application-login) and
[a monitor login](#monitor-login), and
[Step 2](#step-2--install-proxysql) below installs ProxySQL. What follows
adds the fallback to that setup.

Two hostgroups. The first holds MySQL alone and takes writes, transactions
and locking reads, which then never pass through the router. The second
takes every other `SELECT`: it holds the router with a weight of 10,000,000, and the same MySQL with
weight 1.

```sql
-- On ProxySQL's admin port (6032).
-- The health check: a ping every 2 seconds, given up after 500 ms. Three
-- missed in a row (ProxySQL's default) take the backend out of use.
UPDATE global_variables SET variable_value='2000' WHERE variable_name='mysql-monitor_ping_interval';
UPDATE global_variables SET variable_value='500'  WHERE variable_name='mysql-monitor_ping_timeout';
UPDATE global_variables SET variable_value='1000' WHERE variable_name='mysql-connect_timeout_server';
-- The account the check logs in with, on MySQL and on the port alike.
UPDATE global_variables SET variable_value='monitor' WHERE variable_name='mysql-monitor_username';
UPDATE global_variables SET variable_value=<the monitor password, in quotes> WHERE variable_name='mysql-monitor_password';
LOAD MYSQL VARIABLES TO RUNTIME; SAVE MYSQL VARIABLES TO DISK;

INSERT INTO mysql_servers (hostgroup_id, hostname, port, weight, comment) VALUES
  (10, 'mysql.example.com',   3306, 1,        'MySQL: writes, transactions, locking reads'),
  (20, 'dbtrail.example.com', 3309, 10000000, 'DBTrail router: every other SELECT'),
  (20, 'mysql.example.com',   3306, 1,        'MySQL: SELECTs while the router does not answer');
LOAD MYSQL SERVERS TO RUNTIME; SAVE MYSQL SERVERS TO DISK;

INSERT INTO mysql_users (username, password, default_hostgroup, transaction_persistent)
  VALUES ('shop_app', <the application password, in quotes>, 10, 1);
LOAD MYSQL USERS TO RUNTIME; SAVE MYSQL USERS TO DISK;

INSERT INTO mysql_query_rules (rule_id, active, match_digest, destination_hostgroup, apply) VALUES
  (1, 1, '^SELECT .* FOR (UPDATE|SHARE)', 10, 1),
  (2, 1, '^SELECT ', 20, 1);
LOAD MYSQL QUERY RULES TO RUNTIME; SAVE MYSQL QUERY RULES TO DISK;
```

On DBTrail, save the application's username and password on its server and
the monitor's on the port, as the two links above describe: ProxySQL logs
into the router with the accounts it uses on MySQL. The application then
connects to ProxySQL (port 6033) and nowhere else. While the router is in
use, about one of that hostgroup's `SELECT`s in ten million goes to MySQL
instead.

The same run, with ProxySQL 3.1.12 on that host and this configuration. The
first row of each pair is ProxySQL's own health check (a ping every 10
seconds, given up after 1 second), the second the one above:

| What was done to the router | Health check | Errors in the client's loop | Slowest statement | Back on the router |
|---|---|---|---|---|
| Stopped for 30 seconds | ProxySQL's defaults | None | 297 ms | 24 seconds after it was started |
| Stopped for 30 seconds | Every 2 seconds | None | 225 ms | 10 seconds after |
| Killed (`kill -9`) | ProxySQL's defaults | None | 247 ms | 9 seconds after Docker restarted it |
| Killed (`kill -9`) | Every 2 seconds | None | 251 ms | 10 seconds after |
| Frozen for 30 seconds | ProxySQL's defaults | Two: `2013` at the client's 20 second timeout, then `9001 Max connect timeout reached while reaching hostgroup 20 after 10000ms` | 20 seconds | Never taken out of use while frozen |
| Frozen for 30 seconds | Every 2 seconds | None | 8.2 seconds | 10 seconds after it ran again |

- **What it covers.** When the router stopped or was killed, ProxySQL took
  it out of use within the same second, on the failed connections, and MySQL
  answered the `SELECT`s from then on. With the router frozen, the ping
  every 2 seconds took it out 6 seconds in; one `SELECT` waited 8.2 seconds
  and MySQL answered it. No write failed in any of the six runs, and the
  transaction that was open when the router went away committed in each,
  with both of its rows on MySQL: neither passes through the router here.
- **ProxySQL's default health check is too slow for a router that is
  frozen.** Three pings 10 seconds apart are 30 seconds, and for those 30
  seconds the `SELECT`s waited and failed. A router that is stopped or
  killed refuses connections, which ProxySQL acts on at once with either
  setting.
- **A `SELECT` in flight on the router is not always saved.** In three of
  the four runs where the router was stopped or killed, ProxySQL ran the
  statement again on MySQL and the client got its answer late and with no
  error: a `SELECT SLEEP(40)` that had run for 20 seconds was answered after
  60. In the fourth the client got `2013`. With the router frozen, the
  client gave up at its own 60 second timeout before any answer came.
- **MySQL then runs the heavy reads too.** The `GROUP BY` took about 70 ms
  on the copy and 167 ms on MySQL. With the reports the copy is there for,
  the difference is the whole reason for it: while the router is out, your
  MySQL carries them.
- **It comes back on its own.** ProxySQL tried the router again and found it
  9 to 24 seconds after it was back (`mysql-shun_recovery_time_sec`, 10 by
  default). Nothing has to be done by hand.
- **Only what MySQL can answer falls back.** `_flashback`, `_snapshot`,
  `_diff` and `SHOW ROUTER STATUS` exist on the router alone.
- **ProxySQL is now what the application depends on.** This moves the
  question to the proxy; it does not make the router highly available.

Sending every statement through the router's hostgroup instead
(`default_hostgroup` 20 for the user, no rules, and the router forwarding
writes) was measured too, and is worse. Each time the router went away one
statement in flight ended in `2013`, a write among them, and the open
transaction was lost: its next statement failed with `2013` and none of its
rows were on MySQL. The connection that was writing then stayed on MySQL for
as long as it was watched after the router was back (50 and 79 seconds),
with the router still listed `SHUNNED`; a new connection went to the router
at once.

Not measured: a router host that cannot be reached at all, where a
connection attempt waits for a timeout instead of being refused; ProxySQL on
another machine than the router; and the packaged service under systemd.

<a id="the-router-the-same-port-as-a-service-of-its-own-experimental"></a>
### The router: the process that serves the port

`bintrail-console router` is the process that serves the MySQL port. It runs
beside `bintrail-console watch`, the process that captures, and not inside
it. `watch` opens no MySQL port. If the router is not running, nothing
answers on 3309, even with the port turned on in the web interface. What an
application connected to it then sees, and a proxy that falls back to MySQL:
[When the router stops](#when-the-router-stops).

```bash
bintrail-console router --listen 127.0.0.1:3309
mysql -h 127.0.0.1 -P 3309 -u <server id or name> -p
```

Who starts it:

- **Docker Compose**: the `router` service of `docker-compose.yml`. It starts
  with the stack. See [docker.md](docker.md#the-router-the-service-that-answers-the-mysql-port).
- **The deb and rpm packages**: the `bintrail-router` systemd service. The
  package enables and starts it. See [install.md](install.md#the-router-a-second-service-of-the-same-package).
- **Anything else** (ECS, a container you wire by hand): one more container or
  process that runs `bintrail-console router` and reads the same servers file
  and the same `console-mysql-port.yaml` as the capture process.

Why it is a process of its own:

- **Restarting capture does not drop its connections.**
- **A statement that runs out of memory cannot take capture with it.** It is
  another process, under its own ceiling.
- **It sizes itself.** How many statements run on the copy at once is worked
  out from the vCPUs and the memory the router may use: one worker per two
  vCPUs or per statement's memory, whichever is fewer, and the vCPUs are
  divided among the workers, at least 2 threads each. The vCPUs are what the
  Go runtime counts for the process, so on Intel, where 2 vCPUs are one core,
  that is one worker per core
  ([capacity.md](capacity.md#threads-and-cpu-priority)). Nothing has to be set by hand. Give the service its own
  ceilings (`cpus` and `mem_limit` in Docker, `CPUQuota=` and `MemoryMax=`
  under systemd) and it uses all of them. With none it plans with half of the
  machine's memory, since capture uses the machine too, and may run up to as
  many statements again while the machine has the memory free for them
  ([docker.md](docker.md)). It uses every vCPU
  when it runs below capture's CPU priority, as the Docker stack and the
  packages set it, and half of them otherwise. The numbers and where they
  came from are printed when it starts.
- **Or you say how many.** `--concurrency 16` (`BINTRAIL_ROUTER_CONCURRENCY`,
  `ROUTER_CONCURRENCY` in the Docker stack's `.env`) sets how many statements
  run on the copy at once, from 1 to 64, the way `innodb_thread_concurrency`
  does on a MySQL server. The number is taken as said, and no more than that run. Above one per two
  vCPUs each statement runs with fewer threads, down to one, so more run
  at once and each is slower; above the number of vCPUs they take turns. Each statement keeps its own memory (2 GB by default, plus a
  quarter), so the startup lines print a `WARNING` with the sum when the
  number can ask for more memory than the router may use: lower the number,
  or the memory each may use. Two more things grow with the number. The temporary disk a
  statement may use past its memory is the free space divided among twice
  the number, and under 256 MB each there is none, which the router's log
  says at startup: a heavy statement that used to finish slowly then fails
  at its memory. And the router keeps up to that many idle worker processes
  ready between statements, a few tens of MB each. It does not change how
  many clients connect: any number does, and the ones past this number wait
  their turn.

It asks the capture process nothing. It reads the servers file the web
interface manages (`--servers-file`, the same path `watch` uses) and never
writes it, and it sees a server added, changed or removed there within a few
seconds, without a restart. When a server's forwarding account changes, the
connections that were using the previous one are closed.

**The switch and the password.** The router waits without listening until
the MySQL port is turned on in the web interface, accepts the password
created there, and closes its port, with every connection on it, when the
port is turned off there. Started with `--token` (or
`BINTRAIL_CONSOLE_TOKEN`), it accepts the token as a password too while the
port is on. The token does not open the port: one that nobody turned on must
not open because a token is in the environment the router shares with the
capture process. Replacing the password in the web interface closes the
connections that were open too: clients reconnect with the new one, and
whoever held the old one is out.

**Routing on or off.** The router reads one more thing from the port's saved
setting (`console-mysql-port.yaml`): `routing`. Absent or `false`, the copy
answers every statement and nothing is forwarded. `true`, statements are
routed as described under
[Engine Routing](#engine-routing-mysql-answers-the-copy-takes-the-heavy-reads).
The change is seen within a few seconds and closes the connections that were
open: who answers is decided when a connection is made, and one left open
would go on forwarding after routing was turned off. With or without a
token.

**The copy alone, for one connection.** Connect as `<server>@copy` and that
connection is answered from the copy alone, the light reads too, while the
others stay routed: `mysql -u shop@copy ...`. It only takes a connection out
of routing. `sql-compare` needs such a connection (`--copy-dsn
'shop@copy:<password>@tcp(...)/'`) when routing is on. A server whose own
name ends in `@copy` is found under its name first.

A routed connection reads every statement as the source's SQL, so a
statement written for the copy (DuckDB SQL) goes to the source, which cannot
plan it, and fails there, often with an error about something else: a
`time_bucket(..., TIMESTAMP '1970-01-01')` fails on MySQL with 1525
`Incorrect DATETIME value: '1970-01-01'`, because MySQL refuses the date
before it reaches the function. When such a statement calls a function only
the copy has (`time_bucket`, `date_trunc`, `strftime`, `strptime`,
`string_agg`, `epoch` and a few more) or uses the copy's `::` cast, the error
keeps the source's code and text and adds why and what to do: `(DBTrail:
time_bucket is DuckDB SQL, for the copy. This connection is routed, so the
statement went to the source. To use the copy, connect as shop@copy with the
port's password)`. Only an error that says MySQL does not read the SQL gets
that sentence: a syntax error (1064), a function that does not exist (1305,
1630), a literal it does not take (1525) or a stored function's wrong
arguments (1584). A prepared statement the source refuses to prepare gets
the same. Any other error of the source, a privilege refused (1142, 1143,
1044) or a table that does not exist (1146) among them, comes back exactly
as the source sent it.

**What a connection the copy answers alone refuses.** Routing off, a server
that cannot be forwarded for, or a `@copy` user: there is no MySQL to send a
statement to, and the copy runs DuckDB SQL. A statement written for MySQL
that DuckDB would answer differently, without an error, is refused with
error 1235, which names the construct and how to write it for the copy:

| Refused | Write it for the copy as |
|---|---|
| `GROUP_CONCAT` | `string_agg(x, ',')` |
| `WEEK`, `YEARWEEK`, `EXTRACT(WEEK ...)` | `weekofyear(d)` (ISO weeks), `strftime(d, '%U')` (weeks from Sunday) |
| `DAYOFWEEK`, `WEEKDAY`, `MICROSECOND` | `isodow(d) % 7 + 1` (MySQL's `DAYOFWEEK`), `isodow(d) - 1` (`WEEKDAY`), `microsecond(ts) % 1000000` |
| `STR_TO_DATE` | `strptime(text, format)`, `try_strptime` for NULL on a bad date |
| `TIMESTAMPDIFF`, `TIMEDIFF` | `date_diff('day', start, end)` for a count, `end - start` for a time |
| `CAST(x AS SIGNED)`, `AS UNSIGNED` | `CAST(x AS BIGINT)`, `CAST(x AS UBIGINT)` |
| `a DIV b` | `a // b` for two whole numbers; `CAST(trunc(a / nullif(b, 0)) AS BIGINT)` when either is a `DECIMAL` or a `DOUBLE`, since the copy's `//` truncates only whole numbers (`7.5 // 2` is `3.75` there, `7.5 DIV 2` is `3` on MySQL) |
| `REGEXP`, `RLIKE` | `regexp_matches(x, 'pattern', 'i')` |
| `DATABASE()`, `USER()`, `VERSION()`, `CURRENT_USER` and the like | `current_database()`, `current_schema()`, `library_version FROM pragma_version()` |
| `FOUND_ROWS()`, `LAST_INSERT_ID()`, `ROW_COUNT()`, `@x` and `@@x` variables | nothing on the copy: run it on MySQL (`abs(x)` for the copy's `@x`) |
| `FOR UPDATE`, `FOR SHARE`, `LOCK IN SHARE MODE`, `INTO OUTFILE` | drop the clause; the copy takes no locks and writes no files |
| `MATCH ... AGAINST`, `BINARY x` | `ILIKE` or `regexp_matches`; compare the copy's way |
| `0x10`, `0b101`, `x'41'`, `b'1'` | the number in decimal, `'\x41'::BLOB` |
| `_binary'x'`, `/*! ... */` | the string alone, the statement without the comment |
| a `LIMIT` inside an `IN`, `ALL`, `ANY` or `SOME` subquery (MySQL itself refuses it with error 1235) | the `LIMIT` in a derived table: `IN (SELECT a FROM (SELECT a FROM t LIMIT 2) AS d)` |

Three statements clients send on their own are answered by the port, each
with one row as MySQL gives it, when sent alone: `SELECT DATABASE()` (the
database the connection is on, `NULL` before any `USE`; the `mysql` client
sends it before every `USE`), `SELECT VERSION()` (the port's `8.0.11`) and
`SELECT 1`. In any other statement, `DATABASE()` and `VERSION()` are refused
as the table says.

`LIMIT offset, count` is written for the copy before it runs: `LIMIT 10, 5`
is sent as `LIMIT 5 OFFSET 10`, the only spelling the copy reads, in the
statement, in a subquery, in a CTE and on either side of a `UNION`, and in a
prepared `LIMIT ?, ?` once its arguments are written in. The rows are the
ones MySQL returns, offset 0 and an offset past the last row included
(measured on MySQL 8.0.46). It is rewritten only when both are whole numbers
of at most 9223372036854775807 with nothing but white space around the comma.
Otherwise it is refused with error 1235 and the copy's spelling: a number
past that (MySQL takes up to 18446744073709551615, the copy fails), a
comment between the two, or a prepared argument that is not a whole number
(MySQL reads a NULL offset as 0; this port does not guess it).

A column's alias written without `AS` can be any word MySQL takes there
(#3973). The copy refuses its own keywords in that place, 343 words that
MySQL 8.4 accepts (`value`, `name`, `type`, `year`, `month`), so a statement
it refuses as a syntax error is run again with the `AS` written: `SELECT
SUM(x) value FROM t` is sent as `SELECT SUM(x) AS value FROM t`, in the
statement, in a subquery, in a CTE and in each part of a `UNION`. The
refusal and the second run added about 10 ms on a small table. A statement
still refused gets the first error. Two things are left as the copy reads
them: `x isnull` and `x notnull`, which are its tests for NULL, and an alias
of a table (`FROM t full`). A statement this port sends as written (see the
start of this page), or with a backslash in a string, gets no `AS`.

`DATE_FORMAT(d, format)` and `DATEDIFF(a, b)`, two functions the copy does
not have, are written for it the same way (#2628), in the statement and in a
prepared statement once its arguments are written in:

- `DATE_FORMAT(d, '%Y-%m')` is sent as `strftime(d, '%Y-%m')`, each of
  MySQL's specifiers in the copy's spelling (`%i` is `%M`, `%M` is `%B`,
  `%e` is `%-d`, `%r` is `%I:%M:%S %p`). The text is MySQL's, measured on
  MySQL 8.0.46 for a `DATE`, a `DATETIME`, a `DATETIME(6)` and a `TIMESTAMP`,
  under a session time zone too, at midnight and noon, on February 29 and at
  the turn of a year: `%a %b %c %d %e %f %H %h %I %i %j %k %l %M %m %p %r %S
  %s %T %U %v %W %w %x %Y %y %%`. Names of days and months are English, as
  `MONTHNAME` and `DAYNAME` are on this port, whatever `lc_time_names` the
  connection set. It is rewritten only when the format is one string written
  in the statement, not empty. Otherwise it is refused with error 1235 and
  the copy's spelling: a format from a column or a `NULL`, `%D` (`29th`, which
  the copy cannot write), `%u`, `%V` and `%X` (weeks the copy does not count
  that way), a letter that is not one of MySQL's specifiers (MySQL prints
  the letter), and a statement this port sends as written (see the start of
  this page). A zero date is a NULL on the copy, so its `DATE_FORMAT` is NULL
  where MySQL writes `0000-00-00`.
- `DATEDIFF(a, b)` is sent as `date_diff('day', CAST(b AS DATE), CAST(a AS
  DATE))`: the days between the two dates, their times left out, in the
  connection's time zone, as on MySQL, for a `DATE`, `DATETIME` or
  `TIMESTAMP` column, a string with or without a time, and `NULL`. The
  copy's own `datediff('day', a, b)`, with a unit first, is answered as it
  is. A `DATEDIFF` this port sends as written is refused with that spelling.
- A `DATEDIFF` given a string with a UTC offset right after its time
  (`'2026-01-15 02:00:00+05:00'`, on its own or inside an argument such as
  `COALESCE` or `TIMESTAMP '...'`) is refused with error 1235 (#2790). MySQL
  8.0.19 and later move that time into the connection's time zone before
  they take the date, so `DATEDIFF('2026-01-15 02:00:00+05:00', DATE
  '2026-02-01')` is `-18` under UTC, and read `NULL` for an offset they do
  not take (`+0500`, `+05`, `-00:00`, past `+14:00`); the copy takes the date
  as written and answered `-17`. The refusal gives the copy's spelling,
  `date_diff('day', CAST(b AS DATE), CAST(CAST(a AS TIMESTAMPTZ) AS DATE))`,
  which answers MySQL's number under any session zone (measured on MySQL
  8.0.46 under UTC, `+05:00` and `-08:00`). A `Z` or ` UTC` at the end, a
  space before the offset, and an offset after a date with no time or a time
  with no seconds are not offsets to MySQL: those strings are answered, alike
  on both. What this port cannot see is still answered the copy's way: a
  text column that holds an offset (`DATEDIFF(note, d)`), a string built
  while the statement runs (`CONCAT(t, '+05:00')`), and a string given a
  name in a derived table or a `WITH` and read by that name in the
  `DATEDIFF` give the date as written. Turn
  on Engine Routing for those: MySQL answers every `DATEDIFF` of a string.

Or turn on Engine Routing, and MySQL answers them. The list is of
constructs only MySQL's SQL holds; it does not make the copy MySQL. Every
other difference this page lists still holds on such a connection (text
compared by case only, `CONCAT` skipping a NULL where MySQL returns NULL,
`ROUND` of a `DOUBLE` half away from zero, `SUBSTRING` from position 0,
and the rest). Three more, measured on MySQL 8.0.46 for `IFNULL`, `IF` and
`CONCAT_WS`, which answer as MySQL does otherwise (a NULL argument of
`CONCAT_WS` skipped on both, a NULL separator NULL on both): a string read
as a condition (`IF('true', 1, 2)` is `1` on the copy and `2` on MySQL,
which reads the string as the number 0; a string the copy cannot read as
true or false, `IF('abc', 1, 2)`, fails there); an `IF` whose two values are
a whole number and a `DECIMAL` (the same values, written `7` on MySQL and
`7.00` on the copy); and a value turned into text, in `CONCAT_WS` too: a
`DOUBLE` (`0` and `1e20` on MySQL, `0.0` and `1e+20` on the copy), a
comparison (`1` and `true`) and a `DATETIME` or a `TIMESTAMP` (with its
zone, `+00`, on the copy). A binary column turned into text (`CONCAT(b, 'x')`,
`CAST(b AS CHAR)`) has `\x00` on the copy for each byte that is not
printable, where MySQL has the byte (#3741).
A `BIT` column compared with a string or with another column is compared by
its bytes on the copy, where MySQL compares it as a number: `bt = 'a'` is
true for `b'0'` on MySQL and false on the copy (#3802).
A `BIT` column returned through `MIN`, `MAX`, a window function, `COALESCE`,
`IFNULL`, `IF`, a `CASE` or a subquery, or by a `SELECT DISTINCT` with an
`ORDER BY`, is its bytes on the copy, where MySQL and MariaDB return its
number in some plans (#3816).
`IFNULL` and `IF` over a number and a string (`IFNULL(n, 'none')`) fail on
the copy, where MySQL answers with text. Answered with the copy's own meaning, because it is also how
DuckDB SQL is written or because it is a difference listed above: a string
that reads as a date with a two-digit year (`'26-01-15'` is year 26 here,
2026 on MySQL; any text of that shape would otherwise be refused), a
number with underscores (`1_000`), `LIKE` and `DISTINCT` inside an aggregate (the
copy's case rules), `||`, `^`, `UNION`, `INTERSECT`, `EXCEPT`, `WITH
RECURSIVE`, JSON functions and `->>`, `COLLATE`, `INTERVAL`, date
arithmetic, bit operators, `~`, `$$` strings, double-quoted names, a
backslash in a string, `--` comments, `INSTR` and `POSITION`, and the system
schemas. `NOW()` and the copy's other clock functions answer in the zone
the connection set. A statement that DuckDB does not understand at all
(`FIELD`, `FIND_IN_SET`) fails with
DuckDB's own error.

**Its numbers.** The router has no web page, so it answers for itself.
`SHOW ROUTER STATUS`, on any connection to it, lists the server's copy
snapshot and its age in seconds, how many of that server's statements the
copy and MySQL answered and how many were refused since the router started
(with a row per reason), and the pool: how many workers, how many are running
a statement and how many statements wait right now. It also says who answered
the last statement on that connection, and when the copy did, how far the data
it read had been indexed ([No maximum copy age](#no-maximum-copy-age)). On a
connection the copy answers alone, its first line says that nothing is routed
there and why. At the `mysql` client or MySQL Shell, each statement also says
who answered it, in a note `SHOW WARNINGS` shows
([Who answered, at the mysql client or MySQL Shell](#who-answered-at-a-terminal)).

```sql
SHOW ROUTER STATUS;
-- server                        4f1c2a9b0d3e5f67
-- copy_snapshot                 2026-10-10T03:00:00Z
-- copy_age_seconds              68412
-- last_answer                   copy
-- last_answer_indexed_through   2026-10-10T02:58:41Z
-- last_answer_age_seconds       68480
-- statements_copy               1841
-- statements_mysql              96233
-- pool_workers                  4
-- pool_running                  1
-- pool_waiting                  0
```

With `--metrics-addr` (or `BINTRAIL_ROUTER_METRICS_ADDR`; an address of its
own, not the one `watch` serves) it exports Prometheus metrics: the routing
decisions, the wait for a worker, and
`bintrail_read_routing_copy_snapshot_timestamp_seconds`, per server.
`time()` minus that one is the copy's age, the number to alert on here, the
way replica lag is alerted on. See [Engine Routing metrics](observability.md#engine-routing-bintrail_read_routing_decisions_total).
The Docker stack and the packages set this address for you.

The same address answers `GET /status` with the router's numbers as one JSON
document: for every server, how many statements the copy answered, how many
MySQL, how many were refused and for which reasons, and the time of the
copy's snapshot; and once for the whole process, the pool (workers, running,
waiting, threads and memory each). The snapshot times are the ones read for
the metric, every 30 seconds, and `copy_snapshots_read_at` says when: a
time much older than that means the reading stopped, and the snapshot times
are the last ones known. A server left out of a reading (its copy could not
be read, or it has none) has no `copy_snapshot`; the router's log at debug
level says which. Three yes-or-no fields say what the counts cannot:
`cannot_route` (the server cannot be forwarded for, so the copy answers it
alone), `account_refused` (the
source turned the router's login away, so clients get error 2006 while the
counts go on rising) and `session_untracked`. Three more say how far behind
capture the copy's answers were: `data_as_of`, the instant the data of the
copy's last answer for that server was indexed through, `data_age_seconds`,
how far behind that was when it ran, and `data_age_max_seconds`, the worst
since `counting_since`, all rounded up. The first two are absent when the
last answer's instant is not known (or the copy has answered nothing yet);
the third, when no answer's is. `data_age_unknown` counts the answers whose
lag could not be told, which the max cannot include (the panel then says
"at least"), `data_age_unknown_reason` says why when the last answer is one of them,
and `data_age_pending` says the last answer's lag is still being worked out
(the router places a snapshot in the index within 30 seconds);
the router's log says it at warning level, once a minute at most. One more says how far behind your MySQL the data of the copy's last
answer was, read like `Seconds_Behind_Source`: `behind_source_seconds`,
rounded up, and `behind_source_ran`, when that answer ran. It is 0 when
capture was caught up and the answer read every change DBTrail had indexed,
so a source with no writes for an hour reads 0, not an hour. When capture
was caught up but the answer read an older snapshot, it is how much newer
the changes it did not read are. Capture counts as caught up when the source
told it, over the replication connection, that it had nothing more to send,
within a minute of the answer; nothing is written to the source. Otherwise
the number is the time from the data's instant to the answer, which grows
with every answer while capture is stopped. Up to a minute after capture
stops, or after a burst of writes it has not indexed yet, it can still show
only the copy's own distance. "Your MySQL" is the server capture reads: when
that is a replica, its own lag behind its primary is not in the number.
`behind_source_pending` says it is still being worked out, and
`behind_source_unknown_reason` why it cannot be told, in the words
`data_age_unknown_reason` uses. Like
`/metrics` it asks for no password, so it carries counts, times and the
router's own settings only: never an account's name, nor what a source
answered a login. Those stay in the router's log.

**In the web interface.** Give the capture process that address
(`watch --router-url http://127.0.0.1:9091`, or
`BINTRAIL_CONSOLE_ROUTER_URL`; the Docker stack and the packages set it) and
its MySQL clients page shows a panel, The router: for the server picked in the
sidebar, who answered and why, the copy's lag (its last answer's, and the
max since the router started), the snapshot of the copy the router reads and its
age, and the workers. The capture process asks the router each time the
page is opened or Refresh is pressed; the router asks it nothing. When the
router does not answer, the panel says so and why, and shows no counts: a
router that is down is not a router nobody uses.

```sh
curl -s http://127.0.0.1:9091/status
```

**Without the index.** A server's index database can be away (restarting,
unreachable from the router's host) and the router still serves that server:
forwarding and the copy's tables do not read the index. Time travel
(`_flashback`, `_snapshot`, `_diff`) and the `events` view do, and answer
with an error until it is back.

**What it needs.** The servers file, a copy on local disk for each server it
should answer ordinary SQL for, and, with Engine Routing on, a network path to
each server's source. The router brings nothing from a bucket itself. A
server whose snapshots `watch` writes has its copy in its local folder. For a
server whose snapshots are only read from S3 it reads the local mirror `watch` keeps
beside the servers file
([SQL on a server whose snapshots are only on S3](console.md#sql-on-a-server-whose-snapshots-are-only-on-s3)),
so it has to see that folder: it does when it runs beside `watch`, as in the
bundled stack and the packaged service. A router on another machine needs
the folder that holds the servers file shared with it, or it has no copy to
answer for such a server.

**Its settings.** Each is a flag of `bintrail-console router` and an
environment variable. Most variables are the capture process's own names, so
one environment file serves both processes.

| Flag | Environment variable | Default | What it does |
|---|---|---|---|
| `--listen` | `BINTRAIL_ROUTER_LISTEN` | `127.0.0.1:3309` | Where the MySQL port listens |
| `--metrics-addr` | `BINTRAIL_ROUTER_METRICS_ADDR` | none | Where `/metrics` and `/status` are served |
| `--console-url` | `BINTRAIL_ROUTER_CONSOLE_URL` | none (`http://bintrail:8090` in the Docker stack, `http://127.0.0.1:8090` in a Linux installation's settings file; an upgrade adds it to one made before 0.163.1) | The web interface's address. Given it, the web console's login may log in to the port, over TLS, to run replication statements, also while the port is off. See "The web console's login on the port" above |
| `--token` | `BINTRAIL_CONSOLE_TOKEN` | none | The access token, one more password for the port. It does not open the port |
| `--servers-file` | `BINTRAIL_CONSOLE_SERVERS` | `~/.config/bintrail/console-servers.yaml` | The servers file the web interface manages. Read, never written |
| `--route-read-only` | `BINTRAIL_CONSOLE_ROUTE_READ_ONLY` | on | Refuse every statement that is not a read. `--route-read-only=false` or `BINTRAIL_CONSOLE_ROUTE_READ_ONLY=0` forwards writes |
| `--route-cost-threshold` | `BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD` | 10,000 | Under Engine Routing, a `SELECT` whose plan costs at least this goes to the copy. 0 turns the rule off |
| `--route-scan-rows` | `BINTRAIL_CONSOLE_ROUTE_SCAN_ROWS` | 100,000 | Under Engine Routing, a `SELECT` whose plan scans a whole table of at least this many rows goes to the copy. 0 turns the rule off |
| `--sql-memory` | `BINTRAIL_CONSOLE_SQL_MEMORY` | 2GB | Memory each statement on the copy may use (at least 512MB) |
| `--tls-cert` | `BINTRAIL_ROUTER_TLS_CERT` | none | Certificate file (PEM) the port offers to clients that ask for TLS. Requires `--tls-key`. See [TLS on the port](#tls-on-the-port) |
| `--tls-key` | `BINTRAIL_ROUTER_TLS_KEY` | none | Its private key (PEM, not encrypted). Requires `--tls-cert` |
| `--sql-port-max-rows` | `BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS` | 10,000 | Most rows one statement returns on a connection the copy answers alone; a larger result is refused with error 1104. Under Engine Routing it only keeps on MySQL a statement whose plan estimates more rows, when there is no room for a result file |

The router refuses to start with both `--route-cost-threshold` and
`--route-scan-rows` at 0, since no statement could then go to the copy.
`BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE`, `BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT` and
`BINTRAIL_CONSOLE_FLASHBACK_LISTEN` do not apply to it, and it says so at
startup when they are set.

**The memory of a statement.** With no `--sql-memory`, the router uses the
memory saved in the web interface (**Settings**, **MySQL clients**, **Memory for
SQL on the copy**), else the default. It reads it once, when it starts: how
many statements run at once is worked out from it, so a value taken later
could let them use together more than the service was given. A change saved
while the router runs is applied when the router is restarted, and the
router's log says so when it sees one. Its startup lines say where the
memory came from; a saved setting that cannot be read is said there, and the
default is used.

Forwarding to a replica is not something the router does. To read from
replicas, put ProxySQL in front of the source and point the server's source
address at it.

#### Stopping the router: the drain and /readyz

When the router is stopped (SIGTERM or SIGINT), it does what a MySQL server
that shuts down does, in this order:

1. It reports itself not ready on `/readyz` (below).
2. At the same moment it closes the port: new connections are refused. The
   router does not wait in between for a load balancer to notice; that pause
   is the job of whatever stops it (a `preStop` in Kubernetes).
3. It closes the connections that wait for their next statement. A
   connection inside a transaction it opened on MySQL is closed too: its
   connection to MySQL goes with it, which rolls the transaction back. The
   router waits for statements, not for transactions.
4. It lets the statements already running finish and be answered, for up to
   `--drain-timeout` (`BINTRAIL_ROUTER_DRAIN_TIMEOUT`, default `30s`). A
   statement waiting for a worker of the copy counts as running.
5. Past that time, each statement still running is stopped, and its client
   gets error 1053, `Server shutdown in progress`, the error a MySQL server
   gives while it shuts down. A statement forwarded to MySQL is stopped there
   too, the way the port's time limit stops one: from a second connection
   with the server's forwarding account, the router checks that it reached
   the same MySQL and that MySQL shows that connection running that
   statement under that account, and only then sends `KILL QUERY`. When it
   cannot check (a load balancer in front of MySQL, MySQL restarted), it
   kills nothing and closes its connection to MySQL instead. A connection whose statement does not give it back
   2 seconds later is closed without a word, and the log says so.

A second SIGTERM skips the rest of the wait: step 5 happens at once.
`--drain-timeout 0` does the same from the first signal. Whatever stops the
router must wait longer than the timeout before it kills it: the Docker
Compose stack gives the router 40 seconds (`stop_grace_period`), the deb and
rpm packages' `bintrail-router.service` 45 (`TimeoutStopSec`), and the Helm
charts give the pod 60 (`terminationGracePeriodSeconds`). With a longer
`--drain-timeout`, raise those too. In the Helm charts the router shares
its pod with capture, so a pod that is deleted or upgraded while a report
runs waits for it, up to the timeout, before the new pod starts.

The drain is for a stop only. Turning the port off in the web interface, or
replacing its password, still closes every connection at once. The router
keeps reading those settings during the stop: turning the port off then
stops the running statements at once, with 1053.

When the router runs with `--metrics-addr`, the same address answers
`GET /readyz`, with no password, like `/status`:

- `200 {"ready":true}` when the router can serve: it is not stopping, the
  port is open (turned on in the web interface), the servers file and the
  port's settings were read without an error in the last 30 seconds, and at
  the last check (every 30 seconds) at least one copy of a MySQL or MariaDB
  server could be read here, when any has a snapshot. One copy that cannot
  be read among others that can does not make the router not ready: it is
  in the log, and in `/status` under `copies_unreadable` (server ids).
- `503 {"ready":false,"reasons":[...]}` otherwise, one plain reason per
  problem. The reasons never name a server or carry an error's text, since
  the address asks for no password; the router's log says which server and
  why.

```
$ curl -s http://127.0.0.1:9091/readyz
{"ready":true}
$ kill -TERM <router pid>
$ curl -s http://127.0.0.1:9091/readyz
{"ready":false,"reasons":["the router is stopping: it takes no new connections"]}
```

#### TLS on the port

**What a client gets with nothing set.** The port offers TLS to every client
that asks for it. With no certificate of yours, it serves the one DBTrail made
for it: the capture service makes it once, keeps it beside the port's settings
(`console-mysql-port-cert.pem` and its key, both readable by the service's
account only), and the router serves it, so it stays the same across
restarts. A router that starts before the capture service has made it (a new
installation) serves one made up at start until then, and DBTrail's from the
moment it is there, without a restart; its log says when. The router's startup lines, `bintrail-console port status` and the
**Connect a SQL client** panel give its SHA-256 fingerprint.

**Have your client check it.** A client that does not check the certificate is
encrypted, but cannot tell the port from something in the middle that
impersonates it, and that something could read every password the client
sends, the web console's own login included. Get the file once (it is public;
its key never leaves the service):

```sh
bintrail-console port cert > dbtrail-port.pem     # with Docker Compose: ./dbtrail port cert > dbtrail-port.pem
```

and give it to the client as the CA to check the port against:

```sh
mysql   -h 127.0.0.1 -P 3309 -u shop -p --ssl-mode=VERIFY_CA --ssl-ca=dbtrail-port.pem
mariadb -h 127.0.0.1 -P 3309 -u shop -p --ssl-ca=dbtrail-port.pem --ssl-verify-server-cert
```

```python
import pymysql
conn = pymysql.connect(host="127.0.0.1", port=3309, user="shop", password="...",
                       ssl={"ca": "dbtrail-port.pem"})
```

```go
pool := x509.NewCertPool()
pem, _ := os.ReadFile("dbtrail-port.pem")
pool.AppendCertsFromPEM(pem)
mysql.RegisterTLSConfig("dbtrail", &tls.Config{RootCAs: pool})
db, _ := sql.Open("mysql", "shop:...(127.0.0.1:3309)/?tls=dbtrail")
```

The certificate names `localhost`, `127.0.0.1`, `::1` and the name of the
machine (or container) the capture service runs on. `VERIFY_CA` checks that
the certificate is this one and not the name, so it works from any address;
a client that also checks the name (`--ssl-verify-server-cert` in `mariadb`,
PyMySQL and Go given a CA) works on those names, and for any other address
needs a certificate of your own that names it (below). Without the file, a
client can still compare the fingerprint the server shows it with the one
above. Clients that do not check (`--ssl-mode=REQUIRED`, `PREFERRED`) stay
encrypted, and that is all.

A router older than this version, or one whose capture service could not
write the files, makes a certificate up at every start, as before: no client
can check it, and its startup lines say so.

**A certificate of your own.** Start the router with a certificate and its
key, both PEM files:

```sh
bintrail-console router --tls-cert /etc/bintrail/tls/port-cert.pem \
  --tls-key /etc/bintrail/tls/port-key.pem
```

or with `BINTRAIL_ROUTER_TLS_CERT` and `BINTRAIL_ROUTER_TLS_KEY`. A client that
trusts the CA that signed it then verifies it:

```sh
mysql -h db-copy.example.com -P 3309 -u prod -p \
  --ssl-mode=VERIFY_IDENTITY --ssl-ca=/path/to/ca.pem
```

- **Both or neither.** One without the other, a file that does not exist or
  cannot be read, a file that is not PEM, or a key that is not the
  certificate's: the router refuses to start and says which setting and which
  file. It never falls back to the made-up certificate in silence.
- The certificate file may hold its chain after it (a `fullchain.pem`), and
  one file holding both the certificate and the key can be given to both
  settings. RSA and ECDSA keys both work. An encrypted key does not: the
  router asks for no passphrase.
- **The port offers TLS, it does not require it.** A client that asks for no
  encryption (`--ssl-mode=DISABLED`) is answered in clear text, as before.
  What keeps a client encrypted is its own setting: `--ssl-mode=REQUIRED` or
  stricter, which also keeps something in the middle from talking it out of
  TLS. The password itself is never sent in clear (`mysql_native_password`
  sends a hash).
- **Renewing.** The files are read when the router starts. After renewing
  the certificate, restart the router (`systemctl restart bintrail-router`,
  or `docker compose restart router`); capture is a process of its own and
  does not stop. A certificate that has expired, or is not valid yet, is
  served all the same, since clients that do not verify still connect, and
  the router's startup lines and log say so in a `WARNING`.
- The startup lines say which certificate the port offers, and until when it
  is valid, or that none is set.
- The key file must be readable by the user the router runs as: `bintrail`
  in the packages, uid 999 in the image. Its content is never logged.

**With Docker Compose**, mount the files into the `router` service and point
the two variables at them, in a `docker-compose.override.yml` beside the
stack's file:

```yaml
services:
  router:
    environment:
      BINTRAIL_ROUTER_TLS_CERT: /etc/bintrail/tls/port-cert.pem
      BINTRAIL_ROUTER_TLS_KEY: /etc/bintrail/tls/port-key.pem
    volumes:
      - ./tls:/etc/bintrail/tls:ro
```

then `docker compose up -d router`. The stack publishes the port on
`127.0.0.1` only; to reach it from other machines, also change its `ports:`
line, behind a firewall.

`bintrail shim`, the single-source port behind ProxySQL, takes no certificate
of its own: it listens on `127.0.0.1` for ProxySQL, and ProxySQL is where
clients' TLS is set up.

### A router on another machine, with a copy of its own

A router reads the server list, the port's settings and each server's
snapshots from local disk. On the machine that captures, that is the capture
service's own folder. On another machine, `bintrail-console follow` keeps a
folder like it, and the router there reads that one: it answers from its own
disk, and keeps answering while the capturing machine is away, from the last
snapshot it has ([#3888](https://github.com/dbtrail/dbtrail/issues/3888)).

On the machine that captures, tell `watch` to serve its folder. It serves the
saved files a router reads (the server list, the port's settings and
certificate, the SQL memory setting) and each server's snapshot folder,
read-only. The server list holds each server's passwords, so the listener
serves nothing without a token, and beyond its own machine nothing without a
certificate:

```
BINTRAIL_CONSOLE_FOLLOW_LISTEN=0.0.0.0:8443
BINTRAIL_CONSOLE_FOLLOW_TOKEN_FILE=/run/secret/follow_token
BINTRAIL_CONSOLE_FOLLOW_TLS_CERT=/run/secret/follow_tls.crt
BINTRAIL_CONSOLE_FOLLOW_TLS_KEY=/run/secret/follow_tls.key
```

Asked for without a token or a certificate, the listener is not served, the
log says why, and capture starts as usual. The web interface's login, the MCP
token and the terminal's access file are never served.

On the other machine, run `follow` beside the router, both with the same
`BINTRAIL_CONSOLE_SERVERS` path:

```
BINTRAIL_FOLLOW_TOKEN_FILE=/run/secret/follow_token \
  bintrail-console follow --from https://dbtrail:8443 --ca-file /run/secret/follow_tls.crt
```

- **What a round moves.** Every 15 seconds (`--every`) it asks what is there.
  A saved file that changed is brought. A new snapshot is brought through the
  same mirror that keeps a local copy of an S3 snapshot root: a table the
  snapshot did not change is linked to the file this folder already has, each
  file is checked against the snapshot's manifest, and a snapshot is visible
  to the router only once it is whole. A snapshot still being written on the
  capturing machine is not brought. A table's key index (`.keyidx`) is not
  brought either: only a refresh reads it.
- **Where the snapshots go.** At the path the capturing machine keeps them
  at, which the server list names. That path must be under the folder of
  `BINTRAIL_CONSOLE_SERVERS` on this machine; a server whose folder is
  anywhere else is not followed, and the log says so. A server that keeps no
  local folder (S3 only) is not followed either.
- **Before the router starts.** `follow --once` runs one round and exits 0
  when it brought everything: run it first, so the router starts with a copy
  for every server.
- **Fresh mode.** The router reads the newest captured changes from the
  history store, as on the capturing machine, and lays them over its own
  snapshot. It needs to reach the history store and, for the statements the
  copy does not answer, your MySQL.
- **While the capturing machine is away.** The router keeps the snapshot and
  the saved files it has. Nothing new is captured, so answers stay as they
  were until capture is back.
- **The router's status token.** When `watch` is given the file of the token
  the router's status asks for (`BINTRAIL_CONSOLE_ROUTER_TOKEN_FILE`), it
  travels too, to the file `follow` is given with
  `BINTRAIL_ROUTER_STATUS_TOKEN_FILE`: the same variable the router beside it
  reads.
- On Kubernetes the Helm chart sets all of this up:
  [`port.ownCopy`](kubernetes.md#settings).
- A server removed on the capturing machine leaves the server list here at
  the next round. Its snapshot folder stays on this machine's disk: remove it
  by hand.

### Upgrading from a version with the port inside `watch`

Earlier versions opened the MySQL port inside the capture process
(`bintrail-console watch`, turned on in the web interface or with
`--flashback-listen`). Now only the router serves the port, on 3309.
What changes on an upgrade:

- **`--flashback-listen` / `BINTRAIL_CONSOLE_FLASHBACK_LISTEN` on `watch` no
  longer opens a port.** If it is still set, it does one thing, once: when
  the port has no saved setting yet, the port is saved as on, with a new
  password you can replace in the web interface. An installation that had
  the port keeps it. A port that already has a saved setting, on or off, is
  left as it is. `watch` prints a WARNING at startup that says what happened
  and asks you to remove the setting. The access token, if one is set, is
  still accepted as a password.
- **The port answers where the router listens: `127.0.0.1:3309` unless you
  say otherwise.** The address `--flashback-listen` named, and the address
  saved in the web interface, no longer decide where the port listens. If
  the port answered other machines before (`0.0.0.0:3309`, a LAN address)
  or used another port number (3308 in older examples), start the router
  with that address: `--listen`, or `BINTRAIL_ROUTER_LISTEN`. Otherwise
  those clients are refused after the upgrade.
- **Something must run the router.** The Docker stack needs the current
  `docker-compose.yml` ([docker.md](docker.md#upgrading-the-stack)). The
  packages start `bintrail-router` on the upgrade
  ([install.md](install.md#the-router-a-second-service-of-the-same-package)).
  Anywhere else, start `bintrail-console router` yourself.
- **`--route-max-copy-age` / `BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE` no longer
  turns Engine Routing on.** It only prints a WARNING. Engine Routing is the
  saved `routing` setting, and it is off until that is turned on. It sets no
  maximum copy age any more: with routing on, an expensive read goes to the
  copy whatever the age of its snapshot, unless the server has a
  [lag limit](#lag-limit) of its own.
- **`--route-read-only`, `--route-cost-threshold`, `--route-scan-rows` and
  `--sql-port-max-rows` given to `watch` no longer apply.** `watch` prints a
  WARNING that names them. Give them to the router, on its command line or
  in the environment both processes share.
- **The router refuses writes unless told otherwise.** Before, read-only was
  something you asked for. Now it is the default. To forward writes, start
  the router with `--route-read-only=false` or
  `BINTRAIL_CONSOLE_ROUTE_READ_ONLY=0`.

### The dedicated terminal

**With the Docker Compose stack**, the shim ships as the opt-in `flashback`
profile. It serves the boot `SOURCE_DSN` source, so set `SOURCE_DSN` in `.env`
and bring it up *with* the full stack (`up -d`, not `up -d shim`, so the
streaming `bintrail` service comes along — see [docker.md](./docker.md)):

```sh
SHIM_USER=analyst SHIM_PASSWORD='pick-a-strong-one' \
  docker compose --profile flashback up -d
```

**Standalone** (the shim is a subcommand of the core `bintrail` binary), run it
against your index — no ProxySQL, and the source MySQL need not even be
reachable (the shim reads the index). `init-shim` reads `BINTRAIL_SOURCE_DSN`
and `BINTRAIL_SERVER_ID` from the environment (or `.bintrail.env`):

```sh
export BINTRAIL_SOURCE_DSN='user:pass@tcp(your-db:3306)/yourdb' BINTRAIL_SERVER_ID=prod-1
bintrail init-shim --output shim.yaml          # then fill in mysql_user + mysql_password
bintrail shim --shim-config shim.yaml \
  --index-dsn 'user:pass@tcp(127.0.0.1:3306)/bintrail_index'
```

Either way, connect a plain `mysql` client to the shim's port (default `3308`)
and query the virtual schemas:

```sh
mysql -h 127.0.0.1 -P 3308 -u analyst -p
mysql> USE myapp;
mysql> SELECT * FROM _flashback.orders AS OF '2026-05-02 10:00:00' WHERE id = 12345;
mysql> SELECT * FROM _snapshot.orders  AS OF '2026-05-02 10:00:00';   -- full table (needs a baseline)
```

`_snapshot.*` (the complete table as it was) requires a baseline configured with
`--baseline-dir` / `--baseline-s3` (or `BASELINE_DIR` on the compose profile);
without one, `_flashback.*` returns only rows with binlog activity in the
retained window. The statement shapes and their semantics are identical on both
paths — see **Step 6 — Run a time-travel query** below.

---

The ProxySQL walkthrough below takes about 10 minutes on a fresh Ubuntu 22.04 or Amazon Linux 2023 host that already has a populated DBTrail index.

---

## Prerequisites

Before starting, you need:

- **A populated DBTrail index.** Some process is keeping `binlog_events` current — typically `bintrail stream`. If rotated hours have been archived, `archive_state` points at the local directory or `s3://` prefix where the Parquet files live. If you haven't set any of this up yet, see [`docs/streaming.md`](streaming.md) and [`docs/rotation-and-status.md`](rotation-and-status.md).
- **A `.bintrail.env` file** with `BINTRAIL_SOURCE_DSN`, `BINTRAIL_INDEX_DSN`, and `BINTRAIL_SERVER_ID` set. `bintrail config init` scaffolds one.
- **The `bintrail` binary** on the host. The shim is a subcommand — there is no second binary to download.
- **Root or `sudo` access** on the host.
- **A writable bintrail config directory.** The generator commands below (`bintrail init-shim`, `bintrail proxysql-config`) and the `mysql … < proxysql-setup.sql` redirect both run as the operator (not root), so the directory holding `.bintrail.env`, `shim.yaml`, and `proxysql-setup.sql` must be owned by the operator. If you keep these in a root-owned `/etc/bintrail`, run `sudo chown $(whoami):$(whoami) /etc/bintrail` once at install time.
- **The `mysql` client** installed on the host (used to apply ProxySQL config below).
- **A MySQL user your application will use to connect through ProxySQL.** This is *not* the replication user the streamer uses — it's a regular application user that ProxySQL authenticates against. Pick a username and a strong password; you'll need both below.

---

## Step 1 — Generate `shim.yaml`

`bintrail init-shim` scaffolds the file from your existing `.bintrail.env`:

```sh
cd /etc/bintrail   # or wherever your .bintrail.env lives
bintrail init-shim --output shim.yaml
```

The generated file has one tenant block populated from your `.bintrail.env`, plus two TODO lines for the application credentials:

```yaml
listen: '127.0.0.1:3308'

tenants:
  - server_id: '...'        # from BINTRAIL_SERVER_ID
    source_dsn: '...'       # from BINTRAIL_SOURCE_DSN
    # TODO: fill in your application's MySQL credentials
    # mysql_user: app_user
    # mysql_password: '<cleartext>'
```

Edit `shim.yaml`, uncomment the two TODO lines, and paste the values:

```yaml
    mysql_user: app_user
    mysql_password: 'your-app-password'
```

`bintrail proxysql-config` recomputes the SHA1 hash ProxySQL needs from `mysql_password` automatically — you do not need to run a manual SHA1 recipe.

> **Auth note**: both `bintrail shim` and ProxySQL validate the application's password against the same `mysql_password`. The default is `mysql_native_password`; `caching_sha2_password` is opt-in via `--auth-method` (see Step 4). The shim's listen address defaults to `127.0.0.1:3308` so it is not reachable from the network. Treat `shim.yaml` as you'd treat `.bintrail.env` — it contains a password and ships at 0o600.

### Isolating tenants with `allowed_schemas`

Authentication alone does not scope what a tenant can *query*: the shim answers
every time-travel query from one shared index, so in a multi-tenant `shim.yaml`
any authenticated tenant could `USE` (or fully qualify) another tenant's schema
and read its entire indexed history — including deleted rows.

Add the optional `allowed_schemas` list to each tenant to enforce isolation:

```yml
tenants:
  - mysql_user: app_a
    mysql_password: '...'
    source_dsn: 'a:pw@tcp(db-a:3306)/app_a'
    allowed_schemas: [app_a]
  - mysql_user: app_b
    mysql_password: '...'
    source_dsn: 'b:pw@tcp(db-b:3306)/app_b'
    allowed_schemas: [app_b, app_b_audit]
```

With `allowed_schemas` set, a `USE` of — or any time-travel query resolving to
— a schema outside the list is rejected with MySQL error 1044
(`ER_DBACCESS_DENIED_ERROR`), the same code a real mysqld returns for a
database the user has no grants on. The check applies to every statement
shape, including fully qualified forms that never issue `USE`
(`SELECT /*+ DBTRAIL_AT='…' */ * FROM other_schema.t`). Schema names are
matched case-insensitively.

The field is **opt-in**: a tenant without it keeps the historical
any-schema behaviour, so existing configs are unaffected. When `shim.yaml`
has more than one tenant and any of them lacks `allowed_schemas`, the shim
logs a startup warning that cross-schema isolation is not enforced.

**Both wire front-ends enforce it.** `bintrail-pg flashback` reads the same
`shim.yaml` and applies the same allowlist to the same resolved target schema,
including a fully qualified query that never selected a database; there the
refusal is `SQLSTATE 42501` (`insufficient_privilege`) rather than MySQL 1044,
and it is a query error — the connection stays usable. It emits the same
multi-tenant startup warning.

---

## Step 2 — Install ProxySQL

ProxySQL 2.6 (LTS) is the recommended release.

### Ubuntu / Debian

```sh
sudo apt-get update
sudo apt-get install -y wget lsb-release gnupg ca-certificates
sudo install -d -m 0755 /etc/apt/keyrings
wget -qO- https://repo.proxysql.com/ProxySQL/repo_pub_key | \
  sudo gpg --dearmor -o /etc/apt/keyrings/proxysql.gpg
echo "deb [signed-by=/etc/apt/keyrings/proxysql.gpg] https://repo.proxysql.com/ProxySQL/proxysql-2.6.x/$(lsb_release -sc)/ ./" \
  | sudo tee /etc/apt/sources.list.d/proxysql.list
sudo apt-get update
sudo apt-get install -y proxysql=2.6.*
sudo systemctl enable --now proxysql
```

### RHEL / Amazon Linux 2023

```sh
sudo tee /etc/yum.repos.d/proxysql.repo >/dev/null <<'EOF'
[proxysql_repo]
name=ProxySQL 2.6.x repository
baseurl=https://repo.proxysql.com/ProxySQL/proxysql-2.6.x/centos/9
gpgcheck=1
gpgkey=https://repo.proxysql.com/ProxySQL/repo_pub_key
EOF
sudo dnf install -y proxysql-2.6.*
sudo systemctl enable --now proxysql
```

After install, ProxySQL listens on:
- **`:6032`** — admin port (used to apply config). Default credentials are `admin / admin`. Change them in `/etc/proxysql.cnf` before exposing this port to anything other than localhost.
- **`:6033`** — MySQL protocol port your application connects to.

---

## Step 3 — Apply the ProxySQL config

`bintrail proxysql-config` reads `BINTRAIL_SOURCE_DSN` from `.bintrail.env` and `shim.yaml` from the previous step and emits a deterministic SQL script:

```sh
bintrail proxysql-config --output proxysql-setup.sql
```

The script tells you exactly how to apply it:

```text
ProxySQL setup SQL written to proxysql-setup.sql
Apply it: mysql -u admin -P 6032 -h <proxysql-host> < proxysql-setup.sql
```

If ProxySQL is on the same host (typical):

```sh
mysql -u admin -p -h 127.0.0.1 -P 6032 < proxysql-setup.sql
```

The script wraps its DML in `BEGIN`/`COMMIT` and finishes with `LOAD ... TO RUNTIME` and `SAVE ... TO DISK`, so the new routing is live immediately and survives a ProxySQL restart. **Re-running the script is safe** — it scopes its DELETEs to dbtrail-owned hostgroups (990, 991) and rule IDs (990001-990006), so it never touches operator-managed config.

Verify ProxySQL accepted the config — you should see exactly two rows, one for hostgroup 990 (your real MySQL — `hostname` reflects whatever you have in `BINTRAIL_SOURCE_DSN`) and one for hostgroup 991 (the shim, always `127.0.0.1:3308`):

```sh
mysql -u admin -p -h 127.0.0.1 -P 6032 -e \
  "SELECT hostgroup_id, hostname, port FROM runtime_mysql_servers WHERE hostgroup_id IN (990,991);"
```

---

## Step 4 — Run `bintrail shim` under systemd

Create `/etc/systemd/system/bintrail-shim.service`:

```ini
[Unit]
Description=bintrail shim - time-travel SQL backend for ProxySQL
Documentation=https://github.com/dbtrail/dbtrail/blob/main/docs/time-travel-sql.md
After=network-online.target proxysql.service
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/etc/bintrail
EnvironmentFile=/etc/bintrail/.bintrail.env
ExecStart=/usr/local/bin/bintrail shim --shim-config /etc/bintrail/shim.yaml
Restart=on-failure
RestartSec=5s

StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
```

> A copy of this unit ships at `deploy/bintrail-shim.service` in the DBTrail repo.

The unit reads `BINTRAIL_INDEX_DSN` from `/etc/bintrail/.bintrail.env` (the same file your other `bintrail` commands use) so the shim can answer queries against your index. The DSN must include the index database name (e.g. `…/bintrail_index`) — the shim refuses to start otherwise. Append `--allow-gaps` to `ExecStart` to warn-and-continue on archive failures or coverage gaps instead of returning a MySQL error to the client; the default is strict because the wire protocol has no warning channel.

**Auth method on MySQL 8.4+.** If your MySQL has `mysql_native_password` disabled (the default since 8.4), append `--auth-method=caching_sha2_password` to `ExecStart` (or `Environment=BINTRAIL_AUTH_METHOD=caching_sha2_password`):

```ini
ExecStart=/usr/local/bin/bintrail shim --shim-config /etc/bintrail/shim.yaml --auth-method=caching_sha2_password
```

Requires ProxySQL **2.7+** between the application and the shim — the LTS 2.6 line isn't verified to negotiate SHA2 against backends, so operators on 2.6 keep the default (`mysql_native_password`). The application user used by ProxySQL must match the chosen scheme: `IDENTIFIED WITH mysql_native_password BY <choose a password>` for the default path, `IDENTIFIED WITH caching_sha2_password BY <choose a password>` for the opt-in. `sha256_password` is also accepted by `--auth-method` if your environment requires it. The same 2.7+ requirement applies when ProxySQL fronts an **8.4 source** directly (its `caching_sha2_password` backend), set via `proxysql-config --backend-auth-plugin caching_sha2_password`.

> **DBTrail's own connections to MySQL 8.4 need no auth flag.** The ProxySQL requirement above is only about ProxySQL negotiating `caching_sha2_password` to a backend. DBTrail's *index* connection (`--index-dsn`) and its *source replication* handshake (`bintrail stream`/`up`) both complete `caching_sha2_password` over a plaintext network on their own — with no flag, no TLS, and no ProxySQL in the path. This is what the bundled MySQL 8.4 index uses by default.

Enable and start:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now bintrail-shim
sudo systemctl status bintrail-shim
```

You should see `active (running)`. Tail the log if not:

```sh
journalctl -u bintrail-shim -f
```

The shim should report `shim listening addr=127.0.0.1:3308 tenants=N` once it has loaded `shim.yaml`.

### Resource limits

The shim is a long-running daemon shared by every forensic session, so heavy or abandoned queries are bounded by three flags (all opt-out; the defaults are safe for a typical deployment):

- **`--query-timeout`** (default `5m`, env `BINTRAIL_SHIM_QUERY_TIMEOUT`) — per-query deadline covering the index fetch, the archive/DuckDB fetch, and the wait for a full-table slot. A query that exceeds it fails with MySQL error **1317** (`ER_QUERY_INTERRUPTED`). `0` disables the deadline.
- **`--max-connections`** (default `100`, env `BINTRAIL_SHIM_MAX_CONNECTIONS`) — concurrent client connections; a connection past the cap is refused with MySQL error **1040** (`Too many connections`), exactly like a real mysqld. `0` removes the cap.
- **`--max-fulltable-queries`** (default `4`, env `BINTRAIL_SHIM_MAX_FULLTABLE_QUERIES`) — concurrent full-table reconstructions (the heaviest path — a buffered `_flashback` or `LIMIT`ed query holds up to the 100,000-row cap; an uncapped streaming `_snapshot` holds only one row plus the changed-since-baseline set). Excess full-table queries wait for a slot; a waiter that outlives `--query-timeout` fails with MySQL error **1203** (`ER_TOO_MANY_USER_CONNECTIONS`). `0` removes the cap. PK point-lookups and `_diff` are never gated.

A client that disconnects mid-query (an ORM timeout, Ctrl+C in the mysql CLI) cancels the in-flight fetch immediately — the shim stops the index/S3 work instead of finishing a resultset nobody will read.

---

## Step 5 — Point your application at ProxySQL

Change your application's MySQL connection string from the real MySQL port (`:3306`) to ProxySQL's MySQL port (`:6033`). The credentials are the `mysql_user` / `mysql_password` pair from `shim.yaml` (cleartext — same value the shim and ProxySQL both validate against).

For example, with the Go MySQL driver:

```go
// before:
db, _ := sql.Open("mysql", "app_user:your-app-password@tcp(127.0.0.1:3306)/myapp")

// after:
db, _ := sql.Open("mysql", "app_user:your-app-password@tcp(127.0.0.1:6033)/myapp")
```

Normal queries (`SELECT * FROM orders WHERE id = 1`) still go to your real MySQL, transparently. Only queries that reference `_flashback.*`, `_diff.*`, or `_snapshot.*` are routed to the shim.

---

## Step 6 — Run a time-travel query

Connect through ProxySQL:

```sh
mysql -u app_user -p -h 127.0.0.1 -P 6033 myapp
```

Six statement shapes are recognised:

```sql
-- Row state at a point in time (point-lookup, fast):
SELECT * FROM _flashback.orders AS OF '2026-05-02 10:00:00' WHERE id = 12345;

-- The same, on the REAL table name — the AS OF clause must END the
-- statement (#385). Rewritten internally to _flashback (binlog-only):
SELECT * FROM orders WHERE id = 12345 AS OF '2026-05-02 10:00:00';

-- Optimizer-hint form on the real table name (ORM-friendly: survives query
-- builders that would reject AS OF syntax). `*`-only — a column list here
-- is a parse error:
SELECT /*+ DBTRAIL_AT='2026-05-02 10:00:00' */ * FROM orders WHERE id = 12345;

-- Full-table reconstruction at AS OF (no WHERE). Against _snapshot (with a
-- baseline configured) this is every row that existed at that instant;
-- against _flashback it is only rows with binlog activity in the retained
-- window (see the _snapshot vs _flashback note under Limitations):
SELECT * FROM _snapshot.orders  AS OF '2026-05-02 10:00:00';
SELECT * FROM _flashback.orders AS OF '2026-05-02 10:00:00';

-- Browse the first N rows of a full-table reconstruction. LIMIT lets a
-- full-table query succeed under the row cap; results come back in the
-- merge's order (no implicit ORDER BY):
SELECT * FROM _snapshot.orders AS OF '2026-05-02 10:00:00' LIMIT 100;

-- All events for one row in a time window:
SELECT * FROM _diff.orders BETWEEN '2026-05-01' AND '2026-05-02' WHERE id = 12345;
```

> **The hint form is the only one that degrades silently.** `/*+ DBTRAIL_AT=... */`
> is 100% valid vanilla MySQL (an unknown optimizer hint raises a warning, not an
> error), so if the query never reaches the shim — the client points at MySQL's
> port instead of ProxySQL's `:6033`, rules 990001-990006 are missing (e.g.
> ProxySQL restarted without `SAVE MYSQL QUERY RULES TO DISK`), or a
> lower-`rule_id` operator rule intercepts first — MySQL executes it against the
> live table and returns **present-day data with no error**. You believe you are
> reading the past; you are reading the present. The other shapes fail loud on
> the same misroute (`_flashback.*` → `ER_BAD_DB` 1049; bare `AS OF` → 1064), so
> prefer them whenever the client can emit them — reserve the hint form for
> ORM/query-builder paths that reject `AS OF` syntax, and verify routing after
> any ProxySQL change:
>
> ```sh
> bintrail doctor --source-dsn "$SRC" --proxysql-admin 'admin:<pass>@tcp(127.0.0.1:6032)/'
> ```
>
> The check confirms all six DBTrail rules are live in
> `runtime_mysql_query_rules` (advisory `WARN` when they aren't — it never
> changes doctor's exit code).

Every quoted time literal — in `AS OF`, `DBTRAIL_AT`, and the `BETWEEN` bounds — accepts four absolute formats (`'2026-05-02 10:00:00'`, RFC 3339 `'2026-05-02T10:00:00Z'`, zone-less `'2026-05-02T10:00:00'`, and date-only `'2026-05-02'`), plus `'now'` and relative forms `'<n> seconds|minutes|hours|days ago'` (e.g. `AS OF '5 minutes ago'`), resolved against the wall clock at parse time. Larger units (weeks, months) are deliberately not parsed — spell them as days.

**All three zone-less forms (`'2026-05-02 10:00:00'`, the zone-less RFC-3339-shaped literal, and date-only) are interpreted as UTC** — only the `Z`-suffixed RFC 3339 form is unambiguous by construction. There is no per-session override: a `SET time_zone = ...` sent by the client is accepted (returned `OK`, matching a real MySQL server's handshake noise) but has **no effect** on how the shim parses `AS OF` literals — it is treated as connection setup noise and silently ignored. If your monitoring or incident timeline is in local time, convert to UTC before writing the literal, or use the unambiguous `Z`-suffixed form.

**1-second granularity.** Timestamps are compared and stored at one-second resolution; a literal with sub-second precision has no finer effect than truncating to the second.

**Prepared statements are answered from a template.** A driver that prepares its statements (the binary protocol: Go's `database/sql` with arguments, MySQL Connector/J with `useServerPrepStmts=true`, Node's `mysql2` `execute`, .NET's `MySqlConnector`, the C API, PHP's `mysqlnd`) works against the port and against `bintrail shim`: `PREPARE` counts the `?` placeholders, `EXECUTE` writes the arguments into the statement as SQL literals and runs it exactly as if it had been sent as text, and the rows come back in the binary encoding with typed columns. That holds for the time-travel shapes (`SELECT * FROM _flashback.orders AS OF ? WHERE id = ?`) and for ordinary SQL on the copy alike. What to know:

- A template's prepare answer carries no column definitions (they are only known once the statement runs); drivers read them from the execute answer. A client that needs the result's shape before executing (the C API's `mysql_stmt_result_metadata`, PHP `mysqli` with native prepares) sees none.
- A template's result is buffered, never streamed: a whole-table `_snapshot` read through a prepared statement is held to the 100,000-row cap (error 1104 past it), where the same read as text streams past it.
- An error keeps the code the same statement gets as text, at `PREPARE` and at `EXECUTE`.
- An argument whose bytes are not valid UTF-8 reaches the copy as a `BLOB`; the time-travel shapes refuse it.
- Cursors are not served: an execution that asks for one (Connector/J with `useCursorFetch=true`, the C API's `STMT_ATTR_CURSOR_TYPE`) is refused with error 1105 naming the cause. Results are sent whole.
- With Engine Routing on, a statement that is not a time-travel shape is prepared on MySQL itself and executed there with MySQL binding the arguments, as if the client were connected to it: the port never writes a forwarded statement out as text, so a write stores exactly the value the client bound. The prepare answer then carries MySQL's own parameter and column definitions, errors are MySQL's, and a forwarded result is streamed row by row in MySQL's own binary encoding. Each execution goes through the routing rules above with its own arguments (the plan is read with them bound); only an execution the rules send to the copy is written out, for the copy alone, and falls back to MySQL if the copy refuses it. An execution stays on MySQL when the copy would read it differently: the database changed since the statement was prepared, or a string argument spells a non-integer number (`'12.7'`, compared as a number on MySQL). A statement that reaches the plan step holds a second statement on the source, the `EXPLAIN` of itself, which counts toward the source's `max_prepared_stmt_count`. A statement is tied to the connection it was prepared on: once the port's connection to the source is lost, its executions fail with 2006 like everything else.
- On a MariaDB source, a client that understands MariaDB's own column annotations (a `JSON` column, which MariaDB stores as text) sees such a column as plain text through the port: the bytes are the same, the annotation is not relayed.

On the `_flashback` / `_snapshot` shapes a column list may replace `*` and the optional `TIMESTAMP` keyword may follow `AS OF` (Oracle / SQL Server convention):

```sql
SELECT id, email, name FROM _flashback.users AS OF TIMESTAMP '2026-05-02 10:00:00' WHERE id = 1;
```

The column list accepts bare identifiers only; backticks, schema-qualified columns (`users.id`), and aliases (`id AS user_id`) are not yet parsed and surface as `ER_PARSE_ERROR`. Names are matched without case, and so is the `WHERE` column. A column no recorded version of the table has is refused (`Unknown column`, error 1054; `42703` on the PostgreSQL port). One that some version had and the row did not have at that moment comes back as `NULL`: a column dropped before it or added after it.

On the MySQL port, a `BLOB`, `BINARY`, `VARBINARY`, `BIT`, spatial or `VECTOR` column of a `_flashback` or `_snapshot` answer arrives as a `LONGBLOB` in the binary character set, and each value is the bytes MySQL sends for it, so a connector returns `bytes` (or `byte[]`) in every row (#3740). A `BINARY(n)` comes at its full `n` bytes and a `BIT(m)` as its bytes, not as a number. The type is the one the column had at the `AS OF` moment. A `BIT` column whose width the schema snapshot did not record is still sent as text. `_diff` sends each row as JSON text, with these values in base64 and a `BIT` as a number.

For a **full-table** `SELECT *` (no column list), DBTrail unions the columns present across the reconstructed rows, so a column that existed at the queried time but was **dropped afterward** still appears — with its historical values — rather than being silently hidden by the current (narrower) schema. (The one exception is the uncapped streaming `_snapshot` path described below: it fixes the column set from the table's *current* schema before the first row is sent, so a since-dropped column is not surfaced there — the shim logs a warning naming the omitted column, and adding a `LIMIT` forces the buffered path that surfaces it.)

The WHERE column must match the table's primary key. A WHERE on a non-PK column is rejected with a parser error rather than silently returning the wrong row.

Single-row `_flashback` / `_snapshot` point-lookups cut at the **transaction boundary**, not the individual event: if the row's most recent change belongs to a multi-statement transaction whose other statements commit *after* the AS OF instant, that whole transaction is excluded and the row resolves to its state *before* it — never a half-applied image that never existed at any real instant. (Full-table `AS OF` still cuts per row; see the transaction-boundary note in `query-and-recovery.md`.)

`SHOW TABLES FROM _flashback / _diff / _snapshot` returns every table in the current schema that DBTrail has schema knowledge of (the newest snapshot per table, so PostgreSQL-source indexes — which record one table per snapshot — list all their tables too). A table that was since dropped at the source still appears: its indexed history remains queryable with `AS OF`. This lets an interactive `mysql>` session explore the virtual schemas:

```sql
USE myapp;
SHOW TABLES FROM _flashback;
```

`_diff` returns the full per-PK event history within the requested window — there is no implicit row cap. If a single hot row produced thousands of events, you'll get all of them in one response; if that's too much for one query, narrow the `BETWEEN` range.

`LIMIT <n>` bounds a full-table `AS OF` resultset (`SELECT * FROM _snapshot.orders AS OF '…' LIMIT 100`). It composes with a `WHERE` clause and a column list, and it is the quickest way to *browse* a large table: a `LIMIT` at or below the row cap lets the query succeed instead of tripping the cap. Rows come back in the merge's internal order (roughly primary-key order for `_snapshot`), **not** a sorted order — add your own `ORDER BY` downstream if you need one — and a `LIMIT n` can return fewer than `n` rows when some of the first `n` were deleted by the AS OF instant. A `LIMIT` never *raises* the cap.

Full-table `_snapshot` with **no** `LIMIT`, run over a live shim (`bintrail shim`, or the MySQL port of `bintrail-console router`), **streams** its resultset row-by-row over the wire and is **not** row-capped: the baseline flows through the merge cursor one row at a time, so peak memory is proportional to the rows *changed* since the baseline, not the table size: a multi-million-row table dumps without `ER_TOO_BIG_SELECT`. If the merge fails mid-stream, the connection receives an error packet in place of the next row (no clean end-of-result), so a failed dump is never mistaken for a complete one. The 100,000-row cap still applies to the binlog-only full-table `_flashback` path (whose fetch is buffered) and to any `LIMIT`ed query; exceeding it surfaces as `ER_TOO_BIG_SELECT` (code 1104) with a hint to add a `LIMIT`, narrow the AS OF range, or add a PK filter.

DELETE events are correctly suppressed — rows that did not exist at the AS OF instant don't appear in the resultset (same semantic as Oracle's `AS OF`). For ad-hoc filtering, joins, or aggregations, pipe the resultset to `duckdb`, `pandas`, or any tool that consumes a `SELECT *` stream — the shim deliberately stays a forensic point-lookup + full-table tool, not a SQL planner.

The shim resolves the row by replaying the relevant binlog events from your DBTrail MySQL index. If the timestamp falls outside the index's retention (because hourly partitions have been rotated to S3), the shim auto-discovers the Parquet archives via `archive_state` and merges results from both sources — same machinery `bintrail query` and `bintrail recover` already use.

---

## Troubleshooting

### `ERROR 1045: Access denied for user 'app_user'@'…'`

ProxySQL is rejecting your credentials. Confirm your app is connecting with the cleartext value of `mysql_password` from `shim.yaml`. If `shim.yaml` was edited, re-apply the ProxySQL config so the regenerated SHA1 reaches the live `mysql_users` table:

```sh
rm -f proxysql-setup.sql
bintrail proxysql-config --output proxysql-setup.sql
mysql -u admin -p -h 127.0.0.1 -P 6032 < proxysql-setup.sql
```

If the username comes through but the connection still fails, check `bintrail shim`'s log: it logs which usernames are in the allowlist at startup, and a connection from an unknown username is rejected.

### `_flashback.t doesn't exist` (or query goes to MySQL instead of the shim)

The query rule isn't matching. Inspect the routing:

```sh
mysql -u admin -p -h 127.0.0.1 -P 6032 \
  -e "SELECT rule_id, match_pattern, destination_hostgroup FROM runtime_mysql_query_rules WHERE rule_id BETWEEN 990001 AND 990006;"
```

You should see six rows targeting hostgroup 991 (one each for `_flashback.*`, `_diff.*`, `_snapshot.*`, the `/*+ DBTRAIL_AT=... */` hint-comment shape, `SHOW TABLES FROM` the virtual schemas, and the end-anchored bare `... AS OF '<ts>'` shape). If they're missing, re-apply `proxysql-setup.sql`. If they're present but the query still goes to MySQL, double-check that no operator rule with a smaller `rule_id` is intercepting `_flashback.*` first (ProxySQL evaluates rules in `rule_id` order). `bintrail doctor --proxysql-admin '<admin-dsn>'` runs the six-rules check for you (advisory `WARN` when any is missing or inactive).

Note this failure mode is only *visible* for the `_flashback.*`/`_diff.*`/`_snapshot.*` and bare `AS OF` shapes, which error out when misrouted to MySQL. The `/*+ DBTRAIL_AT */` hint form produces **no error at all** on the same misroute — MySQL treats the hint as unknown-and-ignorable and returns current data (see the warning under Step 6). If time-travel results ever look suspiciously like the present, check the rules above before trusting them.

### `connection refused` on the shim's port

`bintrail shim` isn't running, or it's listening on a different port than `shim.yaml`'s `listen` directive.

```sh
systemctl status bintrail-shim
ss -tlnp | grep 3308
```

If `bintrail-shim` is dead, `journalctl -u bintrail-shim -n 100` shows why. Common causes: missing or unreadable `shim.yaml`, missing `BINTRAIL_INDEX_DSN`, a `mysql_password` value that's not a valid YAML string (quote it).

### MySQL error codes the shim returns

The shim emits typed wire codes so ORMs and monitoring can distinguish *user input* errors from *server fault* errors — a 1105 spike no longer means "any time-travel query failed". Codes you may see:

- **1064 `ER_PARSE_ERROR`** — a query mentions `_flashback` / `_snapshot` / `_diff` but doesn't match any supported shape (missing `AS OF`, missing `BETWEEN`, missing `USE <db>`, unparseable timestamp). Same code MySQL itself returns for any SQL syntax error.
- **1235 `ER_NOT_SUPPORTED_YET`**: a non-virtual-schema query reached a shim that has no copy to run it on: the standalone `bintrail shim` (typically a direct connection to `:3308` bypassing ProxySQL; hostgroup routing is misconfigured), or the MySQL port for a server with no copy on local disk yet (its snapshots only read from S3 and not mirrored yet) or whose archive access is off (the message says which).
- **1526 `ER_NO_PARTITION_FOR_GIVEN_VALUE`**: two causes, distinguished by the message. Either the AS OF or BETWEEN range falls outside what this index retains (rotated out of MySQL with no archive coverage). Narrow the time range or check `archive_state` and the shim's `--allow-gaps` flag. Or a **`_snapshot`** query found the configured baseline unusable (single-row or full-table: no baseline snapshot at-or-before the AS OF instant; full-table only: a primary key the baseline merge can't canonicalize) and refused rather than return a partial table or call an existing row absent. Create or re-run `bintrail baseline` so a snapshot covers the AS OF, or query `_flashback` for a binlog-only view.
- **1045 `ER_ACCESS_DENIED_ERROR`** — credential mismatch (see the section above).
- **1317 `ER_QUERY_INTERRUPTED`** — the query exceeded `--query-timeout` (message names the flag), or its client disconnected / the shim shut down mid-query. Narrow the AS OF range, filter by PK, or raise the timeout.
- **1203 `ER_TOO_MANY_USER_CONNECTIONS`** — too many concurrent full-table time-travel queries; the query waited for a slot until `--query-timeout`. Retry later or raise `--max-fulltable-queries`.
- **1040 `ER_CON_COUNT_ERROR`** — the `--max-connections` cap was reached; the connection was refused before the handshake.
- **1104 `ER_TOO_BIG_SELECT`** — a buffered full-table query (`_flashback`, or any query with a `LIMIT`) returned more than 100,000 rows. Narrow the AS OF, add a `WHERE <pk> = <value>` to fall back to the point-lookup path, or query `_snapshot` without a `LIMIT`, which streams with no cap when a baseline source is configured.
- **1105 `ER_UNKNOWN_ERROR`** — real internal failure (DB timeout, archive S3 outage, build-resultset bug). This is the catch-all "the server is broken, retry" signal; persistent 1105s warrant inspecting the shim log.

### Time-travel query returns empty

Three causes produce an empty `_flashback` / `_snapshot` resultset:

1. The row had no event at-or-before the requested timestamp.
2. The latest event at-or-before the timestamp is a DELETE — the row did not exist at AS OF (Oracle `AS OF` semantic; matches the full-table path).
3. A coverage gap or archive-fetch failure under `--allow-gaps`. Without that flag the shim returns a typed MySQL error instead — `ER_NO_PARTITION_FOR_GIVEN_VALUE` (1526) for coverage gaps, `ER_UNKNOWN_ERROR` (1105) for archive-fetch failures — so on the default strict configuration the empty resultset never indicates a gap or an archive outage.

To distinguish cases 1 and 2, query `_diff` for the per-PK history: it returns every event (including the DELETE's `row_before`), so a row that was deleted produces at least one row in the diff resultset while a row that never existed produces zero. Or check the indexer is keeping up:

```sh
journalctl -u bintrail-stream -n 200
```

The DBTrail index retains the most recent hours via partition rotation; older data is in S3 (auto-discovered via `archive_state`). See [`docs/rotation-and-status.md`](rotation-and-status.md) for rotation and archive cadence.

### Operator already has users in hostgroup 990

`bintrail proxysql-config` scopes its DELETE to `mysql_users WHERE default_hostgroup = 990` — any pre-existing user in that hostgroup will be removed when the script is applied. If you have application users you want to keep separate from DBTrail-managed routing, place them in a different hostgroup before running the script. Hostgroup 990 is reserved for DBTrail; see the comment header at the top of the generated `proxysql-setup.sql` for the full list of resources the script manages.

---

## Limitations

- **Single source MySQL per shim.** The current `bintrail shim` is one-tenant-per-instance. If you have multiple source MySQLs you want time-travel SQL against, run one shim per instance with separate listen ports and separate ProxySQL hostgroups.
- **No certificate of your own on the shim port.** `bintrail shim` listens on `127.0.0.1:3308` by default and offers TLS only with a certificate it makes up at start, which no client can verify. If you need verified TLS between ProxySQL and the shim, use an `stunnel` sidecar; for clients, set up TLS on ProxySQL's frontend. The router's port takes a certificate of its own: see [TLS on the port](#tls-on-the-port).
- **`_snapshot` is baseline-aware; `_flashback` is binlog-only.** Start `bintrail shim` with `--baseline-dir <dir>` or `--baseline-s3 s3://bucket/prefix/` (the snapshots produced by `bintrail baseline`) to enable it. Both the **single-row** (`WHERE <pk> = <value>`) and **full-table** (no WHERE) `_snapshot` shapes then seed row state from the baseline at-or-before the AS OF instant and apply post-snapshot binlog events on top, so a row that existed at AS OF but was never touched within the retained binlog window still resolves, and full-table `_snapshot` returns the table's complete row state at AS OF (never-touched baseline rows, rows updated/inserted after the baseline, with rows deleted after it dropped). `_flashback` deliberately stays binlog-only (its full-table form returns only rows with binlog activity in the retained window), so the two schemas have distinct, observable semantics. With no baseline source configured, `_snapshot` degrades to the binlog-only `_flashback` behaviour (a `Debug` log notes the fallback). On the MySQL port of the web interface, a server with a local folder and an S3 destination is read folder first and bucket second: a moment older than the snapshots in the folder is answered from the bucket, by the process that serves the port (`bintrail-console router` in the compose stack, which needs the same S3 access as the daemon; if it cannot read the bucket the query fails with an error that names it). With a location configured and no snapshot of the table at or before the AS OF instant anywhere it reads (the instant is older than the oldest snapshot, or the table has no snapshot yet), both shapes refuse with error 1526 and do not answer from the recorded changes alone: a row that no recorded change touched would read as absent, and a table would come back partial. Until [#2678](https://github.com/dbtrail/dbtrail/issues/2678) the single-row shape answered from the changes alone in that case. The baseline match is supported for **integer, `YEAR`, `DECIMAL`/`NUMERIC`, string (`CHAR`/`VARCHAR`/`TEXT`/`ENUM`/`SET`), and `DATETIME`/`TIMESTAMP`/`DATE` PKs** (the shim pins the DuckDB session to UTC so temporal-PK matches resolve deterministically on any host timezone). **`FLOAT`/`DOUBLE`, `TIME`, `BIT`, `JSON`, and spatial PK types can't be matched against the baseline** (their round-trip between the stored key and the Parquet column is unverified, so the match is refused rather than risked), and neither can a table whose primary key can't be resolved from the indexed snapshot. **`BINARY`/`VARBINARY`/`BLOB` PKs are full-table only**: the full-table shape canonicalizes keys through the offline merge and handles them since [#1155](https://github.com/dbtrail/dbtrail/issues/1155), but the single-row shape has no width to pad a fixed `BINARY(n)` key to: that key is stored padded and captured stripped, so it keeps falling back to binlog-only for the whole family (a `Warn` notes it) rather than risk silently missing a row. Use `bintrail reconstruct --pk`, which reconciles both spellings, for a single binary-keyed row. The **single-row** shape still falls back to binlog-only in these cases (a `Warn` notes the unsupported PK type). The **full-table** shape does not: with a baseline source configured, it **refuses with `ER_NO_PARTITION_FOR_GIVEN_VALUE` (1526)** instead of silently returning a partial table (only rows with binlog activity in the window, indistinguishable from a complete one); the error message points at `_flashback` for a binlog-only view. Full-table `_snapshot` also refuses with the same code when **no baseline snapshot exists at-or-before the AS OF instant**: take a baseline covering that instant (`bintrail baseline`), or query `_flashback`. For tables keyed by an unsupported PK type, or to write the reconstructed table to mydumper-format files, use the offline `bintrail reconstruct` command (its full-table mode streams the window a page at a time and keeps a per-touched-row change map, warning past `--warn-event-threshold`; see [Memory Footprint](query-and-recovery.md#memory-footprint)). Full-table `_snapshot` with no `LIMIT` streams the reconstructed table row by row and is not row-capped; with a `LIMIT` it is buffered and bounded by the same row cap as `_flashback` (see the next limitation).
- **Full-table `_flashback`, and any `LIMIT`ed full-table query, is buffered.** These paths buffer up to 100,000 rows per query and surface overflow as `ER_TOO_BIG_SELECT` (1104). Full-table `_snapshot` with no `LIMIT` streams instead and has no row cap ([#998](https://github.com/dbtrail/dbtrail/issues/998), see [Step 6](#step-6--run-a-time-travel-query)); without a baseline source it degrades to the binlog-only path and the cap applies. PK-filtered point-lookups are unaffected.
- **`_snapshot` and `_flashback` take each row's latest change in binary log order.** That is commit order, not the time a change's statement started, so a row that two sessions changed at once (one waited on the other's row lock) comes back with the value the database holds ([#2156](https://github.com/dbtrail/dbtrail/issues/2156)). Where the index cannot show that order for some rows (see [query-and-recovery.md](query-and-recovery.md), "Most recent" is the order of the binary log), those rows are taken at their latest change by time and the result carries one warning: the client's "1 warning", and `SHOW WARNINGS` answers it with code 1105 and a text that starts with `order of changes unproven`. The single-row `_snapshot` read and both `_flashback` reads (one row or the whole table) take a row's changes in the same order, with the same warning where it cannot be shown. `AS OF` still selects changes by the time their statement started: a change that started before the instant and was committed after it is part of the answer, and with binary log order it is applied last. `_diff` lists a row's changes by statement time.
- **`_snapshot` refuses across a TRUNCATE/DROP/RENAME.** `TRUNCATE TABLE`/`DROP TABLE`/`RENAME TABLE`, MariaDB's `CREATE OR REPLACE TABLE`, an `ALTER TABLE` that drops, truncates or exchanges a partition ([#2632](https://github.com/dbtrail/dbtrail/issues/2632)), and MariaDB's `ALTER IGNORE TABLE` that adds a unique key or changes a column ([#2640](https://github.com/dbtrail/dbtrail/issues/2640)) emit no row events, so a baseline merge spanning one of these statements would silently resurrect pre-DDL rows as if they still existed at AS OF. Both the single-row and full-table `_snapshot` paths check `schema_changes` for such a statement between the baseline snapshot and AS OF, by its time and by its binlog position (a statement indexed late carries a time from before the snapshot, [#1912](https://github.com/dbtrail/dbtrail/issues/1912)), and return `ER_UNKNOWN_ERROR` (1105) naming the DDL type and timestamp instead ([#764](https://github.com/dbtrail/dbtrail/issues/764)); re-baseline the table after the DDL to resume. `_flashback` is unaffected: it never reads a baseline.
- **`_snapshot` and `_flashback` print a `FLOAT` and a `DOUBLE` cell as MySQL does** ([#2851](https://github.com/dbtrail/dbtrail/issues/2851)), one row or the whole table, from a snapshot row and from a recorded change alike, by the column's declaration in the schema snapshot in effect at the AS OF instant: six significant digits for a `FLOAT` (`0.1`, `0.333333`), the shortest exact text for a `DOUBLE` (`1e21`, `1e15`, `0.0000001`), `D` decimals for one declared `FLOAT(M,D)` or `DOUBLE(M,D)` (`0.10` in a `DOUBLE(10,2)`), and zeros on the left to the column's width with `ZEROFILL` (`0000000001.5` in a `FLOAT ZEROFILL`); compared with MySQL 8.0 on 5,500 values. A value is read at the type its column had when the change was recorded and printed by the type at AS OF, so after `ALTER TABLE ... MODIFY` from `FLOAT` to `DOUBLE` a `FLOAT` `0.1` recorded before reads `0.10000000149011612`, as MySQL holds it. A prepared statement gets the exact value (`0.3333333` for a `FLOAT` MySQL prints `0.333333`). A schema snapshot taken before column types were recorded has no declaration: such a column prints as one declared without digits, and the answer carries a warning (code 1105, read with `SHOW WARNINGS`) that names it; a table that is in no schema snapshot at all prints a recorded change's number as before, since nothing says the column is a `FLOAT` or a `DOUBLE`. Until then a `DOUBLE` `1e21` read `1000000000000000000000`, and a `FLOAT` from a snapshot `0.10000000149011612`. `_diff` keeps the JSON text of each change as recorded.
- **`_snapshot` and `_flashback` refuse a value an ALTER replaced with `?`.** An `ALTER TABLE` that narrowed a column's character set (utf8mb4 to latin1) under a non-strict `sql_mode` turns each character the new set cannot hold into `?` with no row events. `_snapshot` (one row or the whole table) and `_flashback` (one row or the whole table, and `_snapshot` with no snapshot location, which reads the same way) check every value they return from before that statement and returns `ER_UNKNOWN_ERROR` (1105) naming the column, the statement and both sets when one holds such a character; a value the new set holds, and a change to a wider set, answer as before ([#2735](https://github.com/dbtrail/dbtrail/issues/2735), details in [the reconstruction window](query-and-recovery.md#truncate--drop--rename-in-the-reconstruction-window)). ([#2750](https://github.com/dbtrail/dbtrail/issues/2750) for the single-row `_snapshot` and the reads from recorded changes alone; for those the refusal says the rows were rebuilt from their recorded changes alone and asks for a snapshot taken after the ALTER). A row rewritten after the ALTER, or deleted by AS OF, refuses nothing. A change it cannot check (another character set, a statement with no schema snapshot) is a `SHOW WARNINGS` note, code 1105.
- **`_snapshot` refuses when the source's binary log started again after the baseline.** Both `_snapshot` paths read the changes since the baseline from its binlog position. After a `RESET MASTER` (`RESET BINARY LOGS AND GTIDS`) or a failover to another server, every later change sorts before that position, so the answer would be the baseline's old rows. When the baseline records the newest change the index held (every snapshot written since [#2160](https://github.com/dbtrail/dbtrail/issues/2160)), the single-row and full-table paths run the same check as a snapshot update and return `ER_NO_PARTITION_FOR_GIVEN_VALUE` (1526), the code of the other unreadable-history refusals, with "the changes since the snapshot cannot be found by binlog position", "A new full snapshot is needed.", how to take one, and `_flashback` as the read that still answers (it reads by time) ([#2174](https://github.com/dbtrail/dbtrail/issues/2174)). The check asks one question of what the query reads: is there a change of this table, indexed after the baseline's mark, recorded between the earliest time the query reaches back to (an hour or more before the baseline) and AS OF, that sorts before the mark in the binary log? The query would drop such a change. A restart after AS OF, or one whose later changes touched only other tables, refuses nothing, so the history before it stays readable. Capture moving to another server refuses only when capture recorded the move after the baseline was taken and at or before AS OF (a new `server_uuid` at the same address, or a new server record on the way to the one capture reads now); with no record of when, it refuses. That record is the time capture noticed the new server, not the time of the switch: a failover while capture was behind, to a server whose files are numbered higher, is not seen. The first statement for a baseline and table reads that table's changes since the baseline once; later ones ask only about what was indexed since. Hours of the window that rotation already moved into Parquet archives are checked too ([#2186](https://github.com/dbtrail/dbtrail/issues/2186)), since the query reads them from the archives with the same position filter: an archive whose newest change was indexed at or before the baseline's mark is skipped (`archive_state` records it), and every other archive file of the window is read for this table, only the columns the question needs. A file found clean is not read again for the same baseline and table. An archive with no `archive_state` row is not checked: `bintrail archive reconcile --prune` removes the row of an archive whose file is gone from every backend, and from then on nothing records that the hour held a change. Not checked: a baseline without that record, which includes every snapshot made with the CLI `bintrail baseline` (only the web interface's and the daemon's snapshots and snapshot updates record it). A failed read of whether `bintrail index` wrote into the index is an error, not a skip. When the check cannot tell whether the binary log started again (`bintrail index` also wrote into the index; the event the baseline's mark names was deleted while older ones remain, as a restarted capture's cleanup does; the mark's id now names another event, after the index was rebuilt; the mark does not read; an archived hour of the window has no file the port can open), the statement answers as before and carries a warning that `SHOW WARNINGS` returns, code 1105, starting "binlog numbering not checked:" with the reason ([#2186](https://github.com/dbtrail/dbtrail/issues/2186)). The PostgreSQL wire front-end logs that note instead. The PostgreSQL wire front-end returns the same refusal with SQLSTATE `22023`, as for a coverage gap. `_flashback` is unaffected: it never reads a baseline.
- **No JOINs, aggregations, or non-PK WHERE filters inside the shim.** Run them outside on the resultset (`duckdb`, `pandas`, `awk`). The shim's job is to deliver correct historical row state; SQL execution against that state is the operator's tool of choice.
- **ENUM/SET labels are decoded with the snapshot in effect at each event.** Binlog row images store ENUMs as ordinals and SETs as bitmasks; the shim (and the web interface's Time-travel tab and `bintrail reconstruct`) map them back to labels using the schema snapshot whose capture time most recently precedes the event, so an enum reshaped between two events renders each event under its own definition. Remaining caveats: events older than the *first* snapshot decode with that first snapshot, and a change made between an ALTER and the next snapshot decodes with the pre-ALTER definition (stream mode auto-snapshots on DDL, so that window is normally seconds). An ordinal beyond the selected definition is returned as the raw number: the forensic ground truth, also visible in `bintrail query`'s JSON output, which is deliberately left unmapped.
- **ProxySQL itself is not provisioned by DBTrail.** `bintrail proxysql-config` only writes routing rules; you install and harden ProxySQL itself (admin password, frontend TLS, monitoring) using the standard ProxySQL docs.
- **The bare `AS OF` rule (990006) has a small residual false-positive surface.** The rule is end-anchored — only statements that *finish* with `AS OF '<text>'` route to the shim, so `AS OF` inside a string literal mid-query stays on passthrough (covered by an e2e guard test against real ProxySQL). The irreducible residue: a benign statement whose **final token** is a string literal of the exact form `AS OF '<text>'` would route to the shim and fail (the shim has no passthrough). If you hit that in practice, parenthesise or reorder the predicate — or delete rule 990006 from `mysql_query_rules` and use the `_flashback.`/hint forms instead. Note ProxySQL's `$` anchor assumes the default `re_modifiers` (CASELESS, no multiline); adding `GLOBAL`/multiline modifiers to the rule weakens the anchor to end-of-line.
- **The bare `AS OF` form is `*`-only and trailing-only.** Column lists stay on the `_flashback`/`_snapshot` virtual schemas, and the AS OF clause must end the statement (an AS-OF-before-WHERE variant would forfeit the end anchor — the false-positive defense above). The bare form rewrites to `_flashback` (binlog-only); for baseline-aware lookups use `_snapshot`.
