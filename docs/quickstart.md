# Command-line quickstart

To install DBTrail and run heavy queries from your mysql client, start at the
[start page](https://www.dbtrail.com/docs/quickstart/). It sets up the web
interface with the one-line installer.

This page is the command line's own quickstart: the `bintrail` binary, for
scripts, cron and systemd. It keeps every change on your MySQL server, before
and after, and writes the SQL that undoes the ones you didn't want.

The command line calls a snapshot a baseline. Commands and flags such as
`bintrail baseline` and `--baseline-dir` use that word, where the web
interface and the start page say snapshot. Both name the same thing: a full
copy of your tables at one moment, which `bintrail reconstruct` starts from to
rebuild a row or a table as it was.

---

## Prerequisites

- A MySQL **source** with `binlog_format = ROW` and `binlog_row_image = FULL`.
  (DBTrail's preflight checks this and shows the exact fix if it's missing.)
- A user on the source for DBTrail to read from. Create it on the source:

  ```sql
  CREATE USER 'dbtrail'@'%' IDENTIFIED BY <choose a password>;
  GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';
  -- Once per database to record (shop here). SHOW VIEW lets the dump copy views.
  GRANT SELECT, SHOW VIEW ON `shop`.* TO 'dbtrail'@'%';
  -- For the first copy of your tables (the baseline) and every later full
  -- read. A baseline is point-consistent by default, and that guarantee
  -- needs a lock. PROCESS lets the read wait until no long query runs, so
  -- the lock does not stop writes.
  GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'%';
  -- MariaDB and MySQL 5.7 have no BACKUP_ADMIN; run this instead:
  -- GRANT RELOAD, PROCESS ON *.* TO 'dbtrail'@'%';
  -- Managed MySQL (RDS, Aurora, Cloud SQL) and RDS for MariaDB: run this
  -- instead of GRANT RELOAD (snapshots pick the matching mode on their own):
  -- GRANT LOCK TABLES ON *.* TO 'dbtrail'@'%';
  -- On Amazon RDS or Aurora, also (the source check reads the binlog retention there):
  -- GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';
  ```

  DBTrail records the databases this user can read, so there is no list to
  type twice. A database created later is not recorded until you grant it
  and name it (`server edit --schemas`). `SELECT ON *.*` records every
  database with no list, those created later too, and also lets this user
  read the `mysql` schema, password hashes included.

  Put a password of your own in quotes where it says `<choose a password>`.
  As written, MySQL refuses the line on purpose, so no user is ever created
  with a password copied from this page. The web interface's + Add server form
  fills in a generated one for you.
  On MariaDB or MySQL 5.7, run the `CREATE USER` line on its own first and
  check it worked: there, a `GRANT` to a user that does not exist can create it
  with no password.

  If a snapshot fails with `Plugin caching_sha2_password could not be loaded`:
  this happens with the `bintrail-console` Docker image on arm64 hosts (Apple Silicon,
  AWS Graviton), in every version up to and including 0.90.0. Upgrade to a
  version after 0.90.0. Until you can, add the missing library to the image
  with a Dockerfile of your own and run that image instead:

  ```dockerfile
  FROM ghcr.io/dbtrail/bintrail-console:0.90.0
  USER root
  RUN apt-get update && apt-get install -y --no-install-recommends libmariadb3
  USER bintrail
  ```

  The second option, for MySQL 8.0 and 8.4 sources, is to create the user with
  `IDENTIFIED WITH mysql_native_password BY <choose a password>`. MySQL 8.4
  ships that plugin turned off (start the server with
  `mysql_native_password=ON`). MySQL 9.7 no longer has the plugin at all, so
  there use the upgrade or the Dockerfile above.

  `RELOAD`/`BACKUP_ADMIN` let the baseline dump take a point-in-time snapshot.
  **On managed MySQL (RDS, Aurora, Cloud SQL), `BACKUP_ADMIN` cannot be granted**, so grant `LOCK TABLES` instead (and, on RDS and Aurora, `SELECT` on `mysql.rds_configuration`). Snapshots then use `lock-all` on their own (an Amazon RDS or Aurora host name picks it, and a refused default is retried once with it): equally point-consistent, and the mode mydumper itself names for RDS. `BASELINE_LOCK_MODE` in `.env` only overrides that choice. If you would rather grant nothing extra on a self-hosted source, `BASELINE_LOCK_MODE=safe-no-lock` never writes a torn snapshot, but it refuses on a write-active source.
  `REPLICATION SLAVE`/`REPLICATION CLIENT` drive the binlog stream; `SELECT` and
  `SHOW VIEW` on each recorded database let DBTrail snapshot the schema and copy
  the tables and their views. DBTrail never writes to or locks the source.
  (Each privilege, and what granting every database costs:
  [streaming.md](streaming.md#the-source-mysql-user).)

Works with self-managed MySQL **and** managed services (RDS, Aurora, Cloud SQL):
DBTrail streams over the replication protocol and never needs the binlog files on
disk.

---

## Capture changes

Install the `bintrail` binary (see [Install](install.md)) and set shorthands
for your two DSNs:

```sh
export SRC="dbtrail:<your password>@tcp(127.0.0.1:3306)/"   # source MySQL
export IDX="root:secret@tcp(127.0.0.1:3306)/binlog_index"   # the index
```

> The example points both DSNs at one host for brevity. In production, run the
> index on a **separate** MySQL instance. Co-locating it on the source means a
> source-disk failure takes the index down with it. See
> [Deployment](./deployment.md#separate-server-recommended).

**Start capturing changes.** One command runs the preflight, creates the index,
snapshots the schema, and streams in real time (and rotates old partitions
hourly):

```sh
bintrail up --source-dsn "$SRC" --index-dsn "$IDX"
```

It keeps running (leave it in its own terminal or run it under systemd) and
resumes from its checkpoint on restart. Want to check prerequisites on their own
first? Run `bintrail doctor --source-dsn "$SRC" --index-dsn "$IDX"`.

**Query what changed** (in another terminal):

```sh
bintrail query --index-dsn "$IDX" --schema mydb --table orders \
  --since "2026-02-19 14:00:00"
```

Useful filters: `--event-type DELETE`, `--pk 12345`, `--changed-column status`,
`--until "..."`. Add `--format json` to see full before/after values.

**Undo it.** Generate reversal SQL, review, then apply it yourself:

```sh
bintrail recover --index-dsn "$IDX" --schema mydb --table orders \
  --event-type DELETE --since "2026-02-19 14:00:00" --until "2026-02-19 14:05:00" \
  --output recovery.sql

cat recovery.sql                 # always review before applying
mysql -u root -p mydb < recovery.sql
```

The script is wrapped in `BEGIN`/`COMMIT` and reverses events most-recent-first.
DBTrail never applies it for you. Check progress any time with
`bintrail status --index-dsn "$IDX"`.

> Same query + recover screens, read-only, without the full stack:
> `bintrail-console serve --index-dsn "$IDX"`.
>
> **Backfilling history** from binlog files already on disk (self-managed MySQL
> only): `bintrail index --index-dsn "$IDX" --source-dsn "$SRC" --binlog-dir
> /var/lib/mysql --all`. See [Indexing](./indexing.md).

---

## Next Steps

| Want to... | Read... |
|---|---|
| Browse changes and generate undo SQL from a browser | [Web interface](./console.md) |
| Time-travel: reconstruct full rows as of a point in time | [Dump and Baseline](./dump-and-baseline.md), or the compose [`baseline` profile](./docker.md#baselines-and-time-travel-the-baseline-profile) |
| Use RDS, Aurora, or Cloud SQL | [Streaming](./streaming.md) |
| Understand the query and recovery options in depth | [Query and Recovery](./query-and-recovery.md) |
| Prove a recovery would actually reproduce the source | [Verify recoveries](./verify.md) |
| Archive old events to S3 before dropping | [Rotation and Status](./rotation-and-status.md#archiving-partitions-to-parquet) |
| Plan disk space for the index MySQL | [Capacity Planning](./capacity.md) |
| Use AI (Claude) to investigate changes | [MCP Server](./mcp-server.md) |
| Set up cron, systemd, Docker | [Guide](./guide.md) |
| Understand server identity | [Server Identity](./server-identity.md) |
