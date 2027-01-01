# PostgreSQL as a source

bintrail can capture from a **PostgreSQL** server while the index database stays
MySQL. PostgreSQL capture lives in its own binary, **`bintrail-pg`**.
Capture is type-faithful,
replication-slot/WAL-retention-monitored, and
DDL-drift-safe, all verified end-to-end against real PostgreSQL (15–18 in CI)
and smoke-validated on managed PostgreSQL (RDS / Aurora). It still has
documented limitations (below) — notably whole-table time-travel in the shim
and full-table `reconstruct` to a mydumper dump, which stay out of scope for
PostgreSQL — so read them before pointing it at production.

**Scope:** PostgreSQL is supported as a **source** (the database you capture
changes from). The **index** — where bintrail stores the indexed events — stays
**MySQL** (one index schema for every source family). Pointing the index at
PostgreSQL is not supported.

**Nothing is installed in your PostgreSQL server.** bintrail-pg connects as an
ordinary logical-replication **client** using PostgreSQL's built-in `pgoutput`
plugin. It does **not** install an output plugin, a `CREATE EXTENSION`, an
event trigger, or any other server-side component. You create one publication
(and set `REPLICA IDENTITY FULL` on the tables to capture); bintrail reads, and it never
writes to your source.

---

## Requirements at a glance

| On the PostgreSQL source | Required? | Notes |
|---|---|---|
| **PostgreSQL 15+** | Yes (declared) | 15/16/17/18 tested in CI. 13 and 14 may work but are past end of life, best-effort only. On 18, a table with a `VIRTUAL` generated column cannot be at `REPLICA IDENTITY FULL`, so it cannot be captured, and a table with a `STORED` one needs `publish_generated_columns = stored` on the publication to be ([why](#3-set-replica-identity-full-on-every-captured-table)). |
| **`wal_level = logical`** | **Yes** | Server-wide; needs a **restart**. Validated at startup — bintrail-pg refuses to start otherwise. |
| **A role with `REPLICATION`** | **Yes** | Used for the replication stream and to create the slot. |
| **`REPLICA IDENTITY FULL`** on every captured table, and on each partition of a partitioned one | **Yes** | A table that is not at `FULL` is not captured, while the other tables are. `doctor` fails on it with the statement to run, and a server is not added or started until it is fixed ([details](#3-set-replica-identity-full-on-every-captured-table)). |
| **A replica identity that holds the primary key** | **Yes** | True of every table left at PostgreSQL's default. A table set to `REPLICA IDENTITY USING INDEX` on an index that leaves a primary-key column out is not captured: `doctor` fails on it with the statement to run, and a server is not added or started until it is fixed. A capture that is already running skips that table while the other tables go on. |
| **Primary keys that are not `DEFERRABLE`** | **Yes** | The copy is kept by key, and a deferrable key lets two rows share one inside a transaction. `doctor` fails on a table with one (a server is not added or started with it). Capture itself never refuses to start over one: when it starts and each time PostgreSQL describes a table, it skips that table and captures the others. `server add` and the web interface's Start run `doctor` first, which is why they wait for the key to be fixed. See [the limit](#3-set-replica-identity-full-on-every-captured-table). |
| **A `PUBLICATION`** covering those tables | **Yes — you create it** | bintrail-pg validates it exists and covers your tables; it does **not** create it. |
| **A replication slot** | No, created for you | bintrail-pg creates the logical slot on first run and reuses it on restart. To keep it through a failover, see [below](#keeping-the-slot-through-a-failover). |
| `max_replication_slots` ≥ 1, `max_wal_senders` ≥ 1 | Yes | Defaults (10) are usually fine. A slot consumes one of each. |
| **`max_slot_wal_keep_size`** set (not `-1`) | **Strongly recommended** | The production safety valve (PG 13+). Left unlimited (`-1`, the default), a stalled slot pins WAL until the source disk fills — an outage. Set a bound (e.g. `'10GB'`); `bintrail-pg doctor` WARNs while it's unlimited. See [the slot section](#5-the-replication-slot--created-for-you). |

The index MySQL has the same requirements as for any source — see
[Streaming → index requirements](streaming.md).

---

## Install

DBTrail captures PostgreSQL in the same `bintrail-console watch` stack the
[Compose quickstart](install.md) stands up, in an installation of its own: an
installation serves PostgreSQL servers, or MySQL and MariaDB servers, not both
([one database family per installation](install.md#one-database-family-per-installation)).
There are two ways in: the **web interface** (recommended: zero binaries to place)
or the standalone **`bintrail-pg`** binary (for an existing index or a headless
CLI deployment).

### The web interface: "+ Add server" (recommended)

Install DBTrail with the installer for PostgreSQL servers, which sets up the
same [Docker Compose stack](install.md) and prints the next steps for
PostgreSQL:

```bash
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-postgres.sh | sh
```

No Docker on that machine? On Ubuntu 22.04 or 24.04, Debian 12, Amazon Linux 2023, or
RHEL, Rocky Linux or AlmaLinux 9, this
installs DBTrail as system services instead, and sets up its own history store;
there is nothing to prepare ([what it puts where](./install.md#install-on-a-linux-server-without-docker)):

```bash
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo DBTRAIL_FOR=postgres sh
```

The steps below are the same, with `sudo dbtrail` for the commands.

Do the [source-side setup](#postgresql-side-setup) below first, then:

1. Open the web interface (**http://127.0.0.1:8090**) and sign in.
2. **+ Add server** → **Open the full form** (the link at the foot of the
   Connect screen) → set **Source type** to **PostgreSQL**. The PostgreSQL-only
   fields appear: **Database**, **Replication slot**, and **Publication**.
3. Fill in host, port, user, password, the database, the slot name (created for
   you on first run), and the publication (the one you created above).
   Optionally restrict **Schemas**.
4. **Save.** DBTrail provisions a dedicated MySQL index for that source and
   starts capturing **in-process** (the daemon runs the same PostgreSQL
   preflight as `bintrail-pg doctor` — `wal_level`, publication coverage,
   replica identity, slot health — and surfaces any failure as a
   remediation card; a table that is not at `REPLICA IDENTITY FULL` is a
   failure, and the server is not added until it is fixed). Capture resumes
   automatically on restart.

The form also holds one box, ticked on a new server: **Let the PostgreSQL port
send to this PostgreSQL, read-only and as the source user above, a SELECT the
copy does not answer**. It is the question `server add` asks on a terminal
([forwarding with the capture account](#forwarding-with-the-capture-account)).
Leave it ticked: without it, or a forwarding user of its own, the
[PostgreSQL port does not serve the server](#the-port-serves-a-server-only-when-it-can-forward).
Unticking it later (**Servers**, **Edit**) takes it back.
No second role is needed for it. A forwarding user of its own, for a port that
should send more than that, is behind **Advanced: use a separate forwarding
user** in the same form.

From a terminal, the same thing is one command (the publication is the one
you created above; the slot is created for you and named `bintrail_<database>`
unless you give `--slot`):

```bash
dbtrail server add --flavor postgres -h pg1.example.com -u dbtrail -p -d shop --publication bintrail_pub
```

It runs the same checks and saves nothing until they all pass. Without a block
to paste, each check that fails is printed with its fix. After a failure it also
prints, when the block can fix something, on PostgreSQL 15
and later, **one block to paste** in bash or zsh, made from what it read in this
database, where `PGHOST`, `PGPORT`, `PGUSER` and `PGPASSWORD` reach the server
as a superuser, or as the owner of the schemas and tables with `CREATE` on the
database. Paste it soon: if the schema or the publications changed, run the
command again instead. DBTrail runs none of it: it only
reads the catalog. The block holds only:

- the missing `GRANT USAGE` on each schema and `GRANT SELECT` on each table for
  the role DBTrail connects as;
- `ALTER TABLE ... REPLICA IDENTITY FULL`, one table and partition at a time,
  each waiting 3 seconds at most for its lock;
- last, the publication, if it does not exist. If an earlier statement stopped,
  it is not made: paste the block again, every statement can be repeated;
- `ALTER SYSTEM SET wal_level = 'logical'` on your own server, if the rest ended
  well (it takes a superuser). The restart is yours. On a managed PostgreSQL it gives a link instead.

It never changes a publication that exists, and it leaves a table out, with a
note that says why, when putting it at `FULL` could stop your application's
`UPDATE` and `DELETE` or change what another reader receives: a table another
publication has, one published with a column list or a row filter, a generated
column on PostgreSQL 18, a `DEFERRABLE` primary key, table inheritance, a
partitioned table with no primary key or with an unlogged partition,
one `--schemas` takes in part, and a name that cannot be pasted. Tables created
later, unlogged ones and those of extensions are not in the publication. A
logical slot of the database that does not use `pgoutput` gets a note.

With a block, the answer is short: what the checks that ran found missing, one
line each, how many checks could not run yet (with `wal_level` off, most of
them: the next time can find more), the notes, and the block. A finding the
block does not fix, or may not, is printed whole, with its own fix, and so is a
warning. `-v` prints every check and its fix. The command exits 1 and nothing is saved, and all of it, up to the
last line, goes to standard output.

`--flavor postgres` has to be said: the question
DBTrail asks an address to learn what answers there is in MySQL's protocol.
What it prints at the end is the `psql` line for the PostgreSQL port, with the
port's password when this was the first server.

Once the server is added, on a terminal, the command asks one question: may
the PostgreSQL port send to your PostgreSQL, read-only, a `SELECT` whose every
table is a table of the copy, as the role DBTrail already connects with, when
the copy does not answer it
([forwarding with the capture account](#forwarding-with-the-capture-account))?
Enter is yes. Without a terminal (a script, or the Docker `dbtrail` command,
which sends the option file on standard input) nothing is asked and the answer
is no, and the command says so and how to turn it on, unless
`--capture-account` or this line in the option file says yes:

```ini
[dbtrail-forward]
capture-account = yes
```

`--no-capture-account` (or `capture-account = no`) says no. `capture-account`
alone on its line is yes, as an option alone is in MySQL, even with a comment
after it; `capture-account =` with nothing after it says nothing. With no, and
no forwarding user of its own, the
[PostgreSQL port does not serve the server](#the-port-serves-a-server-only-when-it-can-forward);
`bintrail-console server forward-user <server> --capture-account` turns it on
later.

To let the port read more than that, give the server a
[forwarding user](#transactions-on-the-source-the-forwarding-user) of its own:
`--forward-user <role>` on the command line (its password is asked for), or
`user` and `password` under `[dbtrail-forward]` for a script. The question is
then not asked. `--no-forward` forwards nothing and asks nothing.

What is refused when a forwarding user is saved: the role DBTrail captures
with, an empty password, and a source the account cannot be laid over (one
reached through a socket directory, or whose URL names its user or host as a
parameter). The server then stays added and recording, the command says why
and exits 1, and `dbtrail server forward-user` sets it once that is fixed. No
login is tried with the role when it is saved, by `server add` or by
`server forward-user`: a wrong password, or a role that cannot log in, shows
with the first statement the port sends to your PostgreSQL. To check it, run
`BEGIN; SELECT 1; COMMIT;` through the PostgreSQL port, once the first copy is
ready.

The **index stays MySQL**; only the *source* is PostgreSQL. The source type is
fixed once saved — to change a server's capture engine, delete and re-create it.
The form lives in `bintrail-console watch` (the Compose default); the read-only
`serve` mode browses an existing PostgreSQL-sourced index but does not add
sources.

### Standalone binary / image

Prefer a headless deployment, or capturing into an index you already run?
`bintrail-pg` ships as its own artifact alongside the core `bintrail` binary.

**Docker image:**

```bash
docker pull ghcr.io/dbtrail/bintrail-pg:latest
docker run --rm ghcr.io/dbtrail/bintrail-pg:latest --version
```

**Linux packages** (`.deb` / `.rpm`, amd64 + arm64) are attached to every
[release](https://github.com/dbtrail/dbtrail/releases) as `bintrail-pg_*`:

```bash
# Debian/Ubuntu
sudo dpkg -i bintrail-pg_*_linux_amd64.deb
# RHEL/Fedora
sudo rpm -i bintrail-pg_*_linux_amd64.rpm
```

**From source:**

```bash
git clone https://github.com/dbtrail/dbtrail && cd dbtrail
make build-pg        # produces ./bintrail-pg (requires CGO — DuckDB is embedded)
```

`bintrail-pg` carries the PostgreSQL capture command (`stream`) plus the shared
read/recovery commands (`query`, `recover`, `reconstruct`, `status`, `shim`) —
the same ones the core binary exposes, working over the same index.

---

## PostgreSQL-side setup

Run these once on the source, as a superuser (or the managed-database master
user). The examples use a database named `shop` whose tables are in the
`public` schema, which is where PostgreSQL puts a table created without a
schema name. Replace `shop` with your database and `public` with the schema
your tables live in (`\dt *.*` in `psql` lists them with their schema).

### 1. Enable logical decoding (`wal_level = logical`)

Logical replication is impossible without it, and bintrail-pg refuses to start
if it is not set.

```sql
SHOW wal_level;        -- want: logical
ALTER SYSTEM SET wal_level = 'logical';
-- wal_level only takes effect after a RESTART (not a reload):
--   self-hosted:  restart the postgres service
--   managed (RDS/Aurora/Cloud SQL): set it in the parameter group and reboot
```

While you are there, make sure there is slot/sender headroom (defaults are
usually fine; a slot uses one of each):

```sql
SHOW max_replication_slots;   -- ≥ 1
SHOW max_wal_senders;         -- ≥ 1
```

### 2. Create a replication user

bintrail-pg connects with a role that has the **`REPLICATION`** attribute (this
is what lets it open a replication connection and create the slot). It only ever
reads.

```sql
CREATE ROLE dbtrail WITH LOGIN REPLICATION PASSWORD <choose a password>;
GRANT CONNECT ON DATABASE shop TO dbtrail;
-- Connected to shop: the first copy of the tables reads them.
GRANT SELECT ON ALL TABLES IN SCHEMA public TO dbtrail;
```

Put a password of your own in quotes where it says `<choose a password>`. As
written, PostgreSQL refuses the line on purpose, so no role is created with a
password copied from this page.

- The role does **not** need to be a superuser.
- **Capturing changes needs no `SELECT`**: logical replication delivers the
  row data over the WAL. **The first copy does.** It reads every table of the
  publication with `COPY (SELECT ...)`, as this role, so without `SELECT` it
  would stop with `permission denied for table ...` (`42501`). `server add`
  checks it (**Read access to the published tables**) and warns about a role
  that cannot read one of them, showing the `GRANT` to run; DBTrail grants
  nothing by itself. It is a warning: the server is added and its changes are
  recorded, since that needs no `SELECT`. The copy is what is refused. A
  snapshot asks before it starts, and stops with the same statement before
  the slot or any file is created, until the permission is there. That also
  covers a table added to the publication later, which is read in full once,
  and a permission taken away since the server was added.
- **Disk for the first copy.** It is written into the server's Local folder as
  compressed Parquet. Before it starts, DBTrail compares the tables' size
  with the free space there: it refuses below 1 GiB free and warns below 1.3×
  the tables' size. See
  [Disk for a PostgreSQL snapshot](capacity.md#disk-for-a-postgresql-snapshot-the-snapshot-folder-is-the-one-that-fills).
- `GRANT SELECT ON ALL TABLES IN SCHEMA` covers the tables that exist when it
  runs. For the ones created later, run once
  `ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO dbtrail;`
  as the role that creates them: default privileges apply only to tables that
  role creates.
- For a schema other than `public`, the role also needs
  `GRANT USAGE ON SCHEMA <schema> TO dbtrail;` (every role has it on `public`
  by default).
- It also reads system catalogs (publications, replica identity, primary
  keys), which any role can read by default.
- **Managed PostgreSQL:** the master user already has the replication privilege
  (e.g. AWS grants `rds_replication`); you can capture as the master user, or
  create a dedicated role and grant it the provider's replication role
  (`GRANT rds_replication TO dbtrail;` on RDS/Aurora). See
  [Managed PostgreSQL](#managed-postgresql) below.

### 3. Set `REPLICA IDENTITY FULL` on every captured table

By default PostgreSQL puts only the **primary-key** columns of the earlier row
in the WAL for an `UPDATE` or a `DELETE` (`REPLICA IDENTITY DEFAULT`).
`REPLICA IDENTITY FULL` makes it log the whole earlier row, including a large
value stored out of line that the `UPDATE` did not touch. **DBTrail captures a
table only at `REPLICA IDENTITY FULL`.**

```sql
ALTER TABLE public.orders    REPLICA IDENTITY FULL;
ALTER TABLE public.customers REPLICA IDENTITY FULL;
-- repeat for every table you want to capture
```

It costs WAL: the table then logs the whole earlier row for every `UPDATE` and
`DELETE`. `FULL` needs no primary key. For a partitioned table,
`REPLICA IDENTITY` is set **per partition**: the statement on the parent does
not reach its partitions, and the parent and each partition need it. `doctor`
lists them.

A table that is not at `FULL` (at `DEFAULT`, `USING INDEX` or `NOTHING`, or a
partitioned table with a partition that is not) does **not** stop capture,
because one such table would otherwise stop every other table with it.
Instead:

- **Its changes are not captured**, its `INSERT`s included. They are dropped,
  never stored with part of the earlier row, and each one is counted.
- **The other tables keep being captured** normally.
- **`doctor` fails** on it, under **REPLICA IDENTITY FULL**, with one
  `ALTER TABLE` per table and partition (the first twenty, with a count of the
  rest). `server add` and the web interface's Start run `doctor` first, so a
  server is not added or started while one such table is in the publication.
  A capture that is already running, or that the daemon resumes when it
  restarts, goes on and skips the table alone.
- **The log says so**, once when capture starts and once each time PostgreSQL
  describes the table, with the exact statement to run, for example:

  ```
  level=WARN msg="pgcapture: table is not at REPLICA IDENTITY FULL; its changes are NOT captured (each one is counted as skipped in capture health) until it is, the other tables keep flowing. Run the statement in fix: capture of the table starts by itself at its next change, with no restart; the changes skipped before it are missing from the copy until the table's next full read, and from history for good. On PostgreSQL 18 run `bintrail-pg doctor` first: with a generated column that the publication does not publish, PostgreSQL refuses UPDATE and DELETE on a table at FULL" table=public.rf_def replica_identity="'d' (default: primary key only)" fix="ALTER TABLE \"public\".\"rf_def\" REPLICA IDENTITY FULL"
  ```

- **`status` shows capture as DEGRADED** under the reason
  `replica_identity_not_full` and names the table. The count is kept across
  restarts.
- **The web interface's Status page** lists the table in red, among the
  tables `NOT captured`.
- **After you run the `ALTER TABLE`**, PostgreSQL describes the table again
  before its next change, and capture of it resumes by itself, with no
  restart. For a partitioned table that happens once PostgreSQL describes it
  with every partition at `FULL` (before the first change made after the
  statement in the partition the change is in, and at the latest when capture
  restarts). Changes made before the `ALTER` stay missing: PostgreSQL re-sends
  them exactly as they were written, so they are skipped again on every
  re-read. The table's next full read brings its copy up to date; its history
  of that stretch stays missing, so nothing in it can be queried or undone.
- **A table put back at `DEFAULT` while capture runs** is skipped from its
  next change on, the same way, and resumes when it is at `FULL` again.
- **Its copy stays as the last update left it.** Once capture has dropped a
  change of the table made after its rows were last read from the source, a
  scheduled update of the server's snapshot brings the other tables up to date
  and publishes this one as the same file, with its footer: never rebuilt
  from the index, which misses the dropped changes. Whether a table's copy
  holds every change since its rows were read is decided from that footer,
  against the capture's record of dropped changes: by WAL position for a file
  that is a full read of the source, and, for a file an update built, by the
  time of its last read of the source, with a five-minute margin toward
  refusing (an update's floor can be past a drop the capture had not saved
  yet, and the two times come from two clocks). So the readers that ask it
  (fresh mode, the PostgreSQL port, reads at a past moment, `verify`) do not
  take such a table as current. Where it shows: the daemon logs a warning
  for each such table (`table published as its last read left it, not
  brought up to date`, with why), and the Status page lists it among the
  tables NOT captured.
  The snapshot pages still count it among the tables reused unchanged, and
  show it as `reused unchanged`. Fresh mode leaves it out, and statements on it read the
  copy as of that file (a server's lag limit, `max_behind_source_seconds`,
  sends them to the source when that is too old); with a forwarding user the
  PostgreSQL port sends them to the source (`table_not_captured`).
  This rests on the capture's record of dropped changes, which is saved with
  its checkpoint. Until the next checkpoint (0.3 s on a healthy capture, in
  one measurement) a table can still read as current. A capture that has
  saved its state and then cannot save it again keeps its later drops in
  memory only, so the PostgreSQL port stops trusting the record once that
  goes on for more than a minute while your PostgreSQL writes (see
  [When capture stops saving its state](#when-capture-stops-saving-its-state)).
  Where the file cannot be published again as it is (a snapshot read from S3,
  or with `--baseline-carry-forward-unchanged` off), the update is refused for all the
  tables (`refused-gap`, naming the table). A full read brings the copy up to
  date.
- **A read of one of its rows at a past moment is refused**: single-row
  `reconstruct` (the command line, the MCP tool, the web interface) and, on
  the PostgreSQL port, `AS OF`, `_snapshot` and `_flashback`. The refusal names
  the table, why, and what to run, for example:

  ```
  a read of public.pgrf_def at a past moment is refused: capture dropped changes of public.pgrf_def (replica_identity_not_full) since its rows were read from the source: replica identity 'd' (default: primary key only); DBTrail captures a table only at REPLICA IDENTITY FULL; fix: ALTER TABLE "public"."pgrf_def" REPLICA IDENTITY FULL. What DBTrail holds of the table misses those changes, so the row it would show could be wrong. Fix the table on the source (for a table that is not at REPLICA IDENTITY FULL: ALTER TABLE "public"."pgrf_def" REPLICA IDENTITY FULL), then take a full read of it: a moment after that full read can be read
  ```

  The capture's record keeps only its newest drop, so a moment before the
  first dropped change is refused as well. `_flashback` reads the recorded
  changes alone, with no snapshot, and stays refused for such a table.
  `verify` of the table, against the source and between two snapshots,
  reports it as not compared, with the same reason. `reconstruct --baseline-only` reads the snapshot alone: it
  is checked the same way when `--index-dsn` is given, and says it was not
  checked, and reads it, when no index is given, the one given cannot be
  read, or it is not this PostgreSQL capture's.
- **A table created in a `FOR ALL TABLES` publication** (or in a schema a
  `FOR TABLES IN SCHEMA` publication covers) starts at PostgreSQL's
  `REPLICA IDENTITY DEFAULT`: it is not captured until you run
  `ALTER TABLE ... REPLICA IDENTITY FULL` on it. Run it right after the
  `CREATE TABLE`, before its first rows, and nothing of it is missed.

> This is the direct counterpart of the MySQL/MariaDB `binlog_row_image = FULL`
> requirement.

**Upgrading from 0.138.0.** Version 0.138.0 captured a table that was not at
`FULL`, with the earlier row of each `UPDATE` and `DELETE` holding the key
only. From this version on such a table is not captured, and `doctor` fails on
it. What that means for a server that has one:

- The capture keeps running after the upgrade and takes the other tables. The
  table's changes from the upgrade on are skipped and counted, and `status`
  shows capture as DEGRADED under `replica_identity_not_full`.
- What 0.138.0 recorded of the table stays in its history, and undo still
  refuses its `UPDATE`s and `DELETE`s (`cannot undo a change in ... because the
  table was not at REPLICA IDENTITY FULL when the change was captured`).
  `verify` stops on those changes too; that does not mean the data is wrong.
- Its copy is not brought up to date from the index any more (see the list
  above): fresh mode leaves the table out, scheduled updates publish it as
  the last update left it, and a read of one of its rows at a past moment is
  refused.
- To capture it again, run the `ALTER TABLE` that `doctor` prints, then a full
  read of the table, so its copy holds the changes skipped in between.
- A server that is stopped cannot be started from the web interface while
  `doctor` fails on such a table: fix the table first, or take it out of the
  publication.

**A partitioned table published through its parent**
(`publish_via_partition_root`) is described to capture as the parent, and
PostgreSQL labels the earlier row of each change by the parent's setting,
whatever the partition the change was made in logged. When PostgreSQL
describes the table, capture reads from the catalog whether it is partitioned
and the identity of each partition, and captures the table only when the
parent and every partition are at `FULL`. The read takes no lock on any
partition, so a `VACUUM FULL` or a rewriting `ALTER` of one does not hold
capture up. Two things follow from reading today's catalog:

- An earlier row labelled whole is stored whole only when **none of its
  columns arrives empty**; one that holds an empty column is stored with its
  key only, and undo refuses that change. The reason: a change made in a
  partition before it was put at `FULL`, and read by a capture that was behind,
  arrives labelled whole and holding its key alone. **The cost**: a row of a
  partitioned table that really holds a NULL in some column is stored that way
  too, though its partition is at `FULL`. Nothing wrong is stored: NULL is
  never written where PostgreSQL did not send a value. A table that is **not**
  partitioned is not affected: its earlier rows are whole, NULLs included.
- A change whose earlier row arrives with its key only, or with none (an
  `UPDATE` made in such a partition before it was put at `FULL`), is skipped
  and counted under `replica_identity_not_full`, as for a table below `FULL`.

If the catalog read fails or times out, capture goes on and reads that table's
earlier rows as above; after a failed read it does not ask for any table's
partitions for a minute (one attempt a minute for all tables, each of three
seconds at most), and the log says so once, with the cause. If the catalog
then answers that a partition is not at `FULL`, the table is skipped from
there on.

> **PostgreSQL 18 and generated columns: read this before you set `REPLICA IDENTITY FULL` or create the publication.**
> On PostgreSQL 18, a table that is at `REPLICA IDENTITY FULL`, belongs to a
> publication, and has a generated column that the publication does not
> publish **refuses every `UPDATE` and `DELETE`**, from your own application
> too, with `Replica identity must not contain unpublished generated columns`.
> `INSERT` still works. It takes effect the moment both settings are in place,
> whether or not DBTrail is running.
>
> Find your generated columns first:
>
> ```sql
> SELECT c.relnamespace::regnamespace AS schema, c.relname AS "table", a.attname AS "column",
>        CASE a.attgenerated WHEN 's' THEN 'STORED' ELSE 'VIRTUAL' END AS kind
> FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
> WHERE a.attgenerated <> '' AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'p');
> ```
>
> - **`STORED`**: make the publication publish it first, then set `FULL`.
>   Create the publication with `WITH (publish_generated_columns = stored)`
>   (step 4), or, for one that exists:
>   `ALTER PUBLICATION bintrail_pub SET (publish_generated_columns = stored);`
> - **`VIRTUAL`** (new in 18, and what `GENERATED ALWAYS AS (...)` creates there
>   when neither word is given): PostgreSQL cannot publish it, so that table
>   cannot be at `REPLICA IDENTITY FULL` while it is published, and **DBTrail
>   cannot capture it** while it has that column. Do not set `FULL` on it. Take
>   it out of the publication (a `FOR ALL TABLES` publication cannot leave a
>   table out: list the tables instead), or replace the column with a `STORED`
>   generated one and publish it.
> - A table that belongs to **another** publication as well is refused if that
>   one does not publish the column, whatever DBTrail's publication does.
> - **If your application is already refused**, this lets it write again at
>   once: `ALTER TABLE public.orders REPLICA IDENTITY DEFAULT;` (DBTrail then
>   does not capture the table).
>
> `bintrail-pg doctor`, the web interface's checks when a server is added, and
> the capture when it starts all look for this and stop with the statements to
> run. For a table that is not at `FULL` yet, `doctor` prints the publication
> statement before the `ALTER TABLE` for a `STORED` column, and no `ALTER
> TABLE` at all for a `VIRTUAL` one. PostgreSQL 17 and older have no such rule.

**A table with no replica identity at all** (`REPLICA IDENTITY NOTHING`, or
`DEFAULT` with no usable primary key): PostgreSQL itself refuses `UPDATE` and
`DELETE` on it while it is in a publication, with `cannot update table "..."
because it does not have a replica identity and publishes updates`. DBTrail
does not capture its `INSERT`s either. Set `REPLICA IDENTITY FULL`, which needs
no primary key.

#### Other tables that are not captured

Capture checks each table as PostgreSQL describes it: when it starts, for a
table added to the publication later, and after a change of the table's
definition. These are **skipped** too, each under a reason of its own, while
every other table keeps being captured:

- **A replica identity that leaves a primary-key column out**
  (`replica_identity_index_without_primary_key`): in practice
  `REPLICA IDENTITY USING INDEX` on a unique index that does not include the
  primary key, on the table or on one of its partitions. Such a table is below
  `FULL`, so it fails the **REPLICA IDENTITY FULL** check as well; `doctor` also
  reports it under **Replica identity holds the primary key** as a failure.
  The statement is the same in both: `ALTER TABLE ... REPLICA IDENTITY FULL`.
- **A primary key declared `DEFERRABLE`** (`primary_key_deferrable`). `doctor`
  reports it under **Primary keys are not deferrable** as a failure. A capture
  that starts with such a table says so once and skips it; it does not refuse
  to start. The two fit together this way: capture never refuses to start over
  a deferrable key, but `server add` and the web interface's Start run
  `doctor` first, and its check fails, so they do not add or start the server
  until the key is fixed or the table is out of the publication. A capture that
  is already running, or that restarts by itself, goes on and skips the table.
- **A primary key that PostgreSQL's description of the table does not hold**
  (`primary_key_not_in_description`): capture is behind, and since the changes
  it is reading were written a primary-key column was **renamed** (the common
  case), or the key was moved to another column. No statement brings those
  changes back. The table is captured again from the changes made after the
  key was changed; the ones skipped before it are missing from the copy until
  the table's next full read, and from the history for good.

For each of them, as for a table below `FULL`: the changes are dropped and
counted, the log says so with the statement to run, `status` shows capture as
DEGRADED under the reason, the Status page lists the table in red, and after
the fix capture of the table resumes by itself; the changes skipped before it
are never recorded.

An index written by version 0.138.0 may hold skips under
`replica_identity_key_not_sent`: a change of a table below `FULL` whose earlier
row came without a value for a primary-key column. PostgreSQL is not known to
send one, and a table below `FULL` is not captured any more.

**The limit of the deferrable-key check.** A primary key cannot be made
deferrable in place (PostgreSQL refuses `ALTER TABLE ... ALTER CONSTRAINT` on a
primary key: it works on foreign keys only). It is dropped and added again, and
PostgreSQL then describes the table to capture before the table's next change,
so the table is skipped from there on without a restart. What the check reads
is the catalog as it is at the moment capture reads a change, not as it was
when the change was made. So when capture is behind:

- a key that was deferrable while some changes were made, and is not any more
  when capture reads them, is not seen, and those changes are captured;
- a key made deferrable after some changes were made and before capture reads
  them has those changes skipped too.

A change of a key that PostgreSQL does not describe the table again for is seen
at the next start of capture, where every table is described again.

### 4. Create a publication

A **publication** is PostgreSQL's list of which tables get streamed. You create
it; bintrail-pg validates that it exists and that it covers the tables you ask
for, but **does not create it for you** (we never run DDL on your source).
The publication must publish **all** of insert/update/delete (the default when
`publish` is left unset) and must not attach a PG15+ row filter (`WHERE (...)`)
or column list to any table — bintrail-pg refuses a partial publication at
startup and in `doctor`, because pgoutput would silently drop the excluded
changes.

It should also publish **truncate** (also the default). A publication created
`WITH (publish = 'insert, update, delete')` sends nothing for a `TRUNCATE`, so
DBTrail never learns that the table was emptied: the removed rows stay in the
copy and come back in every rebuild, and nothing in the recorded history says
they are gone. Every insert, update and delete is still captured, so this is a
**warning**, not a refusal: at the start of capture (once), in `doctor` and the
server checks (**Publication publishes TRUNCATE**), and on the PostgreSQL
health card of the web interface. A snapshot taken after the `TRUNCATE` starts
from what the table holds then; a rebuild of a moment before it still shows
the removed rows. bintrail-pg does not change the publication; run, as its
owner or a superuser:

```sql
ALTER PUBLICATION bintrail_pub SET (publish = 'insert, update, delete, truncate');
```

`SET (publish = ...)` changes only which operations are published: the
publication keeps its tables and its other options (`publish_via_partition_root`,
`publish_generated_columns`). The check runs when capture starts, when the
doctor runs, and with each health reading (every 30 seconds) while capture
runs, so a publication changed later is shown on the health card and logged
when it is first seen.

```sql
-- Specific tables (recommended — you control exactly what is captured):
CREATE PUBLICATION bintrail_pub FOR TABLE public.orders, public.customers;

-- On PostgreSQL 18, when a captured table has a STORED generated column
-- (see the note in step 3):
CREATE PUBLICATION bintrail_pub FOR TABLE public.orders, public.customers
  WITH (publish_generated_columns = stored);

-- …or everything (requires superuser):
CREATE PUBLICATION bintrail_pub FOR ALL TABLES;
```

To add a table later: `ALTER PUBLICATION bintrail_pub ADD TABLE public.items;`.
Set `ALTER TABLE public.items REPLICA IDENTITY FULL;` before adding it: a
table that is not at `FULL` is not captured (see step 3).

### 5. The replication slot — created for you

You do **not** need to create a replication slot. bintrail-pg creates a logical
slot (named by `--slot`) on first run and resumes from it on every restart.

> **Operational note (important):** a replication slot *retains WAL on the
> source* until its consumer confirms it. If bintrail-pg is stopped for a long
> time, the slot pins WAL and the source disk can fill. On PostgreSQL 13+ set
> `max_slot_wal_keep_size` as a safety valve so an abandoned slot is capped
> (it becomes `lost` instead of filling the disk; bintrail-pg then fails loud on
> resume rather than silently skipping data). To decommission a capture, use
> `bintrail-pg reset` (below) rather than dropping the slot by hand.

The slot keeps moving when the published tables are quiet and the rest of the
server writes a lot: once nothing of the publication is waiting to be saved,
DBTrail confirms how far the server has sent, so the source can recycle that
WAL. This holds from the first start, even if the published tables have
never been written to.

**Before `pg_upgrade` on PostgreSQL 17 or later:** stop the writes, let DBTrail
catch up, then stop DBTrail and the server. `pg_upgrade` does not carry over a
logical slot that is behind; it refuses to run instead.

#### Checking slot health

`bintrail-pg doctor` reports the slot's live WAL-retention state on demand,
alongside the capture prerequisites (`wal_level`, publication coverage, replica
identity):

```bash
bintrail-pg doctor --query-dsn "$PG" --slot bintrail_shop --publication bintrail_shop_pub
```

- **`max_slot_wal_keep_size`** → WARN while unlimited (`-1`); set a bound to clear it.
- **Replication slot health** → shows `wal_status` and how much WAL the slot is
  retaining. The status progresses `reserved` (PASS) → `extended` / `unreserved`
  (**WARN** — retaining WAL and approaching the limit; doctor still exits 0) →
  `lost` (a loud **FAIL** with the re-baseline recovery path).
- **REPLICA IDENTITY FULL** → FAIL for each published table that is not at
  `FULL` (and for a partitioned one with a partition that is not): capture
  skips it. See [step 3](#3-set-replica-identity-full-on-every-captured-table).
- **Replica identity holds the primary key** → FAIL for a table whose replica
  identity leaves a primary-key column out: capture skips it.
- **Publication publishes TRUNCATE** → WARN if the publication leaves
  `truncate` out of `publish`: a `TRUNCATE` on the source is not recorded, and
  the rows it removed stay in the copy and in every rebuild. Doctor still exits
  0, and capture starts. The check prints the `ALTER PUBLICATION ... SET
  (publish = 'insert, update, delete, truncate')` to run (see
  [step 4](#4-create-a-publication)).
- **Read access to the published tables** → WARN if the role cannot read a
  table the first copy reads: no `USAGE` on its schema, or `SELECT` neither on
  the table nor on every column the copy reads. Doctor still exits 0, and
  capture starts: recording changes does not need it. A snapshot is refused
  until it is granted. Ownership, a superuser, a role
  inherited from another and `pg_read_all_data` count, as PostgreSQL itself
  counts them. The check prints one `GRANT` per table, each name quoted; past
  ten tables it prints `GRANT SELECT ON ALL TABLES IN SCHEMA` once per schema,
  which also covers the tables of that schema that are not published.
- **No UNLOGGED tables** → WARN if any captured table is `UNLOGGED` (under a
  `FOR ALL TABLES` publication, and under a `FOR TABLES IN SCHEMA` — PostgreSQL
  15+ — publication for its member schemas). UNLOGGED tables write no WAL, so
  their changes are never captured — `ALTER TABLE <t> SET LOGGED` if you need
  them, or ignore if the data is intentionally ephemeral.
- **FK cascade-child coverage** → WARN if a published table has a foreign-key
  `ON DELETE CASCADE` / `SET NULL` **child** that is *not* in the publication. A
  delete on the parent would rewrite that child, and the rewrite would not be
  captured: add the child to the publication, at `REPLICA IDENTITY FULL` like
  every captured table.

These coverage checks are also emitted as warnings by `bintrail-pg stream` at
startup, so capture is never silently incomplete even if you skip `doctor`.

A permanently-lost stream is also recorded durably: once a slot is invalidated or
dropped out from under a running capture, `bintrail status` shows a loud
**`EVENTS PERMANENTLY LOST`** banner even after the process has exited. This
holds too before the first position was saved: a capture that had started and
then finds another slot records the loss, from the start of the capture (or the
newest change in the history, if earlier) to the new slot. A large first
transaction that was cut halfway is inside that span. A first run records no
loss. The recorded loss ends where the new slot starts: a snapshot that
makes the slot records it then, and otherwise capture does when it attaches to a
slot that stands past its last saved position (one made by hand, or by
`bintrail-pg baseline`). In that second case the loss ends when capture attached,
not when the slot was made, so it can name changes that were captured as possibly
missing. In every
case the index up to the gap is still fully usable for recovery — recovery never
needs the slot; only *resuming capture* requires a re-baseline.

Known limits of that record:

- If no position was saved and the start of the capture is not on record (an
  index from 0.160.0 or earlier, or after `bintrail-pg reset`), the loss is
  recorded only by the run that makes the new slot. If that write fails, the
  next run takes the slot as its first one and records nothing. The same when a
  snapshot of the web interface makes the slot and cannot write to an index that
  the new version has not opened yet.
- The snapshot that makes the slot can itself be counted as inside the loss,
  since the loss ends about when that snapshot starts and clocks may differ.
  Its tables are then answered by your PostgreSQL, and past moments of them are
  refused, until another full read that starts more than 6 minutes after the
  end of the recorded loss: readers leave that margin for clocks that differ.
- A snapshot taken with `bintrail-pg baseline` after the slot was lost, without
  `bintrail-pg reset` first, falls inside the loss: take another one
  more than 6 minutes after capture attached to the slot.
- Moving the slot forward by hand records a loss when capture attaches, even if
  nothing is missing. `pg_upgrade` to 17 or later can ask for that before it
  keeps the slot.

#### Keeping the slot through a failover

By default PostgreSQL does not copy a logical slot to a standby. After a
failover the new primary has no slot, capture fails naming it, and the loss is
recorded (see above). PostgreSQL 16 and earlier have no built-in way around that.

PostgreSQL 17 and later can copy it. Set the servers up first, then add the
server to DBTrail: the slot is then created with `failover = true`. The role
needs nothing more than `REPLICATION`.

| Setting | Where | Value |
|---|---|---|
| `synchronized_standby_slots` | primary | the physical slots of the standbys that can be promoted |
| `primary_slot_name` | standby | its physical slot |
| `primary_conninfo` | standby | with a `dbname`, any database |
| `hot_standby_feedback` | standby | `on` |
| `sync_replication_slots` | standby | `on` |

CloudNativePG sets the first three itself. You write the other two, and
`spec.replicationSlots.highAvailability.synchronizeLogicalDecoding: true`.

Without `synchronized_standby_slots` on the server it connects to, DBTrail
creates the slot without `failover`, as before, on purpose. That setting makes
PostgreSQL hold back each change until those standbys have it. Without it,
capture can have saved a position the promoted standby never reached, and
PostgreSQL 17 and 18 then skip the changes the new primary makes up to that
position, with no error (measured on 17.12 and 18.7). Losing the slot is at least
recorded. The same can happen if you clear the setting later, promote a standby
that is not in it, or made the slot by hand with `failover` on a server that does
not have the setting: turn it off with `ALTER_REPLICATION_SLOT` (below).

**Check that it is ready** on the standby: `synced` is `t` and `temporary` is
`f`. A temporary copy is dropped at the promotion. It stops being temporary once
capture has moved on the primary, which on a quiet server can take a while.

```sql
SELECT slot_name, synced, temporary FROM pg_replication_slots WHERE slot_name = 'bintrail_shop';
```

**A slot you already have** is not changed or created again. To change it, stop
capture (the statement waits while the slot is in use) and run this on the
primary; the slot keeps its position (`FAILOVER false` turns it off):

```bash
psql "host=... user=dbtrail dbname=shop replication=database" -c "ALTER_REPLICATION_SLOT bintrail_shop (FAILOVER true)"
```

**After a failover**, point DBTrail at the new primary if the address changed.
Capture goes on from its saved position: every change the new primary has is in
the history once, and no loss is recorded. Two things are left to do:

- On the new primary, set `synchronized_standby_slots` to its own standbys, or
  clear it while it has none. If it still names a slot that is not there, capture
  receives nothing, and the server log names that slot.
- The old primary keeps its own slot of that name. Once it is back as a standby,
  that slot blocks the copy of the new one and retains WAL. Drop it there:
  `SELECT pg_drop_replication_slot('bintrail_shop');`. CloudNativePG
  1.30.2 left it there.

What it costs: while a standby in `synchronized_standby_slots` is down, capture
receives nothing and shows as behind, and the slot retains WAL. A server with no
standby, and the setting empty, is not affected.

#### A source that stops answering

On Linux, capture notices in about a minute that the machine of the source went
away without closing the connection (a deleted pod, a network that drops
packets). The server then shows as failed, and capture keeps trying. Only the
network side of the source is asked, so a server that is quiet, or busy decoding
a large transaction, is never taken for one that is gone, whatever its
`wal_sender_timeout`. Two cases are not noticed this way: a PostgreSQL process
that hangs on a machine that still answers, and a proxy in between that stays up
after the server behind it went away.

#### A smart shutdown of the source waits for DBTrail

A `smart` shutdown refuses new connections and waits for the open ones to end. A
`fast` shutdown does not wait, and is what `pg_ctl stop` does by default.

| DBTrail's session | Holds a smart shutdown |
|---|---|
| The replication stream of capture | no |
| The two sessions capture reads the catalog with (three with `track_commit_timestamp = on`), open for as long as it runs | yes, until capture stops or the shutdown turns into a fast one |
| A connection of the PostgreSQL port to the source | yes, while its client uses it, and for up to 60 seconds after that |
| A snapshot or a check that is reading the source | yes, until it ends |
| What the web interface, the port and the health reading (every 30 seconds) ask on their own | only while the read runs |

Only the first two rows were measured, on PostgreSQL 17 with capture connected
and nothing else: the smart shutdown was still waiting when its 25 second limit
ended, and it finished within a tenth of a second once the catalog sessions were
closed, with the replication stream still open. With capture stopped it took 0.1 seconds.

CloudNativePG starts with a smart shutdown when the pod of the primary is deleted,
and waits `smartShutdownTimeout`, 180 seconds by default, before a fast one. A switchover you ask it for uses a fast one, by its
documentation. Deleting that pod stopped writes for 180 seconds with DBTrail
connected, against 2.7 without it. With this it was 6.8 seconds:

```yaml
spec:
  smartShutdownTimeout: 5
```

Stopping capture before you delete the pod avoids the wait too. Nothing is lost
by it: capture goes on from its saved position when it starts again, as long as
[its slot is there](#5-the-replication-slot--created-for-you).

#### When capture was last caught up

With each of those health polls the capture also asks the source how far its
WAL is flushed. If the capture has received the source's changes up to that
point within a second of asking, it held everything the source had at that
moment, and it records the moment in the index at its next checkpoint. The web
interface and the router read it to say how far behind the source an answer
is. A capture that keeps up records one about every 30 seconds; one that is
more than a second behind records none, and shows as behind. It is one
`SELECT` on the health poll's connection.

#### A large transaction arrives whole, after it commits

PostgreSQL sends a transaction to capture only once it has committed (capture
asks for version 1 of the `pgoutput` protocol, which does not stream a
transaction that is still open). Nothing is missing from the copy while it is
open: its changes are not visible on the source either. The cost comes at the
commit. The whole transaction is then sent in one piece and indexed, and every
change committed after it waits behind it. A transaction that changed a few
million rows can leave the copy minutes behind, where the same rows in small
transactions would have gone through as they were made.

So what sets the delay is how MUCH one transaction changed, not how long it
stayed open: a transaction open for an hour that changed ten rows costs
nothing. While the large one goes through, the web interface shows the capture
as behind and the copy stays where it was; both recover by themselves once it
is in. If a job on the source changes rows in
bulk, committing in batches keeps the copy close.

---

## Running it

PostgreSQL needs **two connection strings** — this is a protocol constraint, not
a quirk:

- **`--repl-dsn`** — a **replication** connection. Its connection string must
  include `replication=database`. A replication connection runs in *walsender*
  mode and cannot run ordinary SQL, which is why a second connection is needed.
- **`--query-dsn`** — an ordinary connection, used for primary-key lookups in
  the catalog and the startup validations.

Both are standard PostgreSQL/libpq URLs (so TLS is configured the usual way, via
`sslmode=` in the DSN).

```bash
bintrail-pg stream \
  --index-dsn   'user:pw@tcp(index-host:3306)/binlog_index' \
  --repl-dsn    'postgres://dbtrail:pw@pg-host:5432/shop?replication=database&sslmode=require' \
  --query-dsn   'postgres://dbtrail:pw@pg-host:5432/shop?sslmode=require' \
  --slot        bintrail_shop \
  --publication bintrail_pub \
  --server-id   201 \
  --schemas     shop
```

That command: validates `wal_level` and the publication, and warns about any
table not at `REPLICA IDENTITY FULL` (not captured; the other tables are); creates the slot `bintrail_shop` if absent; bootstraps
the index tables if needed; then streams every row change into `binlog_events`.
Send `SIGINT`/`SIGTERM` for a graceful shutdown (it flushes the batch and writes
a final checkpoint).

### Flags

| Flag | Required | Meaning |
|---|---|---|
| `--index-dsn` | yes | The index MySQL database (env `BINTRAIL_INDEX_DSN`). |
| `--repl-dsn` | yes | PostgreSQL replication DSN, must carry `replication=database` (env `BINTRAIL_PG_REPL_DSN`). |
| `--query-dsn` | yes | PostgreSQL ordinary DSN for catalog/PK lookups (env `BINTRAIL_PG_QUERY_DSN`). |
| `--slot` | yes | Logical replication slot name; created if absent (env `BINTRAIL_PG_SLOT`). |
| `--publication` | yes | Publication name covering the tables to capture (env `BINTRAIL_PG_PUBLICATION`). |
| `--server-id` | yes | A unique number identifying this source in the index — must differ from every other source (env `BINTRAIL_SERVER_ID`). |
| `--schemas` | no | Only index these schemas (comma-separated). |
| `--tables` | no | Only index these tables (comma-separated, e.g. `public.orders`). |
| `--start-lsn` | no | Explicit start LSN; **first run only**, ignored once a checkpoint exists. |
| `--batch-size` | no | Events per batch insert (default 1000). |
| `--checkpoint` | no | Checkpoint interval in seconds (default 5). |
| `--partitions` | no | Index partitions for the one-time bootstrap (default 48). |
| `--metrics-addr` | no | Address to expose Prometheus metrics on, e.g. `:9090`; empty (the default) exposes none (env `BINTRAIL_METRICS_ADDR`). See [observability.md](observability.md#postgresql-capture-bintrail_pg_). |
| `--rotate-retain` | no | Built-in rotation: drop index partitions older than this (`Nd`/`Nh`; `off` disables). Default `48h` for a new index; an index created before that default changed keeps the window it was created under (env `BINTRAIL_ROTATE_RETAIN`). |
| `--rotate-interval` | no | Built-in rotation: how often a rotation cycle runs (default `1h`, env `BINTRAIL_ROTATE_INTERVAL`). |
| `--rotate-add-future` | no | Built-in rotation: keep at least N future hourly partitions ready (default `3`, env `BINTRAIL_ROTATE_ADD_FUTURE`). |

Every flag has a `BINTRAIL_*` environment equivalent and can be set in a
`.bintrail.env` file (see [the env-file convention](install.md)).

### Resuming and re-seeding

The durable checkpoint is the last committed **LSN**, stored in the index's
`stream_state`. On restart bintrail-pg resumes from it automatically — re-running
the same command is idempotent, and `--start-lsn` is ignored once a checkpoint
exists.

To start over from scratch you must drop the slot **and** clear the checkpoint —
because in PostgreSQL the *slot* governs the resume position, so clearing the
checkpoint alone does not rewind. `bintrail-pg reset` does both (it drops the slot
first, so an interrupted reset fails safe — "slot gone, checkpoint stale" rather
than "checkpoint cleared, slot live"):

```bash
bintrail-pg reset --query-dsn "$PG" --index-dsn "$IDX" --slot bintrail_shop --force
```

`--force` confirms the destructive teardown. If the slot is already gone or `lost`
(e.g. after a `max_slot_wal_keep_size` invalidation), pass `--index-only` to clear
just the checkpoint:

```bash
bintrail-pg reset --index-dsn "$IDX" --index-only --force
```

This removes only capture-resume state; the index's recovery data is untouched.
Under the hood it is the two-system teardown that otherwise has to be done by hand
(`SELECT pg_drop_replication_slot('bintrail_shop')` on the source + clearing the
position/counter columns of the `stream_state` row on the index — the row is
never DELETEd, so a recorded `gap_lost_at`/`gap_lost_detail` continuity-loss
record is never erased by a reset; a real-checkpoint reset replaces the
record's detail with the reset's own and withdraws any acknowledgement of the
earlier loss, a no-checkpoint reset preserves it verbatim).

**A reset that discards a real checkpoint is itself recorded as a permanent
continuity loss**: dropping and recreating the slot skips whatever the old slot
had not yet streamed, so the discarded LSN is stamped into
`gap_lost_at`/`gap_lost_detail` — `bintrail status` shows the
`EVENTS PERMANENTLY LOST` banner and `status --fail-on-gap` exits non-zero,
exactly as after a slot invalidation. After a reset, re-seed the baseline and
re-run `bintrail-pg stream`.

### Index rotation and retention

The index table `binlog_events` is split into **hourly partitions**. New hours
need new partitions or every event eventually lands in the catch-all `p_future`
partition, which can never be dropped — so without rotation the index grows until
the disk fills.

`bintrail-pg stream` runs a **built-in rotation loop** so this is handled for you:
by default it drops partitions older than **30 days** and keeps a few future
partitions ready, running one cycle at startup and then every hour. Tune it with
`--rotate-retain` / `--rotate-interval` / `--rotate-add-future` (or the
`BINTRAIL_ROTATE_*` env vars), or turn it off with `--rotate-retain off` if you
prefer to run retention separately.

The built-in loop is **drop-only** — it does not archive partitions to S3 before
dropping them. For an archive-then-drop retention policy, or for manual/offline
maintenance, run the standalone command against the same index (it is the same
index-side command the core `bintrail` binary exposes, now available on
`bintrail-pg` too):

```bash
# One-off: drop partitions older than 7 days
bintrail-pg rotate --index-dsn "$IDX" --retain 7d

# Daemon: archive each expired partition to S3, then drop it
bintrail-pg rotate --index-dsn "$IDX" --retain 30d --daemon \
  --archive-dir /var/lib/bintrail/archives --archive-s3 s3://my-bucket/archives/

# Re-sync the archive registry with the files actually on disk / in S3
bintrail-pg archive reconcile --index-dsn "$IDX" \
  --archive-dir /var/lib/bintrail/archives --archive-s3 s3://my-bucket/archives/
```

> **Upgrading an existing PostgreSQL install that predates built-in rotation.**
> If you ran `bintrail-pg stream` before this feature, its index has no future
> partitions and everything has piled into `p_future`. No data is lost — the loop
> refuses to drop deep history until you choose a retention explicitly, and it
> back-fills the missing partitions — but the first catch-up can be slow because
> each cycle rewrites the large `p_future`. To catch up in one pass instead, run a
> standalone rotation with enough headroom before (or alongside) the stream, e.g.
> `bintrail-pg rotate --index-dsn "$IDX" --add-future <hours-since-first-event>`,
> then set `--rotate-retain` explicitly (e.g. `30d`) so the loop begins pruning.

---

## Adding more servers

One DBTrail captures several PostgreSQL servers. Add each one as the first:
**+ Add server** in the web interface, or `dbtrail server add --flavor
postgres` ([above](#the-web-interface--add-server-recommended)). Each server
gets an index database of its own and a capture of its own inside the same
`bintrail-console watch` process, with its own replication slot, and capture
resumes for every one of them after a restart. The web interface's switcher
picks which server a page shows, and on the PostgreSQL port the database
name picks the server ([SQL on the copy from `psql`](#sql-on-the-copy-from-psql)).

All of them are PostgreSQL servers: an installation holds MySQL and MariaDB
servers, or PostgreSQL servers, never both
([one database family per installation](install.md#one-database-family-per-installation)).

Disk adds up: each server has its own index and its own snapshots
([capacity](capacity.md#if-you-watch-multiple-servers-multiply)).

With the [standalone binary](#standalone-binary--image) instead, each source
is its own `bintrail-pg stream` process, with a unique `--server-id` and a
unique `--slot`.

---

## Querying and recovering

Once events are flowing, the read/recovery commands work the same as for a MySQL
source — they read the flavor-agnostic index:

```bash
bintrail-pg query   --index-dsn '…' --schema shop --table orders --limit 20
bintrail-pg recover --index-dsn '…' --schema shop --table orders --pk 42 --dry-run
bintrail-pg status  --index-dsn '…'
```

(The core `bintrail` binary works against the same index too — the read plane is
identical across binaries.)

**What's recoverable:** every captured row change, with full before/after
images: DBTrail captures a table only at `REPLICA IDENTITY FULL`. Under it,
unchanged out-of-line TOAST values are present in the before-image, so a
reversal of a large-column row is correct. An UPDATE or a DELETE that version
0.138.0 recorded for a table that was not at `FULL` is refused
([step 3](#3-set-replica-identity-full-on-every-captured-table)). FK `ON DELETE CASCADE` / `SET NULL` cascades are visible in the stream
(PostgreSQL performs them as ordinary row changes), so `recover` undoes them
directly.

> **Baseline snapshots exist for PostgreSQL, with a narrower scope than
> MySQL.** `bintrail-pg baseline` takes a consistent Parquet snapshot directly
> from a live PostgreSQL source, anchored to the replication slot's own LSN
> floor. It feeds **single-row** `reconstruct` and the shim's **single-row**
> `_snapshot` — both fold a PG baseline with binlog deltas. This fold is
> **validated end-to-end for scalar types**: the canonical set (`int2/4/8`,
> `numeric`, `bool`, `uuid`, `text`/`varchar`/`char`, `json`, `jsonb`, enums)
> **and** the GUC-sensitive set (`timestamptz`, `timestamp`/`date`/`time`,
> `real`/`double precision`, `bytea`, `interval`), whose text rendering is
> pinned identically on the baseline COPY connections and the logical-decoding
> session (`TimeZone=UTC`, `DateStyle=ISO`, `extra_float_digits=3`,
> `bytea_output=hex`, `IntervalStyle=postgres`) — and user-defined
> **composite** types. Container types beyond that (arrays beyond the tested
> `integer[]`/`text[]`, range/multirange, `hstore`, geometric) remain
> untested through the fold — validate your own round-trip. **Re-baseline after upgrading:** baselines taken before the
> rendering-GUC pin were rendered under your server's session defaults; on a
> server whose defaults differ from the pinned values, re-run
> `bintrail-pg baseline` — the baseline↔delta merge is an exact text join
> (the reader warns when it meets a pre-pin baseline). Events indexed
> **before** the upgrade also keep their pre-pin rendering: on such a server a
> GUC-sensitive primary key (`timestamptz`, `float`) has two text identities
> across the upgrade, so `--pk` lookups and `--history` can split there;
> re-baselining resolves this going forward (deltas before the new anchor are
> not replayed).
> **Where the changes after a snapshot start.** A PostgreSQL snapshot records
> an LSN floor read just before it opens, and reads start there, not at the
> snapshot's time: a transaction committing at the instant the snapshot opens
> can be missing from it, and is then applied from the index. Such a commit
> is looked for at least a minute before the snapshot's time; one held longer
> than that across the snapshot's start (a synchronous standby that stopped
> answering) is not covered. A primary-key-changing UPDATE in that minute
> makes the shim's whole-table `_snapshot` and `verify` refuse, as one after
> the snapshot does.
> **Full-table** `reconstruct --output-format parquet` and `bintrail baseline
> refresh` work for PostgreSQL: they fold a snapshot forward to a point in
> time, and the result is a snapshot the next fold starts from (see
> [Full-table snapshots](#full-table-snapshots)). `--output-format psql`
> writes SQL files psql loads, and `bintrail-pg drill` rehearses a restore with
> them into a scratch PostgreSQL (see
> [Restore drills](drill.md#postgresql-sources)). `--output-format mydumper`
> stays out of scope: a mydumper dump is MySQL's. `verify` digests row content without emitting a dump, so
> both baseline-anchored and live-source `verify` are supported for PostgreSQL
> (see
> [verify — Notes per source](verify.md#notes-per-source)). `query` and
> `recover` (which work from the indexed deltas alone, no baseline required)
> round out the recovery surface — see [Limitations](#limitations) for the
> complete picture.

### Full-table snapshots
`bintrail reconstruct --output-format parquet --tables public.orders --at …`
and `bintrail baseline refresh` take a PostgreSQL snapshot (from
`bintrail-pg baseline`, or a previous fold) and the indexed changes after it,
and write a snapshot of the whole table at the requested point. Each one
records where the next fold starts (an LSN) and how far back in time the
changes after it can reach, so a chain of folds applies every transaction
exactly once.

A snapshot schedule set on a PostgreSQL server in the web interface does the
same on its own. From the terminal, `dbtrail snapshot status <server>` says
whether the copy is updated, how often, and how the last scheduled update
ended. The first snapshot is a full read of the source; each slot
after it builds the next snapshot from the previous one and the changes
captured since, without reading the source again. An update holds the changes
up to capture's last saved position, which capture saves every 10 seconds. A
table added to the publication after the previous snapshot has no file to
update, so the update publishes without it and names it, and the schedule then
takes one full read of the source to bring it into the copy, as it does for a
new table on a MySQL source: where the schedule may take full reads, and no
more than a few times for the same table.

In that same read of the source, each update also asks the catalog what
columns every table of the publication has now, and compares them with the
columns the table's file in the previous snapshot records: names, types, and
each column's position number, which tells a column that was dropped and added
again under the same name from the one the snapshot holds values for.
PostgreSQL's change stream describes a table only when it next carries a
change of it, so a column dropped, added, renamed or retyped on a table that
nothing has written to since is recorded nowhere else. A table that differs
stops the update the way a column change the stream did record stops it: no
snapshot is published by that update, the run names each such table with what
changed (`dropped amount`, `added region`, `retyped total`), and the schedule
takes a full read of the source in its place where it may take full reads.
Where it may not, updates stay refused, with the tables named, until a full
read is taken. An index, a default, `NOT NULL`, a comment or a grant changes
no column and stops nothing. Only the catalog is read: nothing is created or
written on the source.

Two limits. The catalog is read once, at the start of the update: a column
changed after that read and before the snapshot is published is in that
snapshot with its old columns, and the next update sees it. And when the
source cannot be reached for that read, the update still publishes from the
changes it captured, as it does for new tables, and the run says that neither
new tables nor changed columns were looked for. An update that has no captured
change to apply is skipped before it reads anything, so on a source with no
writes at all a changed column is seen at the first update after the next
write to any table. `bintrail baseline refresh` on the command line does not
read the source and makes no such comparison.

A full read copies tables in parallel, each on a connection of its own to the
source. One started by DBTrail itself (the Create button, a schedule,
`snapshot run`) copies four tables at once, as a MySQL full read does, so at
most four connections to the source copy tables at a time. `bintrail-pg baseline` takes its number from `--parallelism`, one per
CPU of the machine it runs on unless set.

While it runs, `snapshot run`, `snapshot status` and the Snapshots page say
how far it has got, without asking the source anything new:

```
still reading: 40 of 167 tables, 52.0 GiB of about 180.0 GiB (about 1.1 GiB/min), about 2 hours left
```

A table counts once its file in the snapshot is written and closed, and adds
its own size to the total read. The sizes are an estimate, `pg_table_size` of
each published table, read once before the snapshot starts; `server add`
prints their sum and a rough time before the first snapshot. While less than
a tenth of it is copied, no pace or time left is given, since a big table
still being copied is not counted yet.

A full read starts from the replication slot's position, so it needs the slot
to have one. On a busy source capture can take a while to get its slot:
PostgreSQL finishes creating a slot only when every write transaction that was
open when the creation began has ended. A snapshot asked for while capture is
creating the slot (the Create button, `snapshot run`, `bintrail-pg baseline`)
waits for it, up to 5 minutes, and then reads; it does not read while the slot
has no position, because a change committed before the slot got one would be
in neither the snapshot nor the captured changes. Past the 5 minutes the
snapshot is refused with nothing read, and running it again once capture is
attached works. A source whose slot already has its position is read at once,
as before. When there is no slot yet, the snapshot creates it, and that
creation has no limit. Neither has the one capture does when it starts: the
server shows **CREATING SLOT** with the oldest write transaction open (its
session and for how long; its user and database when it is in the captured
database; a prepared transaction without its name, which `pg_prepared_xacts`
lists), and capture starts by itself when that ends. While either waits, the
log says once a minute how long it has waited; the transaction holding it is
the one with the oldest `xact_start` in `pg_stat_activity` among those with a
`backend_xid`. A snapshot asked for while capture is creating the slot still
waits only the 5 minutes above.

The slot is looked at again when the tables are read. A snapshot whose slot
was removed meanwhile, or whose changes start before the position capture
started reading from, fails and is not kept. A snapshot taken by an earlier
version that starts before capture did is not updated: the update is refused
for its tables and the schedule reads the source again in its place.

What to know:

- **The output is a snapshot, or SQL psql loads.** A snapshot's values are
  PostgreSQL's own text, as `bintrail-pg baseline` writes them.
  `--output-format psql` instead writes one file per table,
  `<schema>.<table>.sql`, that `psql -v ON_ERROR_STOP=1 -f <file>` loads in one
  transaction: the settings the values were rendered under, a `CREATE TABLE`
  built from the snapshot's recorded shape (columns, types, `NOT NULL`,
  defaults, identity and `serial` sequences, `STORED` generated columns, the
  primary key), the rows as `COPY ... FROM stdin`, and each sequence moved past
  the loaded rows. Not made: other indexes and constraints, collations,
  comments, grants, and any type or sequence a default refers to that the table
  does not own; a snapshot taken before these facts were recorded is refused
  (take a new one). `--output-format mydumper` is refused. The web
  interface's **Build a .sql backup for any moment** on a PostgreSQL server
  builds these same files, and its download is one `.tar.gz` of them.
- **A change to the table's columns or primary key refuses**, a type-only
  change included: the fold compares the shape the snapshot recorded with every
  shape the stream saw up to the point, and the key the changes were captured
  under with the one rows are joined by. Take a new snapshot with
  `bintrail-pg baseline`.
- **A TRUNCATE, a DROP or a rename refuses**, including one that committed at
  the instant the snapshot opened: it writes no row changes, so the fold
  would bring the rows back.
- **A table taken out of the publication and added back refuses** across that
  stretch: its changes while it was out were never captured. This is seen only
  for a `FOR TABLE` publication with `track_commit_timestamp = on` (see
  [Schema changes on PostgreSQL](#schema-changes-on-postgresql)); otherwise
  the fold cannot tell, and the chain's "every transaction exactly once" holds
  only for what capture received.
- **An UPDATE that changes the primary key is applied as a delete of the old
  key and an insert of the new one**, the way MySQL and MariaDB do it, each
  ordered against every other change of that key by the commit LSN (and,
  inside one transaction, by the order the changes were made in). This covers
  a key changed twice, changed and changed back, moved onto a key that was
  deleted, and two rows swapping keys through a third value, each change in
  its own transaction, and several rows moved by one statement when no row
  lands on a key that changes again in that statement's transaction. One such change still refuses the
  table, with the reason in the message, when it cannot be proven whole: the
  change has no commit LSN in the index, its new row holds a large value
  PostgreSQL did not send (the table was not at `REPLICA IDENTITY FULL`, and
  the value belongs to the row at the old key), a key column
  is missing from either row, or the key the index stores for it is not the
  one its old row spells. One more case refuses out of caution: the old row
  has NULL in every column outside the key and the new row has a NULL outside
  the key too. Such an old row looks the same as one captured with the key
  only, where a large value the UPDATE did not touch would have been stored
  as NULL. And one case refuses because the changes alone cannot say what
  happened: inside one transaction, a key receives a row (an INSERT, or a
  row whose key changed to it) and is changed again later in that
  transaction, with a key change among those changes. When a primary key is
  `DEFERRABLE`, two rows can hold the same key value inside a transaction, so
  `UPDATE t SET id = id + 1` over rows 1, 2 and 3 is captured as "1 to 2, 2
  to 3, 3 to 4", the same as one row moved three times, and the two leave
  different rows. This also refuses a row whose key is changed twice in one
  transaction, and a row inserted and re-keyed in the same transaction. The
  same statements in separate transactions are applied. A refused change refuses even when a later change
  overwrote it, and one in the minute before the snapshot, which the fold
  reads again (see above), counts too.
- **A transaction whose changes of one key do not describe one row
  refuses.** A `DEFERRABLE` primary key is checked at the end of the
  statement or of the transaction, so until then two rows can hold the same
  key value, with no key change involved: a transaction inserts a new row 1
  while the old row 1 is still there and then deletes the old one. The
  captured changes are an INSERT and a DELETE of key 1, the last one is the
  DELETE, and a copy that kept the last change would have no row 1 where the
  source has the new one. The fold therefore checks, for the changes one
  transaction makes to one key, that each starts from the row the one before
  it left: an INSERT from no row, an UPDATE or a DELETE from exactly the row
  the previous change wrote. When that does not hold, or the rows cannot be
  compared, the table is refused with a message that names the key and the
  transaction's commit LSN. The ordinary transactions are applied as before:
  a row inserted and deleted again, inserted and updated, updated twice,
  deleted and replaced under the same key.
  A transaction that capture delivered twice after a restart is recognized
  and applied once, when it looks exactly like one: the key's first change
  of the transaction comes back, and the changes after it repeat the changes
  before it, one by one, for as long as those ran (the first delivery may
  have been cut short; the last one is whole). A first change that comes back
  followed by anything else refuses. Two limits: when a snapshot update holds
  so many changed rows that it moves them to disk and a transaction delivered
  twice has its changes on both sides of that move, it is refused, not
  checked; and a transaction delivered twice that holds a key-changing
  UPDATE is refused by the rule of the previous point (the new key receives
  the row twice).
  What is not seen, in every case because the rows are equal in every column,
  the key included: (1) a row inserted as an exact copy of one that already
  existed, followed by a delete of the original, which reads like inserting
  a row and deleting it again; (2) the same row inserted twice and one of the
  two deleted, or any series of changes made identically to two identical
  rows, which reads like a transaction cut short and then delivered whole:
  the source keeps one row and the copy none. Both need a `DEFERRABLE` key;
  the index does not record whether a key is deferrable. (3) On a database
  whose encoding is `SQL_ASCII`, text that is not valid UTF-8 is stored with
  replacement characters, so two rows that differ only in such bytes compare
  equal.
- **An unchanged-TOAST marker** is the place of a large value an UPDATE did
  not touch and PostgreSQL did not send. Under `REPLICA IDENTITY FULL`
  there is none to meet: capture replaces it with the real
  value from the old row of the same change, for an ordinary UPDATE and for
  one that changes the key. A change captured with the old row's key only
  (a table that is not at `FULL`) keeps the marker, and a fold gives the row the
  value of its newest earlier change, or of its row in the table's copy: in
  a snapshot update the table's previous file, in fresh mode the snapshot
  the statement reads (the table delta beside its file first, then the
  file), read by key for all such rows of a table at once and within the
  memory fresh mode may hold. What neither holds is refused by name (in
  fresh mode the table then reads as of its snapshot until the next one), as
  is a marker in any other place (beside a whole old row, in an INSERT, in
  the new row of a change of key); a value is never written as NULL in its
  stead.
- **A table with no change is carried forward** under
  `--carry-forward-unchanged`, as for MySQL: the new snapshot gets the previous
  file (a hard link where the filesystem allows one) and the table is not read
  or written again. Two cases still rewrite it. The first update after a full
  read rewrites every table once, because a full read's files do not record
  how far back their missing changes reach. And a table that has gone
  unchanged for long is rewritten before the index drops the changes its file
  starts from. Only the scheduled updates of the web console carry tables
  forward: `bintrail baseline refresh` on the command line does not know how
  long the index keeps its changes, and rewrites. A changed table keeps its
  file too, with small files of its changes beside it
  (`<table>.000000.pgdead` and `.pgnew`), unless `BINTRAIL_PG_TABLE_DELTAS=0`
  (`pg-table-deltas = off`) turns that off. Each update adds one pair of
  those files, and the table is written in full again when it has 12 pairs
  (an hour of updates five minutes apart: every statement on the copy reads
  the file and all its pairs, so a long chain makes the reports slower), when
  the chain is a day old or its files pass half of the table file's, when its
  file grows too old for the index to reach back, or when the delta cannot be
  written. When the table is written from its file and pairs, every key the
  pairs changed is checked first: a key whose newest change is a row must be
  in the table once, and a key whose newest change is a delete must not be in
  it. When one is not, the table is written row by row instead: from the file,
  the pairs before and the new changes when only the new changes were at
  fault, and otherwise from the file and every change since it. The log has an
  error line with the counts, the run's detail for the table says so and the run's record
  counts it (`chain_faults`). A table written again from its file and every
  change since it, such as when a pair could not be written, does not read the
  pairs and needs no check. The check reads the key columns of the whole file,
  so it does not run at each update. If a pair failed to take away a row it
  replaces or deletes, the snapshots with that pair can show that row as well,
  so a report can count a row twice or a row already deleted, until the table
  is written in full. On a table that keeps changing that is the first update
  after its 12th pair, or after the chain passes a day or half of the file's
  size, whichever comes first (about an hour at five-minute updates when every
  update changes the table). A table with no change is carried with its pairs
  whatever their age, so one that stops changing keeps them until its first
  change that finds the chain at one of those limits, or until its file grows
  too old for the index. A table published as it is (capture dropped some of
  its changes, or has not passed its full read yet) keeps them until its next
  full read or until it is brought up to date again.
  Everything that
  reads the copy reads them with the file; a views file that follows later
  snapshots (`bintrail views` without `--pin-snapshot`) refuses such a table
  and says to pin it. `--table-deltas` is the MySQL setting.
- **Capture that is behind is safe for the chain, not for one file.** A
  snapshot folded while capture is behind holds the table as of the newest
  change the index has, under the requested point's name, and the run warns.
  The next fold applies what capture delivers later: the folded snapshot's time
  bound is set from the newest change the index holds, not from the point.
- **A transaction the stream has not checkpointed** is left whole to the next
  fold, never applied in part.
- One index database follows one PostgreSQL source: the fold reads where it
  stops from the whole index.

### SQL on the copy from `psql`

`bintrail-console pg-router` opens a PostgreSQL-protocol port, so a PostgreSQL
client runs read-only SQL on the copy of a PostgreSQL server:

```bash
bintrail-console pg-router --listen 127.0.0.1:5433
```

```
psql "host=127.0.0.1 port=5433 dbname=<server id or name> user=dbtrail_connect"

SELECT status, count(*) AS n FROM orders GROUP BY status ORDER BY n DESC;
```

On DBTrail's machine, `sudo dbtrail port connect <server>` (`./dbtrail port
connect <server>` with Docker) opens that `psql` with no password to type: see
[From the terminal](console.md#from-the-terminal).

It is a process of its own. It runs beside `bintrail-console watch`, reads the
servers the web interface manages and never writes them, and shares nothing
at run time with the MySQL port (`bintrail-console router`): its own
listener, its own workers, its own memory.

- **The database name picks the server**: its id or its name, as the web
  interface shows them. The username is free, except that a server's
  application login, used as the username, opens that server and no other, and
  the monitor login's opens none. With
  an application login the database name does not pick the server, but it is
  checked: a name that is **another server** (its id or its name) is refused
  with `28000` and an error that names the login's own server, for example
  `user "app" is the application login of server "prod" and opens that server
  only, and database "staging" is another server; connect with
  dbname=prod, or use the other server's login`. Before, such a connection was
  made to the login's own server and nothing said so. The login's own server
  (by id or name) connects, and so does a name that is no server at all (the
  database of your application behind a proxy, `postgres`, no database): it
  opens the login's own server, as before. Names are matched as written, so
  `STAGING` is not the server `staging`.
- **The password** is the one created for SQL clients in the web interface
  (`dbtrail port on`), the access token, or the application login's own. The
  port is open while the port for SQL clients is turned on in the web
  interface, and closes with every connection when it is turned off or its
  password is replaced. Switching Engine Routing, which is the MySQL port's,
  does not disconnect anyone here.
- **The web console's login**, when the router is given the web interface's
  address (`--console-url`, `BINTRAIL_PG_ROUTER_CONSOLE_URL`), logs in with
  the web console's username and password, over TLS only: the port asks for
  that password in clear text inside the encrypted connection and checks it
  with the web interface. The router sends it there too, so the address must
  be `http://` on this machine (`127.0.0.1`, `[::1]`, `localhost`) or
  `https://`; any other `http://` address is refused at start. Without TLS (`sslmode=disable`) it is refused with
  `28000` before any password is asked for. Its connection opens no server
  and, for now, runs no statement; `CREATE`, `ALTER` and `DROP SUBSCRIPTION`
  answer `0A000` on it, and `42501` on every other connection. Three things
  to know:
  - **The username is no longer free for other logins.** With the address
    set, a client that uses the web console's username with the port's
    password is asked for the console's password instead. A web console
    username that is already the monitor login, a server's application login
    or `dbtrail_connect` keeps that meaning, and the router's log says the
    web console's login cannot log in until one of them is renamed.
  - **From another machine it needs the port's own certificate.** With no
    `--tls-cert` and `--tls-key` (`BINTRAIL_PG_ROUTER_TLS_CERT` and
    `_TLS_KEY`), the port serves a certificate made up at start, which no
    client can check, so the web console's login is taken only from this
    machine (`127.0.0.1`, `::1`); a client from anywhere else gets `28000`
    before any password is asked for, and the router says so at start. Set
    the certificate and connect with `sslmode=verify-full` to log in from
    other machines. A client that reaches the port through a port Docker
    publishes arrives from Docker's network, not from this machine, and is
    refused the same way. The other way round, a proxy on this machine in
    front of the port (a sidecar, HAProxy, an SSH tunnel) makes every client
    look like this machine: set the certificate there too.
  - **The username can be found out.** The port asks that one username for
    a clear-text password and every other one for SCRAM, so whoever tries
    names learns which one is the web console's. After 5 failed logins with
    it in a minute, an address (an IPv6 one by its /64) is refused for the
    rest of the minute. The web interface counts the same failures by the
    same address, never by the router's: the router names the client to it
    with a proof derived from the token of the `console-cli.json` file
    beside the console's login file (in the Docker compose file the routers
    read it from the shared state volume), so one client guessing keeps out
    that client only. Password checks through routers, all clients together,
    run at most about one a second (bursts of 10), apart from the browsers'
    limit: past that a login waits up to 3 s, then gets `too many failed
    logins`. A client that logged in through a router in the last 24 hours
    is not held by that limit, so during an attack the admin who logged in
    before still gets in, and a new one may have to wait or retry for a
    while. A router that cannot
    read that file says so in its log, and then the web interface counts the
    failures of every client together.
  - **Each admin connection holds one web interface session**, closed with
    the connection. The web interface keeps 16 sessions at most and ends the
    oldest past that, a browser's included: a tool that opens many admin
    connections at once can sign the browser out.
  - **A client that forbids clear-text passwords cannot use it**: libpq's
    `require_auth=scram-sha-256` and `channel_binding=require` refuse the
    request on the client. `require_auth=password` (libpq 16 and later)
    accepts it. psql, psycopg, SQLAlchemy, pgx, JDBC and node-postgres
    connect with their defaults.
- **PostgreSQL servers only.** A MySQL or MariaDB server is refused with an
  error that names it; its copy is read through the MySQL port.
- **Who answers depends on what the server forwards with.** `server add` asks
  once whether the port may forward as the user DBTrail connects with;
  `--forward-user`, or `[dbtrail-forward]` in the option file, names a
  forwarding user of its own instead. The web interface's form has a box for
  the first, ticked on a new server, and the user's two fields
  behind **Advanced: use a separate forwarding user**. With the capture account, a `SELECT` whose every table
  is a table of the copy, and that the copy is not known to answer as
  PostgreSQL does, runs on your PostgreSQL, read-only
  ([forwarding with the capture account](#forwarding-with-the-capture-account)).
  With a forwarding user of its own, every statement the copy is not known to
  answer as PostgreSQL does, and a client's transaction block, run on your
  PostgreSQL as that user, read-only
  ([the forwarding user](#transactions-on-the-source-the-forwarding-user)).
  With neither (the box unticked, the answer no, or `--no-forward`) the
  [PostgreSQL port does not serve the server](#the-port-serves-a-server-only-when-it-can-forward):
  a client that connects gets an error at login that says why and how to
  serve it, until one is set
  (`bintrail-console server forward-user <server> --capture-account`, or
  `-u <user> -p` for a user of its own, or the box and the Forwarding user on
  the server's form in the web interface).
- **Fresh or fast, per server, as on the MySQL port.** In fresh mode, the
  default, each table's newest changes captured from PostgreSQL are laid over
  its snapshot, so a row written a moment ago shows without waiting for the
  next snapshot update: answers are about as far behind as capture. In fast
  mode an answer is as old as the copy's last snapshot update. Choose a
  server's mode on its Snapshots page or with
  `bintrail-console port mode <server> fresh|fast`; `BINTRAIL_SQL_TAILS=on`
  or `=off` where the PostgreSQL router starts (`SQL_FRESH` in the compose
  `.env`) decides for every server instead. `port mode` says what is saved
  for a PostgreSQL server; it cannot see what the PostgreSQL router applies.
  The recent changes are held in this process's memory, on top of each
  statement's own: up to a fifth of what it may use for each server in fresh
  mode (`BINTRAIL_SQL_TAIL_MAX_BYTES` sets another bound per server), so with
  several servers in fresh mode give the process the memory for all of them;
  `--workers` is not lowered for them.
  They are also kept as small files in the temporary directory, which the
  MySQL router on the same machine can share: neither removes the other's.
  What it gives and what it costs, as measured on 2026-11-17 (a table of 2
  and of 10 million rows of about 100 bytes, 400 transactions a second at the
  source, a snapshot update every 5 minutes, 8 statements at once):
  - **How far behind an answer is:** about 1.2 seconds at the median and
    never more than 3.2, at both sizes, with 10, 50 and 200 clients, and
    while a snapshot update ran.
  - **What a statement costs:** 2 to 3 times what it costs in fast mode. The
    size of the table counts for more than the mode: a statement on the
    10-million-row table took 0.4 to 0.6 seconds in fresh mode (0.13 to 0.35
    in fast), and 0.12 to 0.17 on the 2-million-row one (0.03 to 0.09).
  - **A statement that reads one row by its key reads the whole table too**:
    the copy has no index. With a forwarding user such a statement is
    answered by the source, whose plan for it is cheap (see
    [Which side answers a statement](#which-side-answers-a-statement-on-the-postgresql-port)).
  - **How many statements it answers** is set by `--workers`, which is 4
    out of the box, with 256 clients connected at most
    (`--max-connections`); in the compose `.env`, `PG_ROUTER_WORKERS` and
    `PG_ROUTER_MAX_CONNECTIONS`. The measurement above ran 8 at once.
  - **One worker more is kept for short statements.** The copy runs up to
    `--workers` plus 1 statements at once. The extra one is for statements
    whose plan on your PostgreSQL reads one table and joins nothing (a sum of
    one warehouse, a count with a filter), so they do not wait behind a
    report. The reports, and every statement the port has no plan for, run
    as before: at most `--workers` at once. A short statement takes any free
    worker. See
    [The copy's worker for short statements](#the-copys-worker-for-short-statements).
  - **Switching a server from fresh to fast** makes the connections already
    open read the snapshot from their next statement on: an answer older
    than the one before it on the same connection, which is told once by a
    NOTICE.
  When a table's recent changes are not ready, a light statement is not
  answered from the snapshot alone: it goes to the source, which answers it
  (`copy_too_old` in `/status`), as the MySQL router sends it to MySQL. The
  same happens when the recent changes it would read are older than what an
  earlier answer of the copy on the same connection read, so a value the
  connection was shown does not go back. Both are decided before the copy
  runs anything, over the simple and the extended protocol alike, and what
  a connection was shown is kept per connection until it closes.
  **Heavy statements prefer the copy even with older data.** A statement
  whose plan on your PostgreSQL is over the port's cost thresholds (the
  same verdict that sends it to the copy, see
  [Which side answers a statement](#which-side-answers-a-statement-on-the-postgresql-port))
  stays on the copy in both cases: it is answered from the snapshot alone,
  or with the older changes, and the client is told by a NOTICE. The one
  exception is the rule below for a table the source already answered the
  connection about. On a connection with nowhere else to send the statement
  (a server that hides tables or columns sends nothing to its source) the
  copy answers every statement that way, and so it does for a light one
  the source cannot take right now: the source cannot be reached
  (`source_unreachable`), or the capture account's gate keeps the statement
  from it (`capture_gate`). A NOTICE comes with the answer; drivers that
  drop notices, or `client_min_messages` above `notice`, hide it. `/status`
  counts the heavy statements answered this way under
  `heavy_older_on_copy`, by kind: `tails_not_ready` (from the snapshot
  alone) and `older_than_earlier` (older than an earlier answer on the
  connection); the router's log says it at info level once a minute, and
  says the same of the light statements sent to the source for it, which
  `/status` counts under `copy_too_old`. A table that cannot have recent
  changes laid over it at all (capture does not record it, its key is of a
  type they do not take, they stopped over their memory budget until the
  next snapshot), and a statement whose tables cannot be told from its text
  (a name with a letter outside ASCII, say), are treated the same way: the
  source answers a light statement, and a heavy one is answered from the
  snapshot with a NOTICE that says why. The MySQL port answers those from
  the snapshot with nothing said. The recent changes can be missing in
  these cases:
  - **Right after a snapshot update**, each table's recent changes are
    gathered again from the new snapshot on, which takes a few seconds; until
    then light statements on that table go to the source.
  - **The first statement on a table** after the router starts, or after the
    server turns to fresh mode, starts gathering that table's changes: it,
    and any light statement in the next moments, may still go to the source.
    This moves light reads to the source for a few seconds after each start,
    as on the MySQL router; heavy ones stay on the copy.
  - **A table with no write since capture started** has no recent changes to
    lay over it, which is the right answer for that table alone. But a
    statement answers fresh only when every table it reads does, so a join
    with such a table is not answered fresh for any of its tables.
  - **Waiting for the source** (`BINTRAIL_SQL_FRESH_WAIT`) does not apply to
    PostgreSQL yet: a statement does not wait for the newest changes to
    arrive before it reads.
- **During an update of the recent changes, a statement does not wait, and
  may answer from the version before that update, with no notice.** That is
  usually seconds behind, and a minute or more in a long update. On
  PostgreSQL there is no switch to make it wait. What does protect is partial:
  a connection the source already answered about a table waits for the copy
  to reach that answer, or goes to the source, so it does not read back in
  time; that does not cover an application that writes on one connection and
  reads on another. A table with no version yet (the first statement on it,
  the first after a new snapshot) does wait for the running update, for at
  most half of the statement's time limit (30 of 60 seconds by default); past
  that it goes on as described above. While the index holds no captured
  change at all, the first change can be missing from statements that run
  during the update that brings it.
- **If capture falls behind, the copy falls behind with it, as a replica
  does.** The port keeps answering from the copy and does not tell the
  client. A server's lag limit, `max_behind_source_seconds`, is off by
  default, as on the MySQL port. Set it with `PUT /api/servers/{id}/sql-mode`
  and `{"max_behind_source_seconds": 300}`, and with a forwarding user a
  statement on a copy further behind than that goes to the source
  (`copy_behind_source`, or `copy_age_unknown` when the lag cannot be told).
  Capture's state is read at most every 30 seconds, so a limit is not kept
  to the second.

  A statement that reads a table from its snapshot alone (every table read
  in fast mode; in fresh mode a table with no recent changes, or one whose
  changes are not ready) is measured by what the snapshot's files record:
  each file holds every change committed before an instant written in it,
  and the statement is as far behind as the oldest such instant of the
  tables it reads, by the router's clock. That number errs old, with the
  limits named at the end of this list:
  - It sits a minute before the moment the file was written at, so a
    snapshot just taken reads about a minute behind. A limit under that
    sends every such statement to the source.
  - A table with no change is published in the next snapshot as the file it
    was, with the instant of the update that last wrote it. The update
    records, beside the snapshot, that it found the table unchanged through
    its own instant, and a statement that reads the table is placed by that
    instant: as old as the update that carried it. A snapshot published by a
    DBTrail from before this record named the instant, or by a full read,
    leaves such a table as old as the update that last wrote its file.
  - A source with no write since the snapshot makes the lag grow though
    nothing is missing, and so does a capture that stopped: capture's state
    is not asked for this number.
  - A full read's instant is the source's clock; an update's is the older of
    the commit time of the newest captured change and the clock of the
    machine that ran the update. So that a source clock ahead of the
    router's does not make a file look new, the instant is never later than
    when the file was last written, by the router's machine.
  - Three cases can still read younger than the data is. With a source clock
    ahead of the router's, a file that took minutes to write can read
    younger by up to the lesser of the clock's lead and the time the write
    took. A schema removed from a server and added back later leaves the
    changes made in between uncaptured, and nothing records that gap (fresh
    mode has the same limit). A publication that does not publish `TRUNCATE`
    keeps the rows a `TRUNCATE` removed, under a recent age.

  A file that does not record the instant has no age and its statements go
  to the source under any limit (`copy_age_unknown`): a full read taken by
  a version before 0.137.0 that no snapshot update has written again since,
  a copy that is not in a local folder. The next snapshot update or full
  read of the table records it. The same goes, for as long as it lasts, for
  a table capture lost or dropped changes of since its rows were read, a
  table outside the schemas the server captures now, a capture that has
  saved no state for more than a minute after the file was read or written,
  a server whose captured schemas are not known to the console, and an index
  that cannot be asked what capture lost. In fast mode, pick a limit above
  the time between snapshot updates plus a minute, or the copy answers only
  right after each update.
- **The copy answers what it answers as PostgreSQL does.** With the server's
  forwarding user, each statement is decided on its own: the copy answers it
  when everything in it is known to give PostgreSQL's answer there and its
  plan on the source is expensive, and the source otherwise, read-only (see
  [Which side answers a statement](#which-side-answers-a-statement-on-the-postgresql-port)).
  A transaction block the client opens, and a catalog statement the copy does
  not answer, go to the source too (see
  [Transactions on the source](#transactions-on-the-source-the-forwarding-user)).
  A server the port cannot forward for is not served at all
  ([below](#the-port-serves-a-server-only-when-it-can-forward)). `round()` and `avg()` are
  written PostgreSQL's way on every connection (see
  [Which side answers a statement](#which-side-answers-a-statement-on-the-postgresql-port)):
  `round(avg(amount), 2)` of a `numeric` is `500.00`, as on the source, not
  `500`. A division or an `avg()` of a `numeric` written without a `round()`
  is the one place where the copy's text is not always the source's: the
  copy answers the same quotient, a `numeric`, with 16 decimals, where
  PostgreSQL writes 12 for a quotient of 10000 and more and 20 for one
  below 1 (see
  [Which side answers a statement](#which-side-answers-a-statement-on-the-postgresql-port)).
  On a server that hides tables or columns, which sends nothing to its
  source, a `round()` or an `avg()` the copy would
  write otherwise (`avg()` of a `numeric`, `round()` of a `double precision`,
  a `round()` beside a `UNION`) is refused with error `0A000`, never answered
  with other digits. A statement that is not a
  read is refused with an error. Unqualified names
  resolve in `public` until the client sets `search_path` (see
  [Session settings](#session-settings-and-query-cancel-on-the-postgresql-port)). NULL order, integer division and text comparison follow
  PostgreSQL, and each type reads as [the table below](#how-each-type-reads-in-sql-on-the-copy)
  says; the differences listed there apply here too.
- **Each column carries its PostgreSQL type**, and each value is written the
  way PostgreSQL writes a value of that type (`t`/`f`, `{a,b}`,
  `2026-03-04 05:06:07+00`, `\xdead`, `-0`, `NaN`). A column of the table
  keeps the type, type modifier and size the source announces for it:
  `integer`, `bigint`, `smallint`, `numeric(p,s)`, `real`, `double precision`,
  `boolean`, `date`, `timestamp`, `timestamptz`, `time`, `timetz`, `uuid`,
  `bytea`, `text`, and arrays of one dimension of those. So `pgx` returns an
  `int64` or a `time.Time`, psycopg an `int`, a `Decimal` or a `datetime`, and
  JDBC's `getObject` a `Long`, a `BigDecimal` or a `Timestamp`, as they do from
  the source. When a driver asks for results in binary (`pgx` and JDBC do for
  common types, psycopg on a binary cursor), they are sent in binary, the
  same bytes the source sends. Some columns are announced as `text`, with the
  text PostgreSQL writes:
  - `json`, `jsonb`, enums and the other types the copy keeps as text (the
    [table below](#how-each-type-reads-in-sql-on-the-copy) lists them);
  - `varchar(n)` and `char(n)`, except a column of one of those types that the
    statement's own select list returns as it is, named by itself
    (`c_last`, `c.c_credit`), which is announced with its type and length as
    on the source. Not when a `UNION`, `VALUES` or a cast anywhere in the
    statement may change it, or behind a `*`. A `char(n)` is sent without its
    padding either way;
  - `interval`: JDBC reads a column of that type by asking the server's
    catalog about the type, which this port answers only for the types it
    announces, so `getObject` would fail; as text every driver reads it;
  - a value of a type the copy has and PostgreSQL does not (a struct, a map,
    an array of arrays);
  - time travel (`_flashback`, `_snapshot`) and `SHOW`.

  `infinity` and `-infinity` in a `date`, `timestamp` or `timestamptz` column
  read as the source writes them: the words in text, and in binary the ends of
  the count PostgreSQL sends (the largest and smallest 32-bit day for a `date`,
  64-bit microsecond for a timestamp), in arrays too.

  An expression's type is the one the copy computes it with. Where that is
  not PostgreSQL's, the port converts these to PostgreSQL's type before it
  answers, so a driver reads the same whole number type from the port as from
  the source, in text and in binary:
  - `length`, `char_length`, `character_length`, `position`, `strpos` and
    `ntile` are an `integer`;
  - `sum` of a `smallint` or an `integer` is a `bigint` (of a `bigint` it is a
    `numeric`, as on PostgreSQL).

  That holds under an alias, in a subquery or a `WITH`, behind `SELECT *`,
  as a window (`sum(x) OVER (...)`), inside another expression
  (`length(x) + 1` is an `integer`, `sum(x) + 1` a `bigint`) and in what a
  prepared statement announces before it runs. No value and no column heading
  changes with it. A function is converted at every place a statement calls
  it, or at none; it is at none, and keeps the copy's type, when the
  statement:
  - calls it in an item with no `AS` of a subquery's select list, or of a
    select list that holds a `*` (`SELECT *, length(x) FROM t`): give the
    item a name (`length(x) AS n`) to get PostgreSQL's type;
  - also calls it inside a `round()`, `floor()` or `avg()` the port rewrites;
  - uses its name where a table's may stand (`FROM (...) length(a)`,
    `substring(x FROM length(x))`);
  - is longer than the port takes once converted, or nests the calls more
    than 32 deep.

  `sum` also stays a `numeric` where PostgreSQL has a `bigint` when its
  argument is a name the statement defines itself (`SELECT sum(n) FROM (SELECT
  qty AS n ...)`; on a connection that can reach its source that one is a
  `bigint` too), a prepared statement's argument with no cast of its own in
  the value being summed (`sum(qty + $1)`; write `$1::int`), a column that is
  an `integer` in one table and another type in another, or anything but whole-number columns, numbers, casts, `CASE` and
  `+ - * / %` between them, and in a statement of more than a few thousand
  words or one that names columns in a list (`AS t(a, b)`). If the port reads
  a sum's argument as a whole number and the copy finds it is not one, the
  statement fails with `the copy cannot tell this sum's type as PostgreSQL
  would; cast its argument (sum(x::numeric))` rather than answer a rounded
  sum: write the cast the message names (with a forwarding account the source
  answers instead).

  These carry another type than on PostgreSQL, with the same value:
  - `extract` of a whole field (`year`, `month`, `day`...) is a `numeric` as
    on PostgreSQL, announced as a `numeric(38,0)` where PostgreSQL announces
    no precision; `date_part` is a `bigint` (PostgreSQL: `double precision`);
  - a `NULL` alone in the select list is an `integer` (PostgreSQL: `text`);
  - a `date` less a `date` is a `bigint` (PostgreSQL: `integer`);
  - a `smallint` with a number (`s + 1`) stays a `smallint` (PostgreSQL:
    `integer`), and is an error where the result passes 32767;
  - arithmetic over a `real` column is a `real` (PostgreSQL: `double
    precision`), and `sum` of one a `double precision` (PostgreSQL: `real`).

  Also not PostgreSQL's: a `round()` the copy answers is PostgreSQL's
  `numeric`, with exactly the decimals PostgreSQL writes, on every
  connection (`avg()` of a `numeric` or of whole numbers and a division of a
  `numeric`, which PostgreSQL writes with 12 to 20 decimals, are a `numeric`
  of 16 decimals on the copy; on a server that hides tables or columns such an
  `avg()` is refused), and an aggregate or a literal of a `numeric` keeps its
  precision and scale here (`numeric(10,2)`) where PostgreSQL reports none. A
  `numeric` declared without precision is a `numeric(38,18)` here and is
  written with its 18 decimals (`12345.678000000000000000` where the source
  writes `12345.678`). A value with no binary form for its type (a date past
  year 9999) is refused with error `0A000` when a client asks for binary, and
  sent as text when it asks for text.
- **A column with no name of its own is headed as PostgreSQL heads it**:
  `count(*)` is `count`, a function call takes the function's name, a cast of
  an expression takes the type's name (`int4`, `numeric`, `timestamptz`), and
  an operator or a constant is `?column?`. A few cases keep the copy's own
  heading, so give the column a name (`AS n`) when the heading matters there:
  a statement whose select list holds a `*` next to an unnamed expression, a
  cast of an expression to `text`, `varchar`, `char`, `real` or `float`, a
  column written with upper-case letters inside a cast, and `VALUES` lists.
- **Prepared statements and parameters work**: the port speaks the simple and
  the extended query protocol, so `psql`, JDBC, `pgx` in its default mode
  and psycopg 3 connect as they are. Each argument is written
  into the statement as a value before the copy runs it, and the statement then
  runs exactly as if it had been typed with that value; whatever the simple
  protocol refuses (a write, `SET ROLE`) is refused here with the same
  error. Four things to know:
  - The port does not work out a parameter's type from the statement, as
    PostgreSQL does: it tells the driver the type is unknown. An argument the
    driver sends without a type is read as the type its place needs
    (`id = $1` compares as a number), but where its place does not decide, as
    in `$1 + 1`, give it one: `$1::int + 1`.
  - When a driver asks for a statement's columns before running it (pgx does,
    JDBC sometimes), the port asks the copy for them without reading a row.
    A statement the copy cannot ask that way (`DESCRIBE`, the copy's own
    `SHOW TABLES`) is described as returning no rows; with `pgx` run those
    with `QueryExecModeSimpleProtocol`. `SHOW` of a setting is answered by
    the port, and described.
    The columns said this way keep the copy's own heading where the statement
    gives one no name (`count(*)` is `count_star()`), so name such a column
    (`AS n`) when the heading matters to a driver that describes first.
  - `DEALLOCATE` and `DEALLOCATE ALL` drop the statements the driver prepared,
    as on PostgreSQL. psycopg 3 sends the second after a rollback; up to
    0.179.0 it was refused and the connection failed
    ([#3970](https://github.com/dbtrail/dbtrail/issues/3970)).
  - `BEGIN`, `COMMIT` and `ROLLBACK` move the transaction status the driver
    sees, and after an error inside a block every statement is refused until
    `ROLLBACK`, as on PostgreSQL. They do not make a snapshot: each statement
    reads the copy as it is when it runs. A driver that fetches a few rows at a
    time (JDBC with `setFetchSize` and autocommit off) works; the port still
    computes the whole answer first, under the same row cap.
- **The login is SCRAM-SHA-256.** The client proves it knows the password and
  the password itself never crosses the network, with TLS or without. The port
  never asks for the password in clear text, so a client needs SCRAM support:
  libpq 10 or later (`psql`, psycopg), JDBC 42.2 or later, or any `pgx`. Over
  TLS the port also offers SCRAM-SHA-256-PLUS, which binds the login to the
  certificate the client saw, so a client with `channel_binding=require`
  refuses anything that relays between it and the port.
- **Before the login.** A connection holds one of the port's places
  (`--max-connections`) from the moment it is accepted. It has **30 seconds**
  to finish logging in, and then it is closed. Until it has logged in, one
  message from it may be at most **64 KB** (a larger one ends the
  connection); after the login a statement may be up to 16 MB. When every
  place is taken and a new connection arrives, the port looks for a
  connection that has held its place for **more than 1 second without
  sending its proof of the password**: the one that has waited longest loses
  its place to the newcomer (one that sent nothing at all before one that
  started its login), and is closed without a word. A client that was only
  slow connects again. A connection whose proof reached the port keeps its
  place while the proof is checked and its server is opened, and a
  connection that has logged in is never closed to make room: when every
  place is a client's, the newcomer gets `53300` (the limit is reached), as
  before. The port still belongs behind a firewall or a proxy that limits
  who may connect. Closing the connection that waited longest protects the
  port from connections that sit idle; it does not protect it from a client
  that connects again as fast as it is closed, and it is not a limit per
  address.
- **TLS with the MySQL port's certificate.** Give the same files the MySQL port
  takes (`router --tls-cert`) with `--tls-cert` and `--tls-key`, and a client
  that trusts their CA connects with `sslmode=verify-ca`, or
  `sslmode=verify-full` with the name the certificate holds:

  ```
  psql "host=db.example.com port=5433 dbname=<server> user=dbtrail_connect sslmode=verify-full sslrootcert=ca.pem"
  ```

  With no certificate set, a client that asks for TLS still gets it, with a
  certificate made up at start: `sslmode=require` works, and `verify-ca` and
  `verify-full` refuse it. The files are read when the process starts, so a
  renewed certificate is served after a restart; one that expired is served
  all the same, with a warning at start, and a file that cannot be read stops
  the process before it listens, with the reason. Clients that start TLS
  directly (`sslnegotiation=direct`, PostgreSQL 17) are taken too.
- **TLS is offered, never required**, as on the MySQL port: a client that asks
  for no TLS (`sslmode=disable` or `allow`) is answered in clear text. Its password still does not cross the
  network, but its rows do. A client that must not read rows in clear text
  sets `sslmode=require` or stricter; that is also what keeps something in
  the middle from turning TLS off.
- **Any address.** `--listen` takes any host:port, `0.0.0.0:5433` included. An
  address other machines reach is named at start, since whoever reaches it can
  try the port's password; keep it behind a firewall as you would the MySQL
  port.
- **Session settings and query cancel** are taken as PostgreSQL takes them;
  [below](#session-settings-and-query-cancel-on-the-postgresql-port).
- A result with more rows than the port's row cap, or with a cell longer than
  the cap on one cell, is refused, not cut: add a `LIMIT`, or select part of
  the long column.
- **Results being sent are held in memory up to 256 MB in all.** The port
  builds a result whole and keeps it until the client has read it. While it
  holds 256 MB of results for clients that have not read theirs yet, the next
  statement is refused with error `53000` before it runs; run it again once
  the other clients have read their answers. Time travel answers are counted
  too. A client that asks for a result and reads nothing of it for 60 seconds
  is disconnected, and what the port held for it is freed. There is no flag
  for this size; the MySQL port holds the same amount.
- **Time travel on the same connection**: one row as it was at a past moment,
  from the server's change history and snapshots.

  ```sql
  SELECT * FROM _flashback.orders AS OF '5 minutes ago' WHERE id = 42;
  SELECT * FROM _snapshot.orders  AS OF '2026-07-01 09:00:00' WHERE id = 42;
  ```

  The `WHERE` is on the table's primary key. A table with no captured change yet
  is read by the key its own snapshot records (#3958).

  A whole table as of a moment is refused here (use `bintrail-pg reconstruct`
  or the web interface). A server that hides rows or columns refuses time
  travel on this port, with the reason: time travel reads the history
  directly, past the views that hide them.

What the process may use is said where it is started, with defaults that fit
beside capture on the recommended machine (8 cores). Each statement may take
the SQL memory, so four at once can take 8GB, plus the recent changes fresh
mode holds (up to a fifth of the process's memory for each server in fresh
mode): on a 16GB machine, set `--workers 2`.

The threads of each statement are worked out from the machine unless
`--threads` gives a number: the vCPUs this process may use shared among the
`--workers`, rounded up, between 1 and 16. The worker kept for short
statements gets the same number. So with the default 4 workers, 8 vCPUs give
2 threads each and 16 give 4; with `--workers 2`, 8 vCPUs give 4. The vCPUs are what the Go runtime counts for the
process (`GOMAXPROCS`): the CPUs it may run on and, in a container, its CPU limit,
rounded up and, on a machine with 2 CPUs or more, never below 2 (a limit of
1 or 1.5 CPUs counts as 2); a `GOMAXPROCS` set in the environment is
used as it is. It is worked out once, at start; the start-up lines say the
number and where it came from. More threads let one statement use more
memory: a large join that fits its `--sql-memory` at 2 threads may spill to
disk, or fail, at 16 on a 64 vCPU machine; lower `--threads` or raise
`--sql-memory` for it.

Why vCPUs and not cores, and why round up: the reports are CPU-bound, and a
thread with no core to run on waits at no cost, while a core with no thread
stays idle. Measured with 3 reports at once over a real copy, on a 16 vCPU
Intel machine (two hyperthreads per core), 6 threads each answered 72.8
reports a minute and 3 threads 58.8, with the machine 46 % idle. On Graviton
and AMD, where a vCPU is a core, 3 or 4 threads gave the same (within 2 %).
With fewer threads one report alone takes longer (21 % with 3 threads instead
of 4 on Graviton); on a full machine the reports together kept the same pace
there, and on Intel with hyperthreads more threads finished more. The statements the router passes to your
PostgreSQL are kept fast by the workers' lower CPU priority (below), not by
leaving cores free.

Why the worker kept for short statements is not counted: it is almost never
busy, since what it runs reads one table, joins nothing and ends in
milliseconds. Counting it gave a vCPU's worth to a worker that sat idle. With
`--workers 2` on 8 vCPUs and two heavy reports running all the time, 3
threads each kept 6 of the 8 vCPUs busy and left the machine about 30 % idle,
and the median report took 4.7 s instead of 3.8 s with 4. When the kept
worker does run beside the reports, the vCPUs are over-subscribed for a
moment, by a quarter with the default 4 workers and up to twice with
`--workers 1`; 12 threads on 8 vCPUs cost nothing measurable.

Capture comes first on the cores. The compose service and the packaged
systemd unit run this process at a lower CPU priority than capture
(`cpu_shares: 256`, `PG_ROUTER_CPU_SHARES` in the compose `.env`;
`CPUWeight=25` in the unit), as they run the MySQL router: when every core is
busy, capture and the snapshot update are served first and the statements
here take longer. The process does not read that priority; `--workers` and
`--threads` stay as set (`--threads auto` counts the vCPUs, not the priority). Started by hand it has the priority of whatever
starts it.

Inside the process, the router's own work comes before the copy's. Each
statement on the copy runs in a worker process of its own, started 10 nice
steps below the router (`BINTRAIL_SQL_WORKER_NICE`, 0 to 19; `off` runs them
at the router's priority). While the machine has idle cores this changes
nothing. When reports fill every core, the statements the router passes to
your PostgreSQL get a core first instead of waiting behind DuckDB's threads,
and the reports take a little longer. The step is relative: a router that
already runs at nice 5 starts its workers at 15, never higher than 19. Linux
only; lowering a priority needs no privilege, so it works in an unprivileged
container. A worker that cannot be lowered runs at the router's priority, and
the log says why once (`statements run at the same CPU priority as this
process`). Where the workers' cgroups have the `cpu` controller enabled (it is
not the case in the compose stack or the packaged units, which enable memory
only), each worker competes as a group of its own and the step has no effect.

| Flag | Environment variable | Default | What it does |
|---|---|---|---|
| `--listen` | `BINTRAIL_PG_ROUTER_LISTEN` | `127.0.0.1:5433` | Where the port listens |
| `--tls-cert` | `BINTRAIL_PG_ROUTER_TLS_CERT` | none: a certificate made up at start | The certificate (PEM, its chain after it) a client that asks for TLS gets. Requires `--tls-key` |
| `--tls-key` | `BINTRAIL_PG_ROUTER_TLS_KEY` | none | Its private key (PEM, not encrypted with a passphrase) |
| `--workers` | `BINTRAIL_PG_ROUTER_WORKERS` | 4 | How many statements run on the copy at once (1 to 16). The rest wait their turn. The copy has one worker more, kept for statements that read one table and join nothing, so it runs up to this plus 1 at once ([why](#the-copys-worker-for-short-statements)) |
| `--threads` | `BINTRAIL_PG_ROUTER_THREADS` | `auto` | Threads each statement may use (1 to 16), or `auto`: the vCPUs over `--workers`, rounded up ([above](#sql-on-the-copy-from-psql)) |
| `--sql-memory` | `BINTRAIL_CONSOLE_SQL_MEMORY` | 2GB, or the value saved in the web interface | Memory each statement may use |
| `--max-connections` | `BINTRAIL_PG_ROUTER_MAX_CONNECTIONS` | 256 | Clients connected at once (1 to 1024). One more is refused with an error |
| `--max-source-connections` | `BINTRAIL_PG_ROUTER_MAX_SOURCE_CONNECTIONS` | 16 | Connections to the servers' own PostgreSQL held at once, every server together (1 to 1024). A client holds one while a statement the source answers, its plan, or its transaction block runs there; past the limit the statement that needed one waits for one to be given back, up to 30 seconds, and is then refused (`53300`) |
| `--max-wait` | `BINTRAIL_PG_ROUTER_MAX_WAIT` | none | How long a statement waits for its turn before it is refused (`53000`, `copy_wait_timeout`; it is not sent to the source) |
| none | `BINTRAIL_PG_ROUTER_MEMORY_WAIT` | `5s` | How long a report waits for memory when another runs on the copy, up to `1m`; past it the source answers it (`copy_no_memory`). `off`: none waits ([how](#a-report-without-memory-to-run)) |
| `--sql-port-max-rows` | `BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS` | 200,000 | Most rows one statement returns; a result with more is refused with `54000`, not cut |
| `--token` | `BINTRAIL_CONSOLE_TOKEN` | none | The access token, one more password. It does not open the port |
| `--servers-file` | `BINTRAIL_CONSOLE_SERVERS` | `~/.config/bintrail/console-servers.yaml` | The servers file the web interface manages. Read, never written |
| `--drain-timeout` | `BINTRAIL_PG_ROUTER_DRAIN_TIMEOUT` | `30s` | When the router is stopped, how long the statements still running have to finish ([below](#stopping-the-postgresql-router)) |

#### Stopping the PostgreSQL router

When the router is stopped (SIGTERM or SIGINT), it first reports itself not
ready on `/readyz`, then closes the port to new connections and tells each
connection waiting for its next statement that the server is shutting down
(`FATAL 57P01`, as PostgreSQL does), which closes it. A transaction block
open on your PostgreSQL ends with its connection, rolled back. The
statements already running have `--drain-timeout` (default `30s`) to finish
and be answered; past it each one is stopped and its client gets `57P01`
(`admin_shutdown`). A second SIGTERM, or `--drain-timeout 0`, stops them at
once. Whatever stops the router must wait longer than the timeout: the
Docker Compose stack gives `pg-router` 40 seconds (`stop_grace_period`),
the packages' `bintrail-pg-router.service` 45 (`TimeoutStopSec`). Turning the port off in the web
interface, or replacing its password, still ends the connections after 5
seconds, as before; during a stop it stops the running statements at once.

With `--status-addr`, the same address answers `GET /readyz`, with no
password: `200 {"ready":true}` while the router is not stopping, the port is
open, the servers file and the port's settings were read without an error in
the last 30 seconds, and at the last check (every 30 seconds) at least one
PostgreSQL server's copy could be read, when any has a snapshot (one that
cannot be read among others is in the log and in `/status` under
`copies_unreadable`); otherwise `503`
with plain reasons that never name a server or carry an error's text (the
router's log has those). Point a load balancer's or Kubernetes' readiness
check at it.


### Session settings and query cancel on the PostgreSQL port

What a driver sets for its session, with `SET` or in its connection
parameters, is answered here as PostgreSQL answers it: the same `SET` and
`SHOW`, the same values, and a `ParameterStatus` to the client when a reported
setting changes. Nothing that would change an answer is taken and ignored:

| Setting | On this port |
|---|---|
| `TimeZone` (`SET TIME ZONE`) | **Applied.** The statement runs in the zone (a cast to `date`, `date_trunc`, a literal without an offset), and a `timestamptz` is written in it (`2026-01-01 05:00:00-05`). A name of the time zone database (`America/Bogota`; `america/bogota` is taken too), a name of UTC, or `GMT` with a whole-hour offset as JDBC writes one (`GMT-05:00`). An offset as a number (`SET TIME ZONE -5`) or an interval is refused: name the zone (`Etc/GMT+5` is five hours behind UTC). A zone the copy's engine does not know, or knows with other offsets than this host, is refused. One difference is known: the engine reads `Europe/Amsterdam` before 1937 without its local mean time (+00:19:32), so a cast or `date_trunc` of such an instant there is off by those minutes; the `timestamptz` itself is written right. |
| `search_path` (`SET SCHEMA`) | **Applied**, to one schema of the copy: unqualified names resolve there, `current_schema()` says it, time travel reads it. `"$user"` and `pg_catalog` may be in the path; a second schema, or one the copy does not have, is refused. |
| `statement_timeout` | **Applied.** A statement that runs past it stops with `57014 canceling statement due to statement timeout`. The port's own cap (five minutes) still applies. |
| `application_name`, `client_min_messages` | **Applied.** |
| `extra_float_digits` 1 to 3, `DateStyle` `ISO, MDY`, `client_encoding` `UTF8` (or `SQL_ASCII`), `lock_timeout`, `IntervalStyle` `postgres`, `bytea_output` `hex`, `standard_conforming_strings` `on`, read committed, read only | **Taken; they change nothing this port answers.** PostgreSQL 12 and later write the same digits for an `extra_float_digits` of 1, 2 or 3; the copy takes no lock. |
| `extra_float_digits` 0 or less, another `DateStyle`, `IntervalStyle`, `bytea_output` or client encoding, `standard_conforming_strings` off, `REPEATABLE READ`, `SERIALIZABLE`, `READ WRITE`, `SET ROLE`, `SET SESSION AUTHORIZATION` | **Refused, with the reason** (`0A000`): the port would answer otherwise than the setting says. Each statement reads the copy as it is when it runs, so no snapshot is kept across statements. |
| A name the port does not take | **Refused** (`42704`); `SHOW ALL` lists the ones it takes. |

A setting in the connection parameters (JDBC sends `TimeZone`, `DateStyle`
and `extra_float_digits` there; libpq sends `PGOPTIONS` as `-c name=value`) is
taken the same way, and is what `RESET` goes back to; a value refused there
ends the connection with the reason. In a transaction block a `SET` is undone
by `ROLLBACK` and by an error in the block, and a `SET LOCAL` ends with the
block, as on PostgreSQL. `SELECT version()` answers `PostgreSQL 14.0 ...`,
which is what SQLAlchemy (and Superset) read on connect.

**Query cancel works**: each connection is given a process number and a secret
key (`BackendKeyData`), and a cancel request with both, from `psql`'s Ctrl-C,
JDBC's `setQueryTimeout` or `cancel()`, psycopg's `cancel()` or `pgx`, stops
the statement the copy is running for that connection. It answers
`57014 canceling statement due to user request` and the connection stays
open. The request is taken in clear text and over TLS (`psql` 16 and psycopg
send it in clear text even on a TLS connection; it carries no password), and
also when the port has all the connections it takes.

Time travel reads its `AS OF` moment in UTC, so under another `TimeZone` it
is refused with the reason: `SET TimeZone = 'UTC'` first. Its columns are text,
written as the change history holds them. On `bintrail-pg flashback`, which
answers time travel only, `TimeZone` is UTC only, at connect too: start a JDBC
client with `-Duser.timezone=UTC`.

### Transactions on the source: the forwarding user

A transaction block a client opens on the PostgreSQL port (`BEGIN` or
`START TRANSACTION` to `COMMIT` or `ROLLBACK`) runs on the server's own
PostgreSQL, every statement in it, and so does a statement on the system
catalog that the port does not answer from the copy
([below](#listing-schemas-tables-and-columns-on-the-postgresql-port)), and
every statement outside a block that the copy is not known to answer as
PostgreSQL does
([below](#which-side-answers-a-statement-on-the-postgresql-port)). It needs the
server's **forwarding user**, a role of its own on the source:

```sql
CREATE ROLE app_ro LOGIN PASSWORD <a password>;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO app_ro;
```

`server add` takes it when the server is added: it asks for it on a terminal,
or reads `--forward-user app_ro`, or `[dbtrail-forward]` in the option file.
To set or change it on a server that is already added:

```bash
bintrail-console server forward-user <server> -u app_ro -p
```

or in the web interface, edit the server (**Advanced: use a separate forwarding
user**, then Forwarding user and password). It is
laid over the source's own address, database and parameters (`sslmode`
included), and must be another user than the one DBTrail captures with: the
port never runs anything as that one, which holds `REPLICATION` and reads every
published table, unless the server says yes to that
([below](#forwarding-with-the-capture-account)). A server with neither is
[not served](#the-port-serves-a-server-only-when-it-can-forward). Changing the forwarding user, or removing the
server, closes the connections that use it; clients reconnect.

- **Read-only, three ways.** A statement that is not a read is refused before
  it is sent (`25006`, naming `INSERT`, `UPDATE`, `CREATE`...). The connection
  to the source is opened with `default_transaction_read_only = on`, so
  PostgreSQL itself refuses what the text does not show (a function that
  writes, a `WITH` that deletes, `SELECT ... INTO`, `nextval`). The port watches
  that setting, which PostgreSQL 14 and later report, and closes the connection
  if anything turns it off. A source older than 14 is not forwarded to.
  `BEGIN READ WRITE` and `SET default_transaction_read_only = off` are refused.
- **The text is read as PostgreSQL reads it, and what cannot be read is not
  sent.** Before a statement goes to the source the port cuts it into words the
  way PostgreSQL's own scanner does: a `--` comment ends at a line feed or a
  carriage return, block comments nest, an `E'...'` string and a dollar quote
  start only where PostgreSQL starts one, and a string written in two pieces
  a line apart is one string. A text it cannot cut with certainty (a quote or
  a comment left open, a character that is not SQL outside a string) is
  refused with `0A000` and nothing of it is sent.
- **`BEGIN`, `COMMIT`, `ROLLBACK` and `SET TRANSACTION` are sent in the port's
  own words**, written from what it read of yours (`BEGIN READ ONLY`, with the
  isolation level you named), never as your text. After its `BEGIN` the port
  asks the source whether the block is read-only, in the same round trip, and
  uses the block only when the answer is yes; otherwise the connection to the
  source is closed and the statement answers `08006`.
- **Refused by name**: `COPY` (`0A000`; read rows with `SELECT`), `LISTEN` (a
  notification would reach the client only when it next sent a statement),
  `NOTIFY` and `pg_notify()`, `DO`, `PREPARE`/`EXECUTE`, advisory locks,
  `set_config()`, `dblink`, and names written with `U&"..."` escapes. A
  transaction statement inside a longer text (`SELECT 1; COMMIT`) is refused:
  send it on its own.
- **Refused although it begins as a read** (`25006`): `SELECT ... INTO`, a
  `SELECT` that locks its rows (`FOR UPDATE`, `FOR SHARE`), a `WITH` that
  holds an `INSERT`, `UPDATE`, `DELETE` or `MERGE`, and `EXPLAIN` of anything
  but a query. PostgreSQL refuses each of them in a read-only transaction
  too; the port says so first, with the reason.
  In a `WITH`, an `EXPLAIN` or a `DECLARE`, a column or alias named `insert`,
  `update`, `delete` or `merge` has to be written in double quotes.
- **Functions that act beyond a read are refused by family** (`0A000`),
  schema-qualified or quoted alike: stopping or cancelling a session
  (`pg_terminate_backend`, `pg_cancel_backend`), the server's files
  (`pg_read_file`, `pg_ls_*`, `pg_stat_file`), large objects (`lo_*`), WAL,
  backups, replication slots and origins, `pg_logical_emit_message`,
  `pg_reload_conf`, the statistics resets (`pg_stat_reset*`), `nextval` and
  `setval`, `txid_current` and `pg_current_xact_id`, and `ts_rewrite`.
  `query_to_xml` and `ts_stat`, which run a text as a statement, are sent only
  when that text is a plain string written in the statement and is itself a
  read. Most of these an ordinary role cannot run anyway; the ones it can
  (`pg_logical_emit_message`, `txid_current`, cancelling its own sessions) are
  not stopped by a read-only transaction, which is why the port refuses them.
- **The source's answers as it gives them**: its rows as they come, never held
  whole in this process; its errors with their code, detail and position, which
  fail the block as on PostgreSQL; its notices (`RAISE NOTICE`). Savepoints
  (`ROLLBACK TO SAVEPOINT` brings a failed block back, and the session's
  settings to what they were at the savepoint, as psql's `ON_ERROR_ROLLBACK`
  and JDBC's `autosave` expect; a savepoint's name is told apart as
  PostgreSQL tells it, so `"A"` in quotes is not `a`),
  cursors and the extended protocol work as on the source: a statement a driver
  prepared outside the block (pgx, JDBC) is prepared on the source the first
  time it runs inside one. When the copy had described its columns with
  another type than the source sends in binary, that execution is refused with
  `cached plan must not change result type` (`0A000`), the words drivers
  prepare again on, never sent as the wrong value.
- **The session goes with it**: `TimeZone`, `search_path`, `statement_timeout`,
  `lock_timeout`, `extra_float_digits`, `client_min_messages` and the default
  isolation are set on the source before a statement is sent, and the formats
  the port writes in (`DateStyle` `ISO, MDY`, `IntervalStyle`, `bytea_output`,
  UTF8) are the source connection's from the start.
- **Cancel and disconnect reach the source.** A cancel request stops the
  statement there (`57014`); a client that leaves in the middle of a
  statement has it cancelled there. A source that does not stop a cancelled
  statement within ten seconds has its connection closed.
- **At most one connection to the source per client**, opened when a
  statement needs it and given back as soon as nothing of the client's lives
  there (the block ended, the batch synced, no portal open), so a connection
  pool's clients do not hold one each for good; at most
  `--max-source-connections` across every server. The next one is given the
  session's settings again, and a prepared statement is prepared there again
  the first time it runs; a cursor `WITH HOLD`, which would outlive the block,
  is refused. A connection that is lost, or whose read-only guard was turned
  off, is not replaced behind the client's back: a statement that needs the
  source answers `08006 ... reconnect` (a block open at that moment fails, and
  only its `ROLLBACK` is answered), while reads on the copy go on, except one
  the copy would answer with data older than what the source already
  answered that connection (see below), which gets the same `08006`.
- **Every wait for the source is bounded** by the port's five-minute cap on a
  statement, besides the client's `statement_timeout` and cancel. The wait
  for a connection there, when the port holds as many as it opens, is
  bounded by 30 seconds, the `statement_timeout` and a cancel request; one
  deadline covers every wait of a statement.
- **When the source cannot be reached**: `08001 cannot connect to the source`;
  when it refuses the forwarding user, `08004` with PostgreSQL's reason (not
  `28P01`, which would read as the client's own password being wrong). The
  `BEGIN` fails and the connection stays open on the copy.
- **TLS to the source** follows the forwarding user's URL: the source's own
  `sslmode` when the user was laid over it, `prefer` when none is written.
- `REPEATABLE READ` and `SERIALIZABLE` are still refused, as on the copy:
  inside a block the port still answers some statements itself (`SHOW`,
  the catalog statements it recognizes, time travel).


### The port serves a server only when it can forward

Since 0.140.0 the PostgreSQL port serves a server only when it can send what
the copy does not answer to the server's PostgreSQL: as a forwarding user of
the server's own ([above](#transactions-on-the-source-the-forwarding-user)), or
as the user DBTrail connects with
([below](#forwarding-with-the-capture-account)). Either one serves the
server; a server with neither is refused. Every statement the port serves leaves one audit record (`shim` / `sql.run`), whichever side answers it, under the server the client logged in to: `route` is `copy` or `source`, and `route_reason` says why. On the source a statement runs as the forwarding account, so this record is what names the statement and the client that sent it. A statement the source answers is recorded with the rows it relayed to the client. A statement that ran and failed is recorded too, on either side, with the rows it relayed (0 when none) and its error code (`error`): the text of an error can carry a value (`SELECT secret::int` names the secret), and one record per try keeps a column read that way, row by row, in the trail. What is refused before it runs is not recorded: by the port (a write, text it cannot read as a read, a copy too busy or too far behind) or by the copy before running it. A statement the copy fails and the source then runs leaves one record, the source's. A prepared statement is named with its arguments written in, as on the copy; when they cannot be written in, or the statement would pass 64 KB with them, it is named as the client wrote it and `params` lists each argument, cut at 256 bytes. A portal the client reads a few rows at a time is one record with all the rows it read, written when the portal ends; `portal_suspended` says the client ended it before its last row. Such a portal inside a long transaction block is recorded only when it ends, at the block's end at the latest, so if the process stops before that, the record is lost. The `BEGIN` and `COMMIT` of a block are not recorded; each statement in it is. A Describe the copy answers runs the statement there with no row and leaves a record of its own, as it did before (#3256). Where a person is asked, the
capture account is what is offered first: Enter is yes at `server add` on a
terminal, and the box is ticked on the web form of a new server. A script
that says nothing gets no. A forwarding user of its own that can only read
is still what this guide recommends, and nothing requires it; a server that
already forwards as the capture account needs nothing at the upgrade. A connection that could reach only the copy got,
for some statements, rows PostgreSQL would not return, with no error, so such
a connection is no longer made.

A client of a server the port cannot forward for is refused at login, before
any statement, with `FATAL` error `08004` that names the server, says why,
and gives both ways to serve it:

```text
FATAL:  the PostgreSQL port does not serve server "shop": it has no forwarding user, and forwarding as the account DBTrail captures with is turned off for it. ...
```

The reasons: no forwarding user and the answer about the capture account is
no; a saved forwarding user that is the user DBTrail connects with while that
answer is no (with the answer yes the port forwards as that account, behind
its gate); a saved forwarding user that cannot be read; a source URL the
capture account cannot forward over (a socket, a `replication` parameter, a
user named in a parameter); a server with no source.

Everything else of the server goes on: capture records its changes,
snapshots are taken, and the web interface and the MySQL port read it as
before. The daemon says once at boot, per server, that the port does not
serve it; the server's Overview has a card with the same words; and
`GET /api/servers` carries them in `pg_port_refused`. Once the server can
forward, the next connection is served, without a restart.

When the user DBTrail connects with is a superuser, or can bypass row-level
security (`BYPASSRLS`), the checks of `server add` and of the web form warn
(**Power of the user DBTrail connects with**), and so does saving the yes:
`server forward-user <server> --capture-account` prints the warning, and
the Servers page of the web interface shows it in a message that stays
until it is closed. What the port sends as
that user is still a read-only `SELECT` whose every table is a plain table of
the copy, and a table under row-level security is never sent; the warning
says that less power leaves less behind that check, and gives the statements
for a role that can only replicate and read the published tables, to point
the server's source at. A forwarding user of its own is not held to that
check: it reads whatever its own grants allow, so grant it only what the
port should read.

A server that hides tables or columns is refused at login the same way when
it cannot forward. When it can, it sends nothing to its source, as before:
the copy answers it alone. What such a server refuses changes in a later
release.

### A group of servers on the PostgreSQL port

Several PostgreSQL servers that hold the same tables (shards, one server per
customer) can be read as one. Name them as a
[server group](console.md#a-group-of-servers-that-hold-the-same-tables), then
connect with the group's name as the database and the port's own password:

```bash
bintrail-console server group set shards pga pgb
psql "host=127.0.0.1 port=5433 dbname=shards user=dbtrail_connect"
```

```sql
SELECT dbtrail_server, count(*), sum(total) FROM orders GROUP BY dbtrail_server;
```

Each table holds the rows of every server, with one more column in front,
`dbtrail_server`. The rules of a group are on the
[web interface's page](console.md#a-group-of-servers-that-hold-the-same-tables):
every server answers or the statement is refused, by name. On this port:

- **Only the copies answer, and nothing is sent to a PostgreSQL.** There is no
  one server that could answer for the others. So the servers of a group need
  no forwarding user, though each one alone is not served without one.
- **An answer that may differ from PostgreSQL's says so.** On one server, the
  port sends to its PostgreSQL what the copy is not known to answer the same.
  A group has nowhere to send it: what the copy is known to answer otherwise
  is refused, and any other statement the port would have sent is answered by
  the copy, with a `NOTICE` that says what in it may differ. A session time
  zone other than UTC is one of those.
- **Each server answers in its own mode**, fresh or fast, and a `NOTICE` lists
  the servers read, each snapshot's time and the last change captured. The
  answer is not one instant.
- **Time travel reads every server**: `SELECT * FROM _snapshot.orders AS OF
  '...' WHERE id = 42` returns the row of each server that had one then. As
  for one server on this port, it is one row by its primary key.
- **The catalog lists the group's tables** (`\dt`, `\d orders`, a tool's list
  of tables) with no primary key: the same id can be a row on two servers.
- **A table whose columns changed on a server since its snapshot is not
  noticed** on a group's connection: that check asks the source. The snapshot's
  columns answer until the next one.
- `BEGIN`, `COMMIT` and savepoints are accepted and hold no one moment: each
  statement reads the copies as they are when it runs. psycopg 3 needs them to
  connect through SQLAlchemy.
- **`SHOW dbtrail.router_status`** says the group, its servers and that
  forwarding is off. `/status` counts statements per server, and does not
  count a group's.
- An application login opens its server and no group. A group's name cannot be
  a server's.

### Forwarding with the capture account

A server can forward without a second role: say yes to forwarding with the
role DBTrail captures with.

```bash
bintrail-console server forward-user <server> --capture-account
bintrail-console server forward-user <server> --no-capture-account   # takes it back
```

In the web interface it is the box on the server's form (**Servers**,
**Edit**, or the form a PostgreSQL is added with): **Let the PostgreSQL port
send to this PostgreSQL, read-only and as the source user above, a SELECT the
copy does not answer**. It saves the same answer the two commands do. A
session that may not change servers sees the box and cannot change it, and
the SQL clients page says, for the server picked in the sidebar, what the port
sends to its PostgreSQL.

It is saved on the server and off until somebody says yes: a server added
before this existed, or one nobody answered for, does not forward with it. A
forwarding user of its own, when the server has one, is used instead. An edit
that points the source at another user or address takes the yes back, and the
form says so: the box has to be ticked again for the new one.

Removing the forwarding user is not the same in the two places. In the web
interface, **Remove the forwarding account** says the port then stops
forwarding for the server, so it also takes the yes back, before the user is
removed: nothing is sent to your PostgreSQL afterwards, and the save says so
from what DBTrail answered. To forward as the source user instead, tick the
box once the removal is saved. On a terminal, `server forward-user <server>
--remove` removes the user alone: with a yes saved, the source user takes its
place, and the command says so and names `--no-capture-account`. A server
that hides tables or columns sends nothing to your PostgreSQL whatever is
saved, and both the form and the SQL clients page say that for it.

That role can read more than the copy holds (it can be the database owner, or
the master user on a managed service, and read the system catalog), so with
it the port sends a statement to your PostgreSQL only when all of this holds,
checked before anything of it is sent:

- it is one `SELECT` (or `WITH ... SELECT`) whose tables are all named in its
  `FROM` clauses, calling only built-in functions known to read no table: no
  function of yours, no `query_to_xml()`, no `pg_read_file()`, no `nextval()`,
  no function in `FROM`, no `LATERAL`, `ONLY`, `TABLE` or `INTO`, no locking
  read (`FOR UPDATE`, `FOR SHARE`), no name with its database;
- the session's `search_path` does not name `pg_catalog` or `pg_temp`;
- your PostgreSQL confirms, on the same connection and just before, that each
  name is a plain table (not a view, a partitioned or inherited table, or one
  with row-level security) and that no operator, cast or function of yours
  could run in it;
- every one of those tables is a table of the copy, by schema and name
  exactly, and none is in `pg_catalog`, `information_schema` or another
  `pg_` schema.

Anything else gets `0A000` with the reason, and nothing of it is sent:

```
ERROR:  this server forwards to its source with the account DBTrail captures with, so the port sends there only a SELECT whose every table is a table of the copy, and this statement reads a table the copy does not hold; nothing was sent to the source
```

The connection is still read-only, as with a forwarding user. Besides those
`SELECT`s, the port sends there what makes a client's transaction block: its
start, its end and its savepoints, which read nothing. What the check leaves
out on purpose: a cursor and an `EXPLAIN` inside a transaction block, and a
statement sent in the middle of an extended batch
the port has already sent something of (it cannot ask your PostgreSQL first
there). For those, set a forwarding user of its own. A statement the copy
answers is answered by the copy as before; when the port would ask your
PostgreSQL for its plan first, that `EXPLAIN` is held to the same check, and
the copy answers what does not pass (`capture_gate` in the reasons below).
`SHOW dbtrail.router_status` says `forwarding_account | capture account,
read-only, tables of the copy only`, and the router's `/status` has the same
in `forwarding_account` for the server.

The port's connections then log in as the same role as capture. Each one is a
session of that role, so it counts toward the role's `CONNECTION LIMIT` and
toward your PostgreSQL's `max_connections`. The PostgreSQL router holds at
most `--max-source-connections` of them at once (16 unless set), across every
server. A role with a `CONNECTION LIMIT` lower than that plus what capture
itself holds can leave capture unable to log in again after a restart or a
dropped connection. Leave the role without a limit (the default), or give it
one with room for the router's maximum and capture's own connections. A
forwarding user of its own keeps the two apart.

### Which side answers a statement on the PostgreSQL port

With a forwarding user, a statement outside a transaction block is answered by
the copy only when everything in it is something the copy is known to answer
the way PostgreSQL does. What "known" means is measured, not assumed: the
comparison harness (`internal/pgcompare`) runs the same statements on a real
PostgreSQL and on its copy, and only what it found answering the same is let
through. When in doubt, a cheap statement goes to the source: the cost is a
slower answer, never a different one.

**An expensive statement goes to the copy even where it may answer
otherwise.** Since 0.140.0, a statement sent without preparing it (the simple
protocol: `psql`, and drivers that put the values in the text themselves)
whose plan on the source is over the port's cost thresholds (`--cost-threshold`,
`--scan-rows`) is answered by the copy, even when the list below would send it
to the source. Such an answer can differ from PostgreSQL's: text sorted by
bytes instead of by the database's collation (and, under `LIMIT`, other rows),
the last decimals of a division or an average, a `char(n)` compared with a
string that ends in blanks, a `now()` read on the copy, a name given in the
select list and used in `WHERE`. The port counts these under
`heavy_on_copy` on `/status`. A statement the copy cannot run at all still
goes to the source, and the client does not see the copy's error. A cheap
statement, one inside a transaction block, one under a session time zone, and
a prepared statement (the extended protocol) are decided as before. For the
answer PostgreSQL gives, send the statement inside a transaction block
(`BEGIN; ...; COMMIT;`): every statement of a block is the source's.

The source answers a cheap statement for:

- **A function, operator, cast or construct the copy answers differently or
  not at all.** The copy takes `count`, `sum`, `min`, `max`, `coalesce`,
  `nullif`, `greatest`, `least`, `length`, `substring` (with its start, and
  its length when given, written as whole numbers above zero:
  `substring(name, 1, 3)`, `substring(name FROM 2 FOR 3)`) and `substr` under
  the same rule (`substr(name, 1, 3)`), also of a `char(n)` column, whose
  padding the copy keeps: where the cut reaches it the copy answers `b  ` and
  PostgreSQL `b`, and a comparison of that cut (`substr(code, 1, 3) = 'b'`)
  can miss the row on the copy; a cut inside the part with data is the same
  on both. `trim`, `position`,
  `concat`, `abs`, `mod(x, n)` of `integer`, `bigint` or `numeric` columns and
  numbers by a whole number written in the statement (not 0 or -1), `ascii`
  of text whose first character is below 128, `bool_and`, `string_agg`, `row_number`, `rank`, `lag`, and
  `extract`, `date_part` and `date_trunc` of a year, month or day
  (`date_trunc` of a `timestamp` or a `timestamp with time zone` column,
  written with or without its table: a series by day over a `timestamptz`
  stays on the copy, in a session in UTC, the only one the copy answers in);
  `round(a / b, k)` and `round(avg(x), k)` (also `round(100 * avg(x), k)`, or
  any other power of ten) where `k` is written as a whole number from 0 to 15 (counting the
  power of ten of `avg`)
  and `a`, `b` and `x` are numerics or whole numbers, rounded as PostgreSQL
  rounds a `numeric`: half away from zero, to exactly `k` decimals (`50.00`);
  `round(x, k)` of any other `numeric` or whole number, with `k` from -38 to
  15 (`round(12.50, 3)` is `12.500`, `round(5, 2)` is `5.00`,
  `round(-5.0, -1)` is `-10`), and `round(x)` and `round(a / b)` of a
  `numeric`; a `CASE` or `COALESCE` around such a `round`, checked value by
  value (PostgreSQL writes `CASE WHEN c THEN round(x, 2) ELSE 0 END` as `0`
  where the copy would write `0.00`, so a row that takes the `0` sends the
  statement to the source);
  a division `a / b` and `avg(x)` written without a `round()`, of numerics
  and whole numbers: the exact quotient rounded to 16 decimals, a `numeric`
  as PostgreSQL's is. PostgreSQL writes its own with 16 significant digits or
  more, so the two are the same number with other decimals. The copy always
  writes 16; PostgreSQL's count depends on the value and on both sides: often
  16 for a quotient from 1 to 9999 (`7.5000000000000000`, the same text), 12
  for a larger one, 20 for a smaller one (`0.3333333333333333` for
  `0.33333333333333333333`), and 20 for `2.00 / 2`. A quotient that ends
  within 16 decimals is exact (`0.3 / 3` is `0.1000000000000000`). A quotient
  under 0.000001 that is not zero is answered by the source, because 16
  decimals would keep too few of its digits. A quotient that does not end is
  cut at the sixteenth decimal here and later on PostgreSQL, and what is
  worked out from it carries that: a comparison, a sort, a `sum` or a
  `GROUP BY` that turns on a digit past the sixteenth can come out otherwise
  on the copy. `amount / 3 = 33333.333333333333` can match a row on one side
  and not on the other, `a / b * b = a` can be true on one and false on the
  other, and a `GROUP BY a / b` of two quotients that differ only past the
  sixteenth decimal can be one group on one side and two on the other. Write `round(a / b, k)` or
  `round(avg(x), k)` for PostgreSQL's text exactly. The copy answers when
  the statement shows each side to be a `numeric` or a whole number:
  numbers, columns of whole numbers or of a `numeric` of at most 20 digits
  and 8 decimals, `+`, `-`, `*`, parentheses, `count`,
  `sum`, `min`, `max`, `abs`, `coalesce`, `nullif`, `greatest`, `least` and
  `length` over them, and a `CASE` whose values are such
  (`sum(CASE WHEN c THEN amount ELSE 0 END) / sum(amount)`, a share of a
  total): its conditions do not count, a `NULL` among its values takes the
  others' type, and a value of another type sends the statement to the
  source. A divisor of zero is PostgreSQL's error, from the
  source;
  `floor(a / b)` of numerics, as PostgreSQL takes it (`95`, not `95.0`);
  `ntile(n)`; `extract(epoch from x)` of a timestamp (a `numeric` with six
  decimals, as on PostgreSQL 14 and later) and `to_timestamp(n)` of a whole
  number of seconds, so `to_timestamp(floor(extract(epoch from x) / 600) *
  600)` buckets as PostgreSQL does;
  the
  operators `=`, `<>`, `<`, `>`, `<=`, `>=`, `+`, `-`, `*`, `||`, `LIKE`
  (a pattern without a backslash), `IN`, `BETWEEN`, `IS [NOT] DISTINCT FROM`,
  `ANY`, `EXISTS`, an array subscript by a positive whole number; `::date` and `CAST(... AS date)`; `INTERVAL` literals, and `DATE`,
  `TIMESTAMP` and `TIME` literals written in one form: a date as `YYYY-MM-DD`,
  a time as `HH:MM` or `HH:MM:SS` with at most six decimals and an hour below
  24, a timestamp as the date alone or the date, a blank or a `T`, and the
  time (`DATE '2026-01-05'`, `TIMESTAMP '2026-01-05 10:30:00.123456'`). A
  string written in the statement and compared with a `date`, `timestamp`
  or `time` column (`=`, `<`, `BETWEEN`, `IN`) is held to the same form; a
  value that arrives as a parameter of a prepared statement is not read by
  this rule; joins, `GROUP BY`, `HAVING`, `DISTINCT [ON]`, `UNION`,
  `INTERSECT`, `EXCEPT`, `WITH`, window functions, `FILTER`, `LIMIT` and
  `OFFSET`. Anything else goes to the source. Some of what the harness found
  answering otherwise, and why each one goes there: a division of two whole
  numbers other than a column over a number (`sum(qty) / count(*)`:
  PostgreSQL divides them as whole numbers, and the copy's division answers
  a `numeric`), a division or an `avg()` with a side the statement does not
  show to be a `numeric` or a whole number (a `double precision` or a
  `real`, a `numeric` without precision or past 20 digits or 8 decimals, a name from a subquery or a `WITH` (except as the argument of an `avg()`, when every definition of that name in the statement is a `numeric` or a whole number and no column has the name), `sum()` of a `bigint`, which
  PostgreSQL sums to a `numeric`, a function not in the list above, a
  `CASE` with such a value or with only `NULL`, a cast, a parameter), a
  division with a `CASE` just before or after its slash (`CASE ... END / 2`;
  in parentheses it is read), a division more than two deep in others
  (`a / b / c / d`), a division in `LIMIT` or `OFFSET` or inside `ceil` or
  `trunc` (the quotient could fall on the other side of the cut),
  `avg(DISTINCT x)` and an `avg` with `FILTER` or `OVER`, a `round`
  of a division of two whole numbers (PostgreSQL divides them as whole
  numbers), a `round` whose quotient lands so close to a half that
  PostgreSQL's own rounding of the division could reach it (the copy refuses
  it, and it goes to the source), `round()` of a
  `double precision` (it rounds a half to even) and of a whole number (a
  `double precision` on PostgreSQL), a `round` beside other values in one
  column (`UNION`, `VALUES`, `ARRAY`, `greatest`, `least`, `nullif`: PostgreSQL keeps each
  value's own decimals), a division by a zero written in the statement
  (PostgreSQL fails it), `~` and `SIMILAR TO`
  (the copy matched no row), `->` and `->>` (PostgreSQL answers `json`, and
  writes a nested value with spaces), a number with an exponent (a `numeric`
  on PostgreSQL), `::text` of a
  float, `substring` with a start of zero or below, or one that is not a
  number written in the statement (`substring('apple', -1, 3)` is `a` on
  PostgreSQL; the copy counts a negative start from the end and answers `e`;
  `left`, `right` and `overlay` always go to the source), a date or
  time literal in any other form (`'26-01-05'::date` is 2026-01-05 on
  PostgreSQL and the year 26 on the copy, a seventh decimal of a second is
  rounded there and cut here, `TIME '24:00:00'` is a time there and midnight
  here), arithmetic (`+`, `-`, `*`, `/`) and `sum()` over a `real` column
  (PostgreSQL computes it as a `double precision`, so `r + 1` with `r = -0.1`
  is `0.8999999985098839` there and `0.9` on the copy, and answers `sum(r)`
  as a `real`; a `real` that is only read, compared, counted or taken the
  `min` or `max` of stays on the copy, and so does arithmetic over a
  `double precision`, a whole number or a `numeric`), a `DATE`, `TIMESTAMP` or
  `TIME` literal written with a time zone
  (`TIMESTAMP '2026-03-02 10:00:00+02'`: the type holds none and PostgreSQL
  does not read it, so the literal is 10:00 there) and a string with one in
  either bound of a `BETWEEN` on a `timestamp` column, `upper`, `lower` and `ILIKE` (PostgreSQL folds case by the database's
  character type), `COLLATE`, `AT TIME ZONE`, `FOR UPDATE`, `jsonb` operators,
  `generate_series` and every function the list does not name.
- **The clock and the session**: `now()`, `CURRENT_DATE`, `CURRENT_TIMESTAMP`,
  `LOCALTIMESTAMP`, `current_user` and the like. The copy's data is as old as
  its last update, and its clock and session are not the source's.
- **Text sorted or compared by order** (an `ORDER BY` of text anywhere but
  the main statement, `min()` of one, `name > 'B'`): PostgreSQL orders text by
  the database's collation, the copy by bytes. **The `ORDER BY` of the main
  statement is the exception, and the copy answers it**, by a text column,
  an expression, a position or an alias, with or without `LIMIT`: the same
  rows, sorted by bytes (`B, a, c` where PostgreSQL writes `a, B, c`), and
  with a `LIMIT` or an `OFFSET` the rows kept can be other rows. To have
  PostgreSQL's order, write `COLLATE "default"` on the key
  (`ORDER BY name COLLATE "default"`): the statement goes to the source. A
  column the copy holds as text and PostgreSQL does not (an enum, a domain,
  `money`, `inet`, `json`, a `numeric` wider than 38 digits) sorts by its
  meaning on PostgreSQL, so when a statement reads one, only a key that is a
  real text column written by its name stays on the copy. A
  `char(n)` column sorted, a window, `string_agg(x ORDER BY y)`, `DISTINCT ON`
  and an `ORDER BY` inside a subquery or a `WITH` stay with the source, where
  the order decides a value or which rows are counted. On a server without a
  forwarding user nothing changes. Text compared for equality, grouped or matched with `LIKE`
  stays on the copy. A sort key that is one call of `count`, `sum`, `rank`
  and the like is a number whatever text the statement reads elsewhere
  (`ORDER BY sum(amount) DESC` beside a selected name stays on the copy), and
  the field of a `date_trunc` or a `date_part` (`'day'`) is not text. The port finds the text by what the statement names,
  and reads three ways of sorting text that name none. A position behind a
  `*`: in `SELECT * FROM t ORDER BY 2`, one table and nothing else, the
  port looks the position up in the table's columns, so it goes to the
  source when the second column is text and stays on the copy when it is a
  number or a date; in any other statement with a `*` in a select list (a
  join, a subquery, a `WITH`, a `UNION`, parentheses around the `SELECT`),
  an `ORDER BY` by position goes to the source when the rows under the `*`
  may hold text, whichever column the position is, and stays when they hold
  none. A name the statement gives a value that is also a text column's
  name (`SELECT name AS name ... ORDER BY name`, `min(name) AS name`,
  quoted or not; a name given to a number, `sum(qty) AS qty`, stays). And a
  text column named like a word of `ORDER BY` (`ORDER BY last`, `ORDER BY
  first DESC`). A name the statement gives a value itself (`SUM(x) AS
  units`, a column of a `WITH` or a subquery, read as `s.units`) is judged by
  what it stands for: a count, a sum, an average, a rank, arithmetic, a
  `CASE` that answers only numbers, or a number column renamed is not text;
  anything else may be, and goes to the source when it is sorted or compared
  by order.
- **A `char(n)` column used where its trailing blanks count.** PostgreSQL
  pads a `char(n)` value with blanks (`'ab'` in a `char(5)` is `'ab   '`),
  ignores them when it compares, and drops them when the value becomes text
  (`length`, `||`, a comparison with a `text` column, a `UNION` with one).
  The copy holds the value as text with its blanks, and counts them: `WHERE
  code = 'ab'` finds three rows on PostgreSQL and none on the copy,
  `length(code)` is 2 there and 5 here. The port reads each column's type on
  the source from the snapshot, and the source answers every statement that
  names a `char(n)` column anywhere but in one place: as a whole item of the
  select list of a statement that is one `SELECT` and nothing else, no
  subquery, `WITH`, `UNION`, `INTERSECT` or `EXCEPT` (`SELECT id, code FROM t
  WHERE id = 7`, with or without the table's name before it and an alias
  after it), and as a whole key of that statement's `GROUP BY` (`SELECT
  status, count(*) FROM t GROUP BY status`, the key selected or not): every
  value of a `char(n)` has the same length, so both sides make the same
  groups. A `bpchar` declared without a length keeps each value's own blanks
  and is not grouped by the copy. There the value is only written out (the
  copy writes a `char(n)` without its padding, `ab` where PostgreSQL writes
  `ab   `), and nothing reads it again under another name: the alias written a second time, a `NATURAL
  JOIN`, the table's name used as a value (`count(DISTINCT t)`), `TABLE t`
  inside a larger statement and a list that renames the columns (`t AS
  a(i, x)`) go to the source as well. So a comparison (`=`, `<>`, `<`, `BETWEEN`,
  `IN`, `LIKE`, `IS DISTINCT FROM`, `IS NULL`), a join's condition or
  `USING`, a `GROUP BY` of an expression over it or of an array of `char(n)`, `ORDER BY` (a `char(n)` is
  text, sorted by the source's collation), a function, `||`, a cast, a `CASE` or an
  aggregate of such a column goes to the source. On a server that sends
  nothing to its source, a main `ORDER BY` by the name the select list gives
  such a column (`SELECT id, code AS x ... ORDER BY x`), or by a position that
  is or may be it (`ORDER BY 2`, `ORDER BY (2)`, a position behind a `*`), is
  refused as `ORDER BY code` is: the copy would sort it by bytes (`B, a, ab`)
  where PostgreSQL sorts by the collation (`a, ab, B`). A value that is not
  the column's text (`count(code) AS n`, `code IS NULL AS z`) is not its sort.
  A `WITH s(y) AS (SELECT code ...)` that renames the column goes to the
  source, or is refused, as `code AS y` in a subquery does. A `*` stays on the copy as
  a whole item of that one select list (`SELECT * FROM t WHERE id = 7`), and
  inside a `WITH` or a subquery in `FROM` when nothing goes on to read the
  `char(n)` column (`SELECT count(*) FROM (SELECT * FROM t) s`, `WITH x AS
  (SELECT * FROM t) SELECT id FROM x`). It goes to the source when the column
  is then named, when another `*` hands it to the client, when the row is
  used whole, when the block with the `*` has `DISTINCT`, `GROUP BY`, `ORDER
  BY` or a window, in a set operation, in a subquery used as a value, and in
  any shape the port does not follow. It also goes there when the statement
  casts to `char(n)`, takes arguments, or reads a table with a column of a
  domain, an enum or another type that is not built in. A `char(n)` column named in the last
  `SELECT` of a `WITH` goes to the source even when returned as it is: the
  bytes match, but the port would announce it as `text`, not `bpchar(n)`.
  Two more places where a table with a `char(n)` column stands without its
  padding counting, and the statement stays on the copy: as a later table of
  a `FROM` list written with commas (`FROM orders, order_line WHERE
  ol_o_id = o_id`), which joins by what its `WHERE` compares, as `JOIN ...
  ON` does; and under the `*` of `EXISTS (SELECT * FROM t WHERE ...)` or
  `NOT EXISTS`, whose select list PostgreSQL never reads. In both, the
  `char(n)` column itself named in the `WHERE` still sends the statement to
  the source. A list that mixes `JOIN ... ON` with commas is not followed
  and goes to the source, and so does a `*` in any other subquery (`IN`,
  `= ANY`, a subquery used as a value or compared as a row) and an `EXISTS`
  whose subquery has a `UNION`, `INTERSECT` or `EXCEPT`.
  The rule is by where the column stands,
  not by what it would give: `WHERE code IS NULL` answers the same on both
  sides and goes to the source all the same. Only the tables the statement
  reads count, so a table without a `char(n)` column is answered as before,
  a column of the same name included; when the port cannot tell which tables
  a statement reads (a function in `FROM`, `LATERAL`, a `WITH` that is not
  at the start of the statement, a table the copy does not hold), every
  table counts. Two kinds of
  column are treated more strictly, because two values PostgreSQL finds
  equal can be two values on the copy: a `bpchar` without a length, which
  keeps the blanks each value was written with, and every text column of a
  table whose snapshot was taken before DBTrail recorded column types (the
  next snapshot records them). Beside one of those, `DISTINCT` and `GROUP
  BY` go to the source too. An array of `char(n)` is treated as a `char(n)`.
  The snapshot records a **domain's** name, not what it is made of, so the
  port cannot tell a domain over `char(n)` from any other type.
- **A column the copy does not compare as PostgreSQL does.** That is a type
  that is not built in (a domain, an enum, a composite, a range of your own,
  an extension's type), a built-in type the copy holds as text (`inet`,
  `cidr`, `macaddr`, `json`, `jsonb`, `xml`, `money`, a `numeric` wider than
  38 digits, `tsvector`, `tsquery`, the geometric types, the ranges, `pg_lsn`,
  `bit`, `"char"`), `bytea` and `oid`. PostgreSQL compares them by value; the
  copy compares what is written, so `WHERE dc = 'a'` on a domain over
  `char(4)` found no rows where PostgreSQL finds nine. **A statement that
  compares, groups, joins, sorts, aggregates, applies `DISTINCT` to or passes
  to a function such a column is not answered by the copy**: it goes to the
  source, or is refused on a server without a forwarding user. The refusal
  names the column and why the copy answers otherwise for its type: an enum
  sorts in the order of its labels on PostgreSQL and alphabetically on the
  copy, PostgreSQL reads `'\x6162'` compared with a `bytea` as two bytes and
  the copy as three, an `inet` compares by value on PostgreSQL and as text on
  the copy. A word of SQL is not a use of a column spelled the same:
  `ORDER BY id` on a table with such a column named `by` stays on the copy,
  and so it does for a `char(n)` column. The cost is
  plain: those reports run on the source, at the source's speed, even when the
  copy would have answered them right. **Only showing the column stays on the
  copy**, as a whole item of a plain select list or through its `*`
  (`SELECT id, doc FROM t WHERE id = 7`): both sides write the same value.
  The port still announces such a column as `text`. A statement that does not
  read the column stays on the copy (`SELECT id, total FROM t`, `SELECT
  count(*) FROM t`, a `*` inside a `WITH` whose outer query names other
  columns). An argument declared `bpchar` is the source's too: it compares
  without its trailing blanks.
- **A table whose columns changed on the source since its snapshot** goes to
  the source. PostgreSQL does not announce an `ALTER TABLE` to capture:
  capture learns a table's new columns only from the next change made to it,
  and the copy reads the table with the columns of its snapshot until the
  table's next snapshot records the new ones (a scheduled update finds the
  change and takes a full read in its place where it may). In that window
  the copy would answer with rows PostgreSQL does not return: a `text` column
  made `char(n)` compares otherwise, a `numeric(10,2)` made `numeric(10,0)`
  keeps its decimals, a column added is missing from `SELECT *`. So before
  the copy answers a statement, the port reads from the source's catalog
  (`pg_class` and `pg_attribute`, never a row of a table), as the account it
  forwards with, each table by the OID its snapshot recorded: its schema and
  name there and its columns (name, type, type modifier and position), and
  compares them with what the snapshot recorded.
  Any difference in a table the statement reads sends the whole statement to
  the source (`copy_shape_differs` in `/status`), whatever columns it names
  and however expensive it is there. This is the one case where a heavy
  statement does not stay on the copy: its answer there would not be a value
  written a little otherwise, but rows of a table that no longer exists in
  that form. A statement that reads only tables that did not change stays on
  the copy. In detail:
  - The source's answer for a table is kept for one second from when it was
    asked, so a burst of statements asks once: a statement is decided by a
    read of the catalog asked at most a second before it (or by the read it
    waited for), so an `ALTER TABLE` committed more than a second before a
    statement starts is always seen by it. Of two reads that overlap, the
    one asked later wins, whichever comes back first.
  - The question uses a short connection of its own, as the forwarding
    user, about once a second per server while statements arrive. It takes
    one of the port's connections to its sources while it lasts, as a
    forwarded statement does, so the port's bound on them holds for it too.
    One question is asked at a time for a set of tables; every statement
    that needs it waits for its answer, and stops waiting when its own
    `statement_timeout` or a cancel request ends it.
  - A name without a schema is checked in every schema the copy holds it in:
    a change of `public.t` also sends an unqualified read of `t` to the
    source when the `search_path` points at `other.t`.
  - A table dropped on the source, dropped and created again (another OID),
    or renamed or moved to another schema counts as changed. Names are
    compared as PostgreSQL holds them, exactly: a table created as
    `"MixedCase"` is found as itself.
  - When the source cannot be asked, the copy answers as it would without
    the check, with a NOTICE that names the tables and the cause: `DBTrail
    could not check whether <table> changed on your PostgreSQL (<cause>;
    DBTrail's log has the details). This was answered from the copy as of
    its snapshot.` The cause is one of: your PostgreSQL did not answer within
    2 seconds; the port could not connect to your PostgreSQL; your
    PostgreSQL refused the question (SQLSTATE `<code>`); the port could not
    read your PostgreSQL's answer; every connection of the port to your
    PostgreSQL stayed taken. The router's log has the error itself, at warn
    level once a minute per server. The failure is kept for two seconds, so
    a source that is down is not asked by every statement.
  - **A table whose snapshot does not record its shape** (one last read
    whole before 0.108.0, which an update from captured changes carries
    forward as it was) cannot be compared: the copy answers it the same way,
    with the NOTICE `The copy's snapshot of <table> does not record its
    shape, so it cannot be compared with your PostgreSQL's; a full read
    records it.` An upgrade does not send such tables to the source.
  - Both are counted in `/status` under `copy_shape_unchecked`, by why
    (`source_not_asked`, `no_shape_recorded`), apart from the reasons: the
    statement is counted under the reason it was routed by
    (`answers_the_same`, `heavy_on_copy`, `capture_gate` and so on). The
    notice is sent only once the copy's answer is the client's: a statement
    the copy fails, which the source then answers, gets none.
  - On a server that hides tables or columns, which sends nothing to its
    source, a statement that reads a changed table is refused with `55000`
    until the table's next snapshot (counted as `refused`, under
    `copy_shape_differs`).
  - A prepared statement described on the copy before the change and run
    after it gets what PostgreSQL gives one: `0A000 cached plan must not
    change result type` when its columns changed, after which drivers
    prepare it again. One described while its table differs is described by
    the source; each of its executions is checked again, so once the
    table's next snapshot records its columns the copy answers it.
  - **What this does not see: a rewrite that keeps every column's type.**
    `ALTER TABLE t ALTER COLUMN n TYPE int USING n + 1` on an `int` column
    changes the values and no column, so the shape is the snapshot's, and
    the copy goes on answering the old values until the table's next full
    read. A scheduled update does not notice it either. After such a
    statement, take a new snapshot of the table.
- **A text column under a nondeterministic collation** (an ICU collation
  created with `deterministic = false`, one that ignores case or accents)
  follows the same rule: PostgreSQL finds `'ab'` and `'AB'` equal, groups
  them as one and sorts them by the collation, the copy compares bytes. A
  statement that compares, groups, joins, sorts, aggregates, applies
  `DISTINCT` to or passes to a function such a column goes to the source, or
  is refused without a forwarding user; showing it stays on the copy. The
  snapshot records each column's collation, and the port also reads it from
  the source's catalog (`pg_attribute` and `pg_collation`, never a row of a
  table) as the account it forwards with, at most once a minute: the
  source's answer is the one that counts, so a column changed with `ALTER ...
  COLLATE`, which keeps its type, is seen without a new snapshot. When the
  source cannot be asked (it does not answer within two seconds; asked again
  30 seconds later), the snapshot's answer stands. **A snapshot taken before
  this version does not record collations**: then, while the source cannot
  be asked, every text column of it is taken for nondeterministic, so a
  statement that compares, groups or sorts its text goes to the source, or is
  refused on a server that answers from the copy alone, until the table's
  next full read records the collation (an update of the snapshot from
  captured changes keeps what the last full read recorded). A
  `COLLATE` written in the statement goes to the source. A database's default collation is always deterministic in
  PostgreSQL, so it needs nothing of this.
  For a `char(n)` column, the type is
  the one the last snapshot recorded: a column changed from `text` to
  `char(n)` on the source is treated as `char(n)` from the next snapshot on.
  When the copy's list of columns cannot be read at all (a copy with more
  columns than one statement returns on this port), no statement that reads
  a table is answered by the copy, and the log says so once a minute.
- **A session `TimeZone` other than UTC**, which the harness has not measured.
- **What the copy cannot run, before the client is told anything**: a table
  the copy does not hold, a statement the copy refuses (a reserved word of its
  own dialect, a value it does not read, such as `NaN` in a numeric or
  `24:00:00`), a copy that is behind the server's lag limit. A
  result over the port's row or size cap is still refused, as before: the
  source would send it whole, past the caps. A column of a
  `numeric` declared without precision, which the copy writes with 18
  decimals, is sent to the source too.
- **A report the machine has no memory for** (`copy_no_memory`): it waits up
  to 5 seconds first ([how](#a-report-without-memory-to-run)). A busy copy is
  another thing:
- **Not a copy that is busy.** A statement headed for the copy that finds
  every worker of the copy taking a statement, and the line for one full or
  its wait over (`--max-wait`), is refused with `53000` and a message that
  says so (`the copy is busy (copy_wait_timeout): ...`). It is **not** sent
  to the source: the port is there to keep heavy reads off your PostgreSQL,
  and a busy copy is when there are many of them. Run the statement again
  in a moment; if it happens often, give the copy more workers
  (`--workers`, `PG_ROUTER_WORKERS` in the compose `.env`) or a longer wait.
  The connection stays usable, a transaction block is not touched (its
  statements are the source's), and a prepared statement is tried on the
  copy again at its next execution. What the source answers anyway still
  goes there: a statement its plan finds cheap, one the screen sends there.
  The same holds when the copy is too busy to list its columns, which the
  screen reads every 10 seconds per connection: the source's plan decides,
  and what it would send to the copy is refused. With no `--max-wait` (the
  default) a statement waits for its turn as long as its client stays
  connected, and the line holds 4096, more than `--max-connections` lets
  connect: so the refusal is in practice what `--max-wait` sets. The MySQL
  router does the same with error 1040. A statement that is not short
  ([one worker is kept for short ones](#the-copys-worker-for-short-statements))
  waits for its turn among the others first, then for a worker, which it waits
  for only behind short statements; each of the two waits is bounded by
  `--max-wait`.
- **What is not a query**: `EXPLAIN`, cursors and savepoints outside a block,
  `VALUES`, `TABLE`. A statement that writes is refused (`25006`). `SHOW
  TABLES` and `DESCRIBE`, the copy's own, stay on the copy.

**Of what the copy can answer, only what is expensive on the source goes to
the copy.** The copy has no index: a read by a primary key takes a
millisecond on PostgreSQL, and on the copy it reads the whole table, behind
every other statement waiting for a worker (measured: 15 seconds for one row
of a table of 2 million). So before a statement the copy can answer goes
there, the port asks the source for its plan, with `EXPLAIN (FORMAT JSON)` on
the forwarding user's connection (the statement itself does not run), and
sends it to the copy only when:

- the **Total Cost** at the top of the plan is **50,000 or more**
  (`--cost-threshold`, `BINTRAIL_PG_ROUTER_COST_THRESHOLD`), or
- the plan has a **sequential scan** (a `Seq Scan` node, at any depth: in a
  join, a subquery, a `WITH`) estimated at **1,000,000 rows or more**
  (`--scan-rows`, `BINTRAIL_PG_ROUTER_SCAN_ROWS`), whatever its cost. A
  scan run by parallel workers counts the rows of all of them.

Anything else is answered by the source (`cheap_plan` in `/status`). 0 turns
one rule off; both cannot be 0.

An expensive statement the copy could not return is answered by the source
too (`result_over_row_cap` in `/status`). The copy returns at most
`--sql-port-max-rows` rows for one statement (200,000 by default, where the
MySQL port's default is 10,000: a report of 100,000 rows is not unusual) and
refuses a larger result, it does not cut it. A wide result is held to
1,000,000 cells (rows times columns), never under 10,000 rows, which is what
any width had before: what an answer takes in the router's memory while it is
read and sent follows its cells (about 160 bytes each beside its text,
measured) and its text, held up to four times at once, so one answer takes up
to about 400 MB, counted in the router's memory sum ("Whether its memory
fits the machine"). Its text is also held to
64 MB. A result past any of these is refused with `54000` and counted in
`/status` under `result_too_large`, as `rows`, `cells`, `bytes` or
`cell_length` (one cell longer than a cell may be). The plan rule below
keeps 10,000 rows (or the row cap, when you set it lower): a statement it
sent to the source before the cap went to 200,000 still goes there. So when
the plan says an expensive statement returns more than 10,000 rows, the port
does not try it on the copy, where a wide result could be refused for its
cells or its bytes: your PostgreSQL answers it, and sends every row. The plan's
estimate is used for one kind of statement, the one where it can be trusted:
one table read alone, whole or by an index, with nothing left to check row
by row (no `Filter` in the plan), under a `LIMIT` or a sort at most
(`SELECT * FROM orders`, `SELECT * FROM orders WHERE id > 5000 ORDER BY id`).
A `LIMIT` of 10,000 or less (or of the row cap, when lower), written as a
number, keeps the statement on the copy. A prepared statement with parameters (`LIMIT $1`, `WHERE id > $1`)
is never sent to the source for its size: its plan is asked for once,
without its values, PostgreSQL then estimates by fixed guesses (a `LIMIT $1`
is taken to return a tenth of the rows), and the port does not take a guess
for the size of a result. It is tried on the copy, as before. For anything
else (a filter no index serves, a join, an aggregate, `GROUP BY`, `DISTINCT`,
a window, a `UNION`, a partitioned table) the estimate is a guess, so the
statement is tried on the copy as before, and one that does return more rows
than the cap still gets the copy's error (`54000`, "the result has more than
N rows"). A statement that the source answers this way runs there in full:
it is the read of a whole table or a wide index range that the client asked
for, and it loads the source as it would without the port. In the compose `.env` they are
`PG_ROUTER_COST_THRESHOLD` and `PG_ROUTER_SCAN_ROWS`. The defaults come from a
TPC-C source of 97 million rows on PostgreSQL 16: reads by a primary key cost
1 to 12, an order's lines by an index 12, the stock level join 712, a
`count(*)` of one warehouse's orders by an index 15,059, and `max(ts)` of a
heartbeat table 4,202 with a sequential scan of 201,680 rows; of 14
analytics reports, two cost 177 and 699 on PostgreSQL (a table of 2,000 rows,
an index range) and stay there, and the other twelve cost 98,367 to
13,351,258, several with sequential scans of 2.4 to 61 million rows.

**A statement whose joins would not fit on the copy is not run there.** The
copy's engine picks the order of a statement's joins with no statistics of
its columns, and for some reports it picks one whose intermediate result is
far larger than any of its tables: on the CH-benCHmark's Q5 it joined the
stock table (20 million rows) with the filtered orders on the warehouse
alone, which has 200 values, and gave no answer after three and a half
minutes, after which the source answered. In the order written, Q5 answers
in 7.5 seconds. So, on a connection with a forwarding user, the copy reads
its own plan of the statement before running it (in milliseconds) and
estimates each join's output from the source's count of distinct values of
the joined columns (`pg_stats.n_distinct`). The engine's own row estimates
fall far short over a table read with its recent changes (fresh mode) or
with rows deleted since its snapshot (stock, 20 million rows, estimated at
844,417), so the check takes those back to the table's rows first. A join
estimated at more than 100 times its larger input and at more than 3 billion
rows (a cross product: more than 10 billion rows) has the statement planned again in the order written;
it runs in that order when that plan has no such join, and when it has one
too, the copy does not run it at all and the source answers it at once
(`join_too_big` in `/status`). The counts are read from the source as the
forwarding user, on a connection of the port's own and in the background,
never inside a client's statement: once every 10 minutes for the server,
not for each statement, whether or not routing by plan is on. A read that
fails or finds none is said once in the log (a `WARNING` per server and
cause) and tried again after 1 minute, then 2, 4, 8 and every 10; counts
are used for up to an hour after the last good read. Only the counts of the
tables a statement reads are given to the copy, and a statement that reads
one table once, or that the source's plan reads one table with, is not
checked: it cannot join two inputs. Without counts (no forwarding user, the
capture account, statistics the forwarding user cannot read, a table never
analyzed, a partitioned table, whose partitions hold the counts) the copy
runs every statement as before. `/status` counts what the check did with
each statement the copy answered under `join_checks`: `planned` (checked,
the copy's own order), `written_order`, `no_statistics` and
`could_not_run` (the copy's plan could not be had or read, also said once
in the log). A prepared statement is checked at each execution, with its
values, not when it is described. What the check cannot
read it does not count against a statement: a condition that is not one
column equal to another, a column name two tables share, a join that returns
at most the rows of one side. On the 22 CH-benCHmark reports, read through
the copy's views with and without recent changes, it changes two: Q5 runs in
the order written, and Q21, which runs out of memory in both orders, goes to
the source. What it does not catch is an order that keeps every join's
output in proportion but builds a hash table from a side the engine thinks
small: Q9 over fresh-mode views (order_line joined with stock first) is
neither flagged nor changed by the check.

**The filter an `OR` implies is added beside it.** When a statement's
`WHERE`, or the `ON` of an inner join, holds an `OR` whose every branch says
`col = literal` or `col IN (literals)` among its conditions, the copy runs it
with `col IN (every one of those literals)` added in `AND`, so the table is
filtered as it is read. The filter is implied by the `OR`, so the answer does
not change; CH-benCHmark Q19 (`ol_w_id IN (...)` in each branch) went from
1.07 s to 0.42 s on a copy of 100 warehouses. It is added before the join
check, which judges the plan that runs. Anything less plain is left as it
is: a branch without that column, the column written two ways, a
placeholder, `NULL`, a subquery, a cast or an expression in place of a
literal, literals of two types, numbers against a text column, a select
item's alias, `NOT IN`, `<>`, and an `OR` in the select
list, a `CASE`, `HAVING` or the `ON` of an outer join. Only the copy's text
changes; the source, the client and the audit record keep the statement as
written.

**A large table joined to a filtered small one gets the filter the join
implies.** When a statement of tables listed with commas joins a large table
to a small one that a literal filters, for example `order_line` to `item`
with `i_data LIKE '%bb'`, the copy runs it with
`ol_i_id IN (SELECT i_id FROM item WHERE i_data LIKE '%bb')` added for the
large table, so the large table is cut as it is read instead of at the last
join. A table counts as small when the copy estimates it at 1% of the
largest table's rows or less; the small tables the conditions join among
themselves count as one group, with all their own conditions (Q21's
`supplier` and `nation`). The filter is added only when both sides of the
join are numbers and the group keeps at most half of the small table's
rows. In the copy's own join order it is added to the `WHERE`; in the order
written (the join check's, or one the port remembers for the shape) the
large table is read through a subquery in its place of the `FROM`. It is
added after the join check picks the order, and the check judges the new
plan before it runs. On a frozen copy of 200 warehouses (DuckDB 1.5.6, 3
threads) CH-benCHmark Q9 went from 14.1 to 6.9 s of CPU, Q5 from 14.4 to 9.4
s and Q21 from 14.6 to 11.7 s, with the same answers. Left as it is: a
statement with an explicit `JOIN`, a subquery in `FROM`, `WITH`, an `OR`
among the conditions of its `WHERE`, `*`, a placeholder or `random()`; a
join on text or dates; a small side whose filter holds a subquery. The
filter computes the large table's side of the join on rows the join would
not have reached, so an expression that fails on one of them (an integer
overflow, a cast of text) makes the copy fail the statement, and the port
sends it to the source, as for any statement the copy does not answer.

**A statement that runs out of memory on the copy is tried once more in the
order written.** When the copy's engine fails a statement with its
`Out of Memory Error` in its own join order, the port runs it again on the
copy with its joins in the order written, before it sends it anywhere else.
Q9 over fresh-mode views ran out of a 2 GB worker after 21 to 59 seconds in
the engine's order, and the source then took 42 seconds more; in the order
written the copy answers it in 5.5 to 7.9 seconds. The second run takes the
same worker slot as the first, so it adds no load beside it, and it reads the
same views, so it does not wait for the recent changes again. Its time comes
out of the statement's own: what is left of the copy's time limit and of the
port's, and at most half of what is left of the client's `statement_timeout`,
so the source still has the other half if the second run fails too. With less
than a second for it, the statement goes to the source as before
(`copy_refused`). It is not run again when the first run already used the
order written (the statement asked for it, or the join check chose it, which
the port also knows when the kernel stopped the worker), when the error is any
other than running out of memory, or when the client cancelled or left.
Nothing of the copy's answer is sent to the client before the copy has the
whole of it, so there are never rows or a row description already sent when
it is run again. When the second run runs out of memory or time too, the
statement goes to the source under its own reason,
`copy_refused_after_written_order`; on a connection without a forwarding user
the client gets the first run's error, which then says it was run again. When
the second run fails with another error, that error is the answer, as if the
copy had given it the first time: a result too large is refused as such and
not sent to the source. `/status` counts each outcome under `join_checks`, on
either side: `oom_retry_written_order_ok` (the copy answered in the order
written), `_failed`, `_other_error`, and, for a statement not run again,
`_skipped_forced_order`, `_skipped_check_chose_written_order` and
`_skipped_no_time`. Each outcome is one `INFO` line in the log with the time
of each run. A prepared statement's Describe is not counted (it runs the
statement under `LIMIT 0`). The MySQL port and the SQL page are not changed:
there an out-of-memory error is the answer, as before.

**The port remembers a statement shape that needed the order written.**
When the second run answers, the port remembers the statement's shape for
that server, and the next statements of that shape run on the copy with their
joins in the order written from the start, with no first run in the engine's
order. Q9 then takes one run of about 6 seconds instead of a failed one of 22
to 34 seconds followed by the retry. A shape is the statement with every value
replaced by `?` (so the same report with other dates or ids is the same
shape), together with the schema and `search_path`; it is the same key the
port uses to remember a statement's side by its plan. A statement the port
could only read in part is not remembered. Only a second run that answered
teaches the port anything: a second run that failed, a statement not run
again, a cancel, a time-out or any other error leaves the memory as it was.
The answer does not change, only the plan: the order written turns off the
engine's join order optimizer and nothing else. A remembered statement keeps
the join check, for the order written alone: one shape covers every value of
it, and a value can make it far larger than the one it was learned with, so
a join estimated far past its inputs in the order written sends it to the
source as `join_too_big` before it runs, and the shape stays remembered. A
remembered statement gets at most half of what is left of the client's
`statement_timeout` on the copy, as the second run does, so the source still
has the other half. When it runs out of memory or of time in the order
written (the copy's own limit, or that half), the shape is forgotten and the
statement goes to the source as `copy_refused_after_written_order`, without a
third run, as when the second run fails. Where there is no source to send it
to, the client gets the error: the out of memory one, or `57014` for time.
The client's own `statement_timeout` ending it forgets the shape too, and is
answered as always. Any other error is answered as that error, and the shape
stays remembered. Each shape is
remembered for 24 hours from when it was learned, however often it is used,
so the engine's own order is tried again once a day: as the data changes it
may fit again, and it is usually the faster one when it does. A new snapshot
of the copy does not reset it, because what makes the engine pick the bad
order is that it has no statistics of the copy's columns, which a new
snapshot does not give it. A server remembers at most 4,096 shapes, after
which it forgets them all and learns them again. The memory is per server,
shared by all its connections, kept in memory only: a restart of the port
forgets it (opening the port again after a password change does not).
`/status` counts it under `join_checks`, on either side:
`written_order_remembered` for each statement run in the order written from
the start, and `written_order_forgotten` for those of them that ran out of
memory or time there. The second is part of the first, not beside it: a
statement that was forgotten adds one to both, so the two are not added up as
separate runs. A remembered statement whose join check passed adds nothing to
`planned`. The log has one `INFO` line when a shape is learned and one
when it is forgotten, not one per statement.

**The port also learns the order written from a slow statement.** Running
out of memory is not the only sign of a bad join order. Measured on the
CH-benCHmark's Q7 over fresh-mode views on a live copy (200 warehouses, 4
threads): in the engine's own join order it flips between two plans, one
that answers in about 7 seconds and one that takes a steady 31 to 33
seconds, while in the order written the same statement over the same
snapshot answers in 5.7 to 6.6 seconds. The join check does not catch it,
since no join of it is estimated past 3 billion rows, and its estimates flag
it on one copy and not on another, so which plan a server gets depends on the
day. So a statement that answers on the copy in the
engine's own order and takes 15 seconds or more marks its shape for a trial.
The time counted is the engine's own run, not the wait for a free worker or
the building of the copy's views, so a statement that queued behind a report
is not taken for a slow plan. A statement that failed, one already run in
the order written (a remembered shape, or the join check's choice), one the
second run after an out of memory answered, and one the port could only read
in part never mark anything. The next statement of a marked shape runs in the
order written, as a remembered one does: with the join check of that order,
and within half of what is left of the client's `statement_timeout` where
the source can have the rest. If it answers in at most half the time of the
slow run, the shape is remembered exactly like one learned from running out
of memory: 24 hours from that moment, and forgotten, with the statement sent
to the source as `copy_refused_after_written_order`, if it later runs out of
memory or time in the order written. If it answers but is not that much
faster, the engine's own order is kept for that shape, and no trial happens
again for 24 hours. If it fails in the order written (out of memory, out of
time, or a join there too big for the join check), it is not sent to the
source: the copy answered it before in its own order, so it runs once more,
at once, in that order, within half of what is left of `statement_timeout`
where the source can have the rest, and the engine's own order is kept for
24 hours. That second run is answered like any statement in the copy's own
order. When the client's own `statement_timeout` ends the trial, the client
gets `57014` as always, and the engine's own order is kept for 24 hours. A
cancel or any other error is answered as itself, and the shape stays marked
for its next statement. The comparison is deliberately strict: a shape
covers every value of a statement, so a trial measured with one date range
can be wrong for another, and the 24 hours correct a wrong verdict. Marks
are per server, at most 4,096 of them (apart from the remembered shapes, so
neither forgets the other), each lasting 24 hours, in memory only. `/status`
counts them under `join_checks`: `written_order_slow_marked` for each
statement that marked its shape, `written_order_trial` for each trial, and,
as parts of it, `written_order_learned_slow` (remembered from then on, so its
next statements count as `written_order_remembered`) and
`written_order_own_order_kept`. The log has one `DEBUG` line when a shape is
marked, with the time it took and the threshold, and one `INFO` line for
each trial's verdict.

**The copy does not cache a subplan a statement reads twice.** On this port
the engine's `common_subplan` optimizer is off: over a view of the copy it
wrote the whole view to disk (the CH-benCHmark's Q17, which reads
order_line twice, wrote about 3.3 GB and took 19.8 seconds; with it off,
3.4 seconds, with the same answer). The MySQL port and the SQL page are not
changed.

What this costs and where it can go wrong:

- **One round trip to the source** for each statement the copy could answer,
  and a connection there for that moment (`--max-source-connections`), given
  back as soon as the copy is chosen. A client connection holds one there
  only while something of its own lives on it, so most statements open it,
  a login of the forwarding user, as a statement the source answers did
  already. With every one of them taken, the statement waits for one to be
  given back, as a statement waits in line for the copy: up to 30 seconds,
  or its `statement_timeout` when that is shorter, and it gets `53300` only
  then. A slot is given back as soon as a statement outside a block has its
  answer, so with 50 clients over the default 16 the wait is a few
  milliseconds; only blocks held open longer make it run out. A cancel
  request ends the wait, and its `statement_timeout` counts everything the
  statement did, the wait included. When the plan cannot be asked because
  the source cannot be reached (down, refusing the forwarding user, its
  connection lost, or no connection free in that wait), the copy answers
  the statement, as before routing by plan, with a NOTICE that routing by
  plan is off for the moment (`source_unreachable` in `/status`). A statement
  that reads a table also gets the notice that its columns could not be
  compared with the source's (counted under `copy_shape_unchecked`, see the
  table whose columns changed, above).
- **A statement shape the source answers is asked about once a minute, not
  every time**, when its answer cannot depend on its values: a connection
  remembers the verdict on `SELECT ... WHERE id = 5` for a minute, by its shape (values blanked)
  and the session's `search_path`, and sends `WHERE id = 6` the same way
  without asking. Only where every value is compared with `=` (a `>`, a
  `BETWEEN`, an `IN` list or a `LIMIT` can change the plan with the value,
  and are asked every time), and only for a plan ten times below both
  thresholds (a plan near a threshold can cross it for another value). A
  verdict for the copy is never kept: a table dropped and made again on
  the source would still be read from the copy's old rows. A plan the
  source refused, for the moment or for good, is asked about again. The
  MySQL port asks every time.
- **A connection does not read a value go back after the source answered
  it; the copy waits for it.** The copy is a second or two behind the source
  in fresh mode: a counter the source just showed a connection as 37413
  could read 37405 on the copy the next moment. So once the source answered
  a connection about a table, a statement for the copy that reads that
  table on it first reads where the source's WAL stands, then waits, up to
  6 seconds and never past its own `statement_timeout`, until capture's
  saved position has reached it (the
  commit of its last whole transaction, or on a quiet source the position
  the source's walsender last reported) and the copy's recent changes have
  been brought up to date after that; then the copy answers. When capture
  is not moving fast enough to get there in the time left (judged from how
  far its saved position moved in the last seconds), or the wait runs out,
  the source answers at once and the copy runs nothing (`copy_too_old` in
  `/status`). Measured on PostgreSQL 16 in fresh mode, the counter written
  every 20 ms and read 100 times from the source then for the copy on one
  connection: the copy answered all 100, none went back, and on a quiet
  source 10 of 10. The source's position is asked in the same write as
  every statement the source answers, right behind it, so it costs no round
  trip and no connection when the copy waits later; after an extended
  batch it is asked once the batch is over. Any row or statement's end the
  source sends counts, also when an error follows it. When no position of
  the source after its last answer is known (that read was refused, or the
  connection to the source was lost), the source answers the statement and
  the log says so once a minute: no clock of the source is compared with
  the router's. A table read from its snapshot alone (fast mode, a table
  with no recent changes) says nothing of how far it reaches, so on such a
  connection the source answers it. The one exception is a database
  nobody has written to since capture began: its history holds no change,
  so there are no recent changes to lay over any table. The copy then
  waits the same way for capture's saved position to reach the source's,
  and answers from the snapshot once it has, when capture is also known to
  have been caught up in the last minute and to have started reading the
  source no later than each table's snapshot. Capture saves that position
  and that moment about every 30 seconds while it has captured nothing, so
  on a new server the copy answers such statements from about a minute
  after capture starts; until then, and whenever capture is stopped or
  behind, the source answers them (`copy_too_old`). Until a statement has read the
  server's copy in fresh mode there is nothing to wait on: the copy runs to
  start its recent changes, and the source answers. This holds for
  every connection with a forwarding user, routing by plan or not: one that
  ran a transaction block on the source waits for the copy after its
  `COMMIT` too. A connection the source never answered, or answered only
  with an error, reads the copy without waiting. While a statement waits it
  holds its own connection to the port and nothing else: no worker of the
  copy, which has not been asked yet, and no connection to the source.
- **That holds table by table, not for the whole connection.** The port
  keeps, per connection, which tables the source answered it about, and a
  statement for the copy waits, or goes to the source, only when it reads
  one of them. A statement that reads other tables is answered by the copy
  at once, however far behind the copy is. What this means for a reader:
  two answers on one connection about *different* tables can be of
  different moments. An example: `SELECT balance FROM accounts WHERE id = 7`
  is cheap, so the source answers it, as of now; the next statement,
  `SELECT sum(amount) FROM payments`, is expensive, reads no table the
  source answered this connection about, and is answered by the copy, a
  second or two behind (in fast mode, as old as the last snapshot). A
  payment committed together with a change of that balance can be in the
  first answer and not in the second. A value of one table still never
  goes back: after the source showed `accounts`, a report that reads
  `accounts` waits for the copy as before. To have two tables read at one
  moment, read them in one statement, or in a transaction block, which the
  source answers whole.
- **Which tables a statement read is told only when it can be proven; when
  it cannot, the statement counts as having read every table**, and the
  rule is the connection's again, as before. It is proven in two steps.
  First its text: one `SELECT` (a `WITH` at its start, subqueries, joins and
  set operations included) whose tables are all named in `FROM`, calling
  only functions of PostgreSQL's own that read no table (`count`, `sum`,
  `coalesce`, `now`, `date_trunc` and the like). Then the source itself, in
  the same write as the statement and right behind it, with one query of
  its catalog: each name must resolve, under the session's `search_path`,
  to a plain permanent table that has no child table, is no partition or
  child itself, and has no row-level security, and the database must hold none of the things that run a
  user's code where the text shows none. The tables kept are the ones the
  source names in that answer. So each of these, answered by the source,
  marks every table: a view, a temporary or foreign table, a partitioned
  table or an inheritance parent (reading it reads its children), a
  partition or an inheritance child (the copy can hold its rows under its
  parent's name), a table with row-level security, a function in `FROM`, a function the port does
  not know to read no table (a function of yours, `nextval`,
  `query_to_xml`), a function written with its schema, `TABLE x`,
  `LATERAL`, `ONLY`, `TABLESAMPLE`, `FOR UPDATE`, a `WITH` that is not at
  the start of the statement, a cursor (`DECLARE`, `FETCH`), `SHOW`,
  `VALUES` alone, `EXPLAIN`, several statements in one text, text the port
  does not read whole (a dollar-quoted string, `E'...'`), a table name
  written outside ASCII without quotes, more than 32 tables in one
  statement, a `search_path` that names `pg_catalog` or `pg_temp`, and
  any statement at all while the database holds an operator or a cast
  written in SQL or PL/pgSQL, a domain with a constraint, or a function or
  aggregate of yours whose name the statement calls or writes after a dot
  (PostgreSQL calls `f(t)` for `t.f` when `t` has no column `f`). Past 64 tables a connection stops
  keeping names and every table is marked. In an extended-protocol batch
  the tables are confirmed once the batch is over (its `Sync`): a statement
  for the copy inside the same batch, before that, is held back. Names are
  compared without regard to case, and a name the statement for the copy
  writes without a schema counts for every schema that has a table of that
  name: the copy matches names that way, so more is held back, never less.
  Operators and casts an extension wrote in C are taken to read no table
  of yours.
- **An `EXPLAIN` the source refuses** (a table it does not have, a syntax it
  does not take) sends the statement to the source, which answers it with
  its own error (`explain_failed` in `/status`). So does a text of more than
  one statement, which is not asked about at all: `EXPLAIN` of the first
  would run the others.
- **The plan's numbers are estimates**, as fresh as the source's statistics
  (`ANALYZE`), and a sequential scan's rows are the rows it is estimated to
  return after its filter, not the rows it reads.
- **A prepared statement is asked about once**, at its first Describe or
  Bind, before any argument exists, and keeps that side. One with
  parameters is asked with `EXPLAIN (GENERIC_PLAN, FORMAT JSON)`, which
  PostgreSQL 16 and later take. **On PostgreSQL 15 a prepared statement with
  parameters goes to the source**, however expensive: that `EXPLAIN` is
  refused there. A statement first described in the middle of a batch that
  already went to the source is sent there for that batch, and asked again
  the next time.

**A server that hides tables or columns sends nothing to its source**, not a
statement the copy refuses, not a transaction block, not a catalog statement:
the rules are applied by the copy's views, and a statement run on the source
reads past them, whatever the forwarding user's grants (a view there runs with
its owner's rights, as a `SECURITY DEFINER` function does). Such a server is
answered by the copy alone; a rule saved while a
block is open on the source fails that block. A statement that uses a
`char(n)` column where its trailing blanks count has no source to go to
there, on either kind of server, and is refused (`0A000`, with the column's
name) rather than answered with other rows: select the column and compare it
in the client, or give the server a forwarding user. `/status` says so for the server
(`forwarding_off`), and the log once.

A prepared statement keeps the side it was given once its columns were
described: a driver that prepared it once (pgx, JDBC) is not told other
columns later. One that the copy refused at its first execution runs on the
source from then on.

#### Which side answered a statement: `SHOW dbtrail.router_status`

On any connection to the port, this statement says which side answered that
connection's last statement and why:

```sql
SELECT count(*) FROM orders WHERE now() IS NOT NULL;
SHOW dbtrail.router_status;
```

```text
           name           |                                     value
--------------------------+--------------------------------------------------------------------------------
 server                   | a9d50e10e73cb3b4
 forwarding               | on
 sql_mode                 | fast
 copy_snapshot            | 2026-11-21T00:42:49Z
 copy_age_seconds         | 1
 last_answer              | source
 last_answer_reason       | veto
 last_answer_reason_means | something in the statement is not known to answer on the copy as on PostgreSQL
 last_answer_error        | no
 counting_since           | 2026-11-21T00:42:50Z
 statements_copy          | 1
 statements_source        | 12
 statements_refused       | 1
 reason_answers_the_same  | 1
 reason_veto              | 9
```

It is the PostgreSQL port's counterpart of the MySQL port's `SHOW ROUTER
STATUS`, with the same row names where they mean the same. The rows:

- `server`: the id of the server this connection reads.
- `forwarding`: `on` when statements of this connection may go to the source,
  `off` when the copy answers alone, which on a server the port serves happens
  only when it hides tables or columns; `forwarding_off_reason` then says why.
- `forwarding_account`: the account statements are sent with, `forwarding
  user <name>` or `capture account, read-only, tables of the copy only`
  ([above](#forwarding-with-the-capture-account)); `none` when there is none.
- `sql_mode`: `fresh` or `fast`.
- `copy_snapshot` and `copy_age_seconds`: when the server's newest snapshot was
  taken and how long ago that is, `unknown` before the first snapshot. In fresh
  mode an answer also reads the changes captured since, so the age of what a
  statement read is the last answer's own, below. A server whose copy cannot be
  read says why in `copy_unavailable_reason`.
- `last_answer`: `copy`, `source`, `refused`, or `none` before the first
  statement. `last_answer_reason` is one of the reasons in the table below,
  `last_answer_reason_means` the same in a sentence, and `last_answer_error`
  says whether the client got an error for it (`yes` after `copy` means the
  copy could not run it and nobody else could answer).
- When the copy answered: `last_answer_indexed_through` (every change capture
  had recorded up to this instant was in what the statement read) and
  `last_answer_age_seconds` (how long before the answer that was, rounded up).
  For an answer that read a table without its newest changes (fast mode,
  among others) they are what its snapshot files record, as in `/status`.
  Both read `unknown`, and `last_answer_age_unknown_reason` says why, for an
  answer whose snapshot files do not record how far they reach or that read
  no table.
- `counting_since`, `statements_copy`, `statements_source`,
  `statements_refused` and one `reason_<name>` per reason: the server's counts
  since the router started, the same numbers `/status` serves.

What to know about it:

- The port answers it itself, always: with or without a forwarding user,
  before the server has a snapshot, over the simple and the extended protocol
  (psql, psycopg, pgx, JDBC, prepared or not), inside a transaction block, and
  in a failed block too, where PostgreSQL answers nothing but `ROLLBACK`: it is
  how to read which side failed the block, and the block stays failed.
- It is never sent to the source and never run on the copy, and it is not an
  answer: asking twice says the same, and it is in no count. Statements the
  port answers itself (`SET`, `SHOW` of a setting, `BEGIN`, the catalog's
  listings, time travel) do not change the last answer either.
- Send it alone. A message that holds it with other statements (`SELECT 1;
  SHOW dbtrail.router_status` in one `psql -c`) is refused whole (`0A000`) and
  nothing in it runs.
- The name is not a setting: `SET`, `RESET` and `current_setting` of it are
  refused (`42704`). The dot in the name is on purpose: PostgreSQL keeps dotted
  names for extensions, so no setting of its own can have this one.
- `SHOW ROUTER STATUS`, the MySQL port's spelling, is refused here with the
  statement to send: `SHOW ROUTER STATUS is the MySQL port's statement; on
  this port it is SHOW dbtrail.router_status`.
- The time-travel port of `bintrail-pg flashback` routes nothing and does not
  answer it.

#### The copy's worker for short statements

The copy runs `--workers` statements at once, and one more kept for short
statements. Without it, a short statement waited in the same line as the
reports, and with reports of many seconds holding every worker, a sum that
takes a second alone took 13 to 31 seconds under 30 connections.

- **The reports do not change.** Every statement that is not short runs on
  `--workers` workers at most, as many as before this worker was added.
- **Short** is told before the statement runs, from the plan your PostgreSQL
  already gave the port to route it: the plan reads **one table** and **joins
  nothing**. It is not told by the plan's cost: on the copy a report is long
  for its joins, and a sum over a table of 30 million rows costs about as much
  on PostgreSQL as the cheapest reports.
- **A short statement takes any free worker**: the one kept, or one of
  `--workers` no report holds. So the copy can run up to `--workers` plus 1
  statements at once.
- **One table** is counted on the safe side, on the plan PostgreSQL gives,
  not on how the statement is written. Short is a plan with exactly one scan
  of a table (`Seq Scan`, `Index Scan`, `Index Only Scan`, `Bitmap Heap
  Scan`) and only `Aggregate`, `Limit`, `Sort`, `Incremental Sort`, `Gather`,
  `Gather Merge`, `Unique`, `Group` or `WindowAgg` above it. A plan with a
  join (a self-join too), a `SubPlan` or an `InitPlan` (a subquery PostgreSQL
  kept apart), a `CTE Scan`, an `Append` or a `Merge Append` (a partitioned
  table read in more than one partition, a `UNION`), a `Subquery Scan`, a
  function, or any other node is not short. PostgreSQL folds some of those
  shapes into the query before it plans it: a `WITH` used once, a subquery in
  `FROM`, a partitioned table pruned to one partition, and from PostgreSQL 18
  a join of a table to itself on its primary key. When its plan then reads one
  table alone, the statement is short, and on the copy it is one pass over one
  table.
- **Not short** is also any statement the port has no plan for: routing by
  plan turned off, a server with no forwarding user, a plan the source
  refused.
- **Short means one table, not fast.** A grouping of a large table into many
  groups, a `count(DISTINCT ...)` or a window over it reads one table and
  counts as short. Several of those at once can take every worker, the extra
  one included; they still take their turn in order with the reports, so a
  report is never kept waiting for good. What a short statement is kept from
  is waiting behind reports that join tables. Nothing is stopped for it: a
  short statement that turns out long runs to its end.
- **What the extra worker costs.** Memory and threads are given to each
  statement, not shared among the workers: the extra statement has its own
  `--threads` and up to its own `--sql-memory`, so the copy can use one
  statement's memory more than `--workers` alone would, and keeps one more
  worker process warm between statements. Each statement's share of the spill
  disk (half the free disk, split between the statements that can run at
  once) is a little smaller. To spend no more than before, give the router
  one worker less (`--workers`, `PG_ROUTER_WORKERS` in the compose `.env`):
  the copy then runs as many statements at once as before, one of them kept
  for short statements, and the reports run one fewer at a time. With
  `--threads auto`, fewer workers also means more threads each (the vCPUs
  are shared among `--workers`), so set `--threads` too to keep the threads
  as they were, for example `--threads 2` on 8 vCPUs. There is no setting
  that removes the extra worker. With `--threads auto` the extra worker is
  not counted when the vCPUs are shared, so while it runs beside the reports
  there are more threads than vCPUs for a moment: a quarter more with the
  default 4 workers, twice as many with `--workers 1`.
- The port's own checks (a `SET` checked on the copy) and its reads of the
  copy's columns do not wait among the reports.

`/status` says how it stands now, in `copy_lanes`: `kept_for_short` (1),
`long_limit` (`--workers`: how many statements that are not short run at
once), `long_admitted` (those that have their turn: running, or about to,
waiting for a worker behind short statements only), `long_waiting` (those that
wait for their turn), and `refused_wait_timeout` and `refused_queue_full` (the
ones refused for want of a turn since the router started, also counted as
`copy_wait_timeout` and `copy_queue_full` in the reasons). A statement the copy
refuses at once as unavailable (a copy that lives only on S3, among others) is
answered by the source; after the first such refusal, the next statements of
that connection do not wait their turn among the reports to be refused, until
the copy answers one.

#### A report without memory to run

How many reports run on the copy at once (`--workers`) says nothing of what
the history store, the snapshot update and the recent changes hold at the
moment. So before a report starts beside another, the router looks at what
the machine has available. Every report running on the copy, and the new one,
is charged all it may take (the SQL memory and 256 MiB), what the workers
already hold is counted as theirs, and 512 MiB is left over. When they all
fit, it starts. When they do not, it waits up to 5 seconds for room, in the
order reports came, and then **your PostgreSQL answers it**, counted as
`copy_no_memory` in `/status`. The client gets its answer from one or the other, unless your
PostgreSQL cannot be reached by then: that is the error it gets.

- **One report always runs**: with none running, the next starts whatever
  memory there is, so a small machine goes on answering from the copy. What
  changes there is the second report at once: before, it ran too.
- **Short statements do not wait**
  ([which are short](#the-copys-worker-for-short-statements)); their memory
  counts. Neither do a Describe, the port's own checks, or a statement that
  reads no table.
- **A statement that cannot go to your PostgreSQL** (no forwarding user, a
  server that hides tables or columns, the capture account's check, a source
  that cannot be reached) waits the same time and then runs on the copy.
- **Waiting for a worker is still another thing**: a busy copy refuses with
  `53000` and sends nothing to the source.
- A report that waits holds nothing of the copy, its turn included: others
  take turns meanwhile, and `--max-wait` does not run for it. Reports that
  wait do so side by side, not one after another. Once it has memory it takes
  its turn before the statements that have not had one.
- **Only memory makes a report wait here.** A report is charged memory when
  it has its turn, not while it waits for one, and the 5 seconds count only
  the time the machine was short of memory: with every turn taken, a report
  waits for a turn, as long as `--max-wait` allows, and does not go to your
  PostgreSQL. The wait for memory counts in the
  client's `statement_timeout` and in the 300 seconds a statement may take; one
  that can go to your PostgreSQL waits at most half of what is left of its
  `statement_timeout`, so your PostgreSQL has the rest.
- What the machine has is `MemAvailable`, or what is left under a memory
  ceiling of the service (a container's limit, `MemoryMax=`) when that is
  less; page cache not counted as used, unless it is not written to disk yet. Where it cannot be read (not Linux) a
  report starts as it always did, and the log says so (once a minute).
- It sees what another router on the machine holds, not what it is about to
  take: two that start a report at the same instant can be one report over.
  Nor does it see memory taken after a report started.

`BINTRAIL_PG_ROUTER_MEMORY_WAIT` (`pg-router-memory-wait` in the option file)
changes the wait, up to `1m`; `off` starts reports whatever memory there is.
The MySQL router does not do any of this.

`/status` says it in `copy_memory`: `wait_ms`, `statement_bytes` and
`reserve_bytes` (the charge and what is left over), `running_now` and
`waiting_now`, and since the router started: `admitted` (let in), `waited`
(did not get in at once, whatever they ended as), `no_memory` (handed to
their source), `ran_without_source` (no source to go to, so they ran) and
`memory_unreadable` (times the memory could not be read). Absent when it is
off.

#### Whether its memory fits the machine

The router's statements on the copy, the recent changes it keeps for fresh
mode, and the index MySQL's buffer pool are each sized on their own, and on a
machine they share they can together pass what it has. The router adds them
up when it starts and once a minute after, and says the sum in its start-up
lines and in `/status` as `memory` (which shows the last minute's reading).
That sum changes nothing and never refuses to start; what a report does when
the machine is short of memory at the moment is
[above](#a-report-without-memory-to-run).

What it adds up is each part's ceiling, not what it uses now:

- the statements that can run on the copy at once (`--workers` plus the one
  kept for short statements), each at its SQL memory plus the headroom DuckDB
  takes outside that limit (a quarter of it, at least 256 MiB). Its ceiling,
  where it has a memory cgroup of its own, is 512 MiB above that (3 GB with
  2 GB of SQL memory): room for what it spilled and the disk has not taken
  yet, which is not added up because the machine can give it up. Under a ceiling of
  the service's own (`PG_ROUTER_MEMORY`, a container's limit, `MemoryMax=`)
  those pages are charged to that ceiling too until they are written;
- what the recent changes may hold, once for each PostgreSQL server listed:
  each server has its own budget (`BINTRAIL_SQL_TAIL_MAX_BYTES`, a fifth of
  the memory the router plans with unless set), and any of them can be
  switched to fresh mode while the router runs. Not counted with
  `BINTRAIL_SQL_TAILS=off`;
- what each statement's answer may take while it is read and sent (about
  400 MB: 1,000,000 cells, and 64 MB of text four times), once per statement
  that can run at once;
- the results held for clients that have not read them (256 MiB);
- the buffer pool of each index MySQL on the same machine: compose's
  `index-mysql`, or a MySQL on loopback whose host name is this machine's.
  An index on another machine is not asked. One that may be on this machine
  and does not answer is not counted: when the rest fits, the verdict is then
  `unknown`, not `fits`, until it answers.

With no ceiling of its own the router shares the machine with capture and the
index MySQL, and the sum is compared with the machine's memory. Past it, under
heavy reports, the machine can swap and the kernel can stop processes for memory,
the index MySQL among them. The router then warns, in its start-up lines
and in its log (once each time it goes over), with what fits: fewer
`PG_ROUTER_WORKERS` at the same SQL memory, or, when not even one fits, one
worker and the SQL memory that fits it. With a ceiling of its own
(`PG_ROUTER_MEMORY`, the container's limit) the statements, recent changes
and results are compared with that ceiling first: past it, the router's own
statements are the ones stopped, and raising the ceiling is advised only as
far as the machine holds it beside the buffer pool. When they fit it, what
the router can take (its parts, within the ceiling) plus the buffer pool is
still compared with the machine, because a ceiling as big as the machine
keeps nothing from running out; the advice then says the `PG_ROUTER_MEMORY`
that fits. `PG_ROUTER_MEMORY_SHARE` is not a ceiling:
nothing enforces it, so with it alone the router compares with the machine as
without it (the share still sizes the recent changes' budget). The
`SQL_MEMORY` of the compose `.env` is also the web interface's and the MySQL
router's; `--sql-memory` sets this service's alone.

While no PostgreSQL server is listed nothing runs on the copy, and nothing is
said (`verdict` is `idle`).


What each part is given, on a machine that runs all of DBTrail for PostgreSQL
servers (one server in fresh mode, one `install-server.sh` installation), in
MiB. The history store is its buffer pool and about 500 more, less on a small
machine; the Go limits are `GOMEMLIMIT`, which Go aims at and can pass, and
the largest the two services are expected to hold. A report is charged
2,304 MiB (2 GB of SQL memory and 256 MiB).

| | 4 GB | 8 GB | 16 GB | 32 GB |
|---|---|---|---|---|
| Memory the machine has | 3,890 | 7,884 | 15,665 | 32,100 |
| History store (its buffer pool) | 1,150 (896) | 1,536 (1,024) | 3,584 (3,072) | 7,680 (7,168) |
| PostgreSQL port, Go | 972 | 1,971 | 3,916 | 8,025 |
| Capture and web interface, Go | 778 | 1,576 | 3,133 | 6,420 |
| Left over by [the rule above](#a-report-without-memory-to-run) | 512 | 512 | 512 | 512 |
| Left for reports with all of that in use | 478 | 2,289 | 4,520 | 9,463 |
| Reports at once then (one always runs) | 1 | 1 | 1 | 4 |

The last row is the worst moment: the port has fallen behind and a snapshot
update runs, both at their limit. Most of the time they hold much less (on a
16 GB machine under a full write load the port's Go heap was about 1,800 MB
in the median, and the capture service's 20 MB between updates), and more
reports run at once, up to `--workers`. The memory is measured on the 16 GB
machine, and worked out from the same rules on the others.

The factory settings (four workers at 2 GB) can ask for more than a 16 GB
machine has with the index MySQL's default buffer pool on it, so the router
warns there. A 16 GB machine has about 15.3 GiB to give; with one PostgreSQL
server, two workers and a 3 GB index buffer pool fit it, which is how the
boards run, and each more server adds its recent changes' budget.

In `/status`, `memory` has `verdict` (`fits`, `over`, `idle`, or `unknown`
with `why` when the machine's memory or the SQL memory cannot be read),
`compared_with` (`machine` or `own_ceiling`), `available_bytes`,
`need_bytes`, `own_ceiling_bytes` when there is one, and the parts: `slots`,
`statement_bytes` (each, headroom included), `sql_memory_bytes`, `servers` and
`tails_bytes` (every server's together; or `tails_unbounded`),
`results_bytes`, `index_pool_bytes`, `index_pool` (`bundled`, `this_machine`,
`elsewhere`, `unread` or `none`) and `index_pool_unread`. `advice` says what fits
when it is over. The SQL memory and the workers are the ones applied at start.

#### The port's status

```bash
bintrail-console pg-router --status-addr 127.0.0.1:9092 [--status-statements]
curl -s http://127.0.0.1:9092/status
```

`/status` is JSON: per server (by its id), how many statements each side
answered (`copy`, `source`, `refused`), why (`reasons`), and per side how many
finished, how many got an error and how long they took (`answers`), and its
mode: `sql_mode` (`fresh` or `fast`) and where that comes from,
`sql_mode_from` (`environment`, `saved` or `default`). Every PostgreSQL server
is listed with its mode, whether or not a statement reached it yet. The
document also says `fresh` (true when `BINTRAIL_SQL_TAILS` puts every server in
fresh mode) and `sql_mode_forced` (`fresh` or `fast` when that setting decides
for every server), as the MySQL router's does. How old the data of a server's
last answer was is `data_as_of` (every change capture had recorded up to
this instant, a commit time on the source, was in what it read) and
`data_age_seconds` (how long before the answer that was, by this machine's
clock), with `data_age_max_seconds` the worst since the process started. Only
an answer the client got counts, never a statement the source answered or one
that ended in an error. An answer that read a table without its newest
changes (fast mode, among others) is as old as the oldest instant its
snapshot files record, the one a lag limit is measured by (see the lag limit
above): a minute or more for a snapshot just taken, and, for a table with no
change, as old as the update that carried it unchanged. When a file it read
records none, the answer has no age: `data_age_unknown` counts them,
so with any the worst is a floor, and `data_age_unknown_reason` says why the
last one has none. On a source with no write since, the age grows though
nothing is missing; this machine's clock ahead of the source's makes it
larger, and behind it smaller, down to 0. With
`--status-statements` each server also carries `statements`: a row per
statement shape and side, values blanked and table and column names kept. That
address asks for no password: whoever reaches it reads the counts, and with
`--status-statements` the names of the tables and columns your clients query.
`/metrics` on the same address is this process's Prometheus metrics.

An address that cannot be opened (something else is listening there) does not
stop the router: it prints a `WARNING` at start-up, writes it to its log, and
serves the PostgreSQL port without `/status` and `/metrics`. Free the address
or set another, then restart the router.

The reasons, with the MySQL port's names where they mean the same:

| Side | Reason | Why |
|---|---|---|
| copy | `answers_the_same` | everything in it answers on the copy as on PostgreSQL |
| copy | `copy_command` | a command of the copy's own (`SHOW TABLES`, `DESCRIBE`) |
| copy | `hidden_rules` | the server hides tables or columns: nothing is sent to its source |
| copy | `server_group` | the connection reads a [group of servers](#a-group-of-servers-on-the-postgresql-port), which has no one source |
| copy | `deleted_rows` | it reads the [rows deleted since a moment](./analytics.md#rows-deleted-at-the-source), which only the copy has |
| copy | `heavy_on_copy` | its plan on the source is expensive, so the copy answers it even though the port would otherwise send it to the source for how the copy answers it: the answer may differ from PostgreSQL's (simple protocol only, since 0.140.0) |
| copy | `capture_gate` | the server forwards with the capture account, and the statement did not pass that account's check, so the copy answered it without asking the source for its plan |
| source | `cheap_plan` | its plan on the source is under both thresholds: the source answers it, by its indexes |
| source | `result_over_row_cap` | its plan on the source is expensive and says it returns more than 10,000 rows (or `--sql-port-max-rows`, when lower): a result that large may be refused by the copy for its cells or bytes, so it is not tried there |
| source | `explain_failed` | its plan could not be had (the source refused the `EXPLAIN`, a text of more than one statement): the source answers it, its error included |
| source | `in_transaction` | the client's transaction block |
| source | `veto` | a construct the copy answers differently, or is not known to answer the same |
| source | `session_differs` | a session setting the copy is not known to reproduce (`TimeZone`) |
| source | `not_a_select` | `EXPLAIN`, a cursor, a savepoint, `VALUES` |
| source | `catalog_not_on_copy` | a catalog statement the copy does not answer |
| source | `table_not_on_copy` | a table the copy does not hold |
| source | `copy_refused` | the copy could not run it |
| source | `copy_refused_after_written_order` | the copy ran out of memory for it in its own join order, and again when it ran it once more with its joins in the order written; or, for a statement shape the port remembered as needing the order written, in that order (the shape is then forgotten) |
| source | `copy_columns_differ` | a column the copy writes otherwise (a `numeric` without precision) |
| source | `copy_behind_source`, `copy_age_unknown` | the server's lag limit |
| source | `table_not_captured` | a table whose capture lost or dropped changes since its snapshot was read (a table capture skips, a capture ledger that does not say which tables or cannot be read, a lost slot, a snapshot published over a known loss), in fresh and fast mode: the copy holds that table as of its snapshot only. Also a table with no primary key: its changes name no row, so each update of the copy keeps it as its last full read left it. Without a forwarding user, or on a server that hides tables, the copy answers it from that snapshot with a notice that says so (for a table with no primary key: that the copy holds it as of its last full read, and when that read was) |
| source | `capture_state_stale` | capture has not saved its state for more than a minute while the source wrote past the last position it saved, so its record of the changes it dropped is not current and any table of the copy may miss changes, heavy statements included. Where the statement cannot go to the source (a server that hides tables, `source_unreachable`, `capture_gate`, `SUMMARIZE`) the copy answers it with a notice (see [When capture stops saving its state](#when-capture-stops-saving-its-state)) |
| source | `copy_shape_differs` | a table whose columns on the source are not the ones its snapshot recorded (an `ALTER TABLE` since, which PostgreSQL does not announce to capture), heavy statements included. On a server that hides tables or columns the statement is refused instead, and counted as `refused` under this reason |
| source | `join_too_big` | the copy's plan of it has a join estimated far larger than its inputs (from the source's `n_distinct`), in the copy's own join order and in the order written: the copy did not run it |
| source | `copy_no_memory` | the machine had no memory available to run it on the copy beside the reports running there, and none came free in the time it waits for it, 5 seconds unless set ([how](#a-report-without-memory-to-run)). Its next run is tried on the copy again |
| refused | `read_only` | not a read |
| refused | `copy_queue_full` | for the copy, whose workers were all taken and the line for one full: refused with `53000`, not sent to the source; run it again |
| refused | `copy_wait_timeout` | for the copy, it waited for a worker as long as `--max-wait` lets it: refused with `53000`, not sent to the source; run it again |

Here `answers_the_same` counts the statements the copy answered: the ones it
answers as PostgreSQL does and whose plan on the source is expensive.

### When the PostgreSQL router stops

When the router stops (an upgrade, `docker compose up -d` with a new image,
`docker stop`), the PostgreSQL port ends its connections the way PostgreSQL
does, with `FATAL 57P01 terminating connection due to administrator command`,
so a driver or a pool sees the server going away on purpose rather than a
broken network. A connection waiting for its next statement is told at once.
A statement already running has 5 seconds to finish and is answered; one
still running after that is stopped, on the copy or by a cancel request to
your PostgreSQL, and answered with `57P01`. A connection whose login was not
yet confirmed is closed, as before: it was never let in. The router logs one
line with what it did:

```text
level=INFO msg="pgshim: the port shut down; its connections were told so (57P01)" connections=6 told=5 statements_finished=1 statements_stopped=0 closed_without_a_word=0 not_told_write_failed=0 closed_before_login=1 grace=5s
```

`told` counts the connections the `57P01` reached. `closed_without_a_word`
counts statements that did not stop 2 seconds after they were told to, and
`not_told_write_failed` connections the `57P01` could not be written to (the
client had left, or read nothing for a second); either makes the line a
warning, and the first is also logged on its own with the connection's
user, database and address. The whole shutdown fits inside Docker's
10-second stop. A pool in front of the port opens new connections once the
router is back.

### When capture stops saving its state

Whether a table's copy is current is decided from capture's record of the
changes it dropped, which capture saves with its position. A capture that
saved its state and then cannot save it again (the index refuses the write,
the run fails before its save and starts again) keeps the drops it makes
after that in memory only, and the record would still read as current.

So the PostgreSQL port stops trusting the record of a server when both hold:

- **capture's last save is more than a minute old**, by the index's own
  clock (`stream_state.last_checkpoint` against the index server's time, in
  one statement). A running capture saves at every checkpoint (every 10
  seconds in `watch`, 5 in `bintrail-pg stream`) even when the source is
  quiet, and within a fraction of a second of any change, so a save that
  old means capture is not saving. A minute is the same bound the port uses
  for a capture that has saved no state at all.
- **your PostgreSQL's WAL is past the last position capture saved**: the
  port reads `pg_current_wal_flush_lsn()` (on a standby,
  `pg_last_wal_replay_lsn()`) as the server's forwarding user, only once the
  save is past the minute, and compares positions, never clocks. A quiet
  source is not past it, so its copy keeps answering. The question has a
  short connection of its own, at most one per server at a time and one a
  second, not one of the port's connections to its sources: statements sent
  there while the server is stale can take all of those, and the question
  must not wait behind them. If it gets no answer within 2 seconds while the
  save is still old, a server that was stale stays stale.

While both hold, a statement that reads any table of that server's copy is
answered by your PostgreSQL, counted as `capture_state_stale`, heavy
statements included: changes capture did not record can leave rows out of a
table, or keep rows your PostgreSQL deleted. Over the simple and the
extended protocol alike. Where the statement cannot go to your PostgreSQL (a
server that hides tables or columns, a statement routed to the copy as
`source_unreachable` or `capture_gate`, `SUMMARIZE`), the copy answers it
with a NOTICE that says capture's record is not current and why. When the
port cannot ask your PostgreSQL where its WAL stands, the copy answers with a
NOTICE that says it could not check. The NOTICE is sent with the copy's
answer only: a statement the copy fails, and the source then answers, gets
none. Both are counted in `/status` under `capture_state_on_copy` (`stale`,
`unchecked`), and `/status` shows the reason under `capture_state` for as
long as it lasts. The router logs a `WARN` when it starts, naming how long
ago capture saved and both positions, and an `INFO` when it ends, naming
what ended it.

The state is checked when a statement needs it and when `/status` is
requested, at most once a second per server. With neither, nothing is
checked: a capture that stops saving on a router nobody uses is warned about
at the first statement or `/status` request after that.

It ends by itself: once capture saves again, statements go where they went
before, prepared ones included.

What to know:

- **The WAL belongs to the whole PostgreSQL cluster.** Another database, a
  vacuum or a checkpoint of the cluster moves it too, so a stalled capture
  on a cluster where anything writes is distrusted even if the captured
  tables did not change. That sends more to the source, never less.
- **A capture you stopped** makes its last save on the way out, and drops
  nothing after that. The port cannot tell that stop from a capture that
  failed to save, nor see a capture run by another process, so while the
  source writes it sends the server's statements to the source until
  capture runs again.
- **Not covered**: a capture that has not saved a position yet (a first run
  that has seen no committed transaction), and a row saved by a writer that
  does not record the sent-through position (`bintrail-pg reset`, a capture
  older than 0.132.0). On a busy cluster those cannot be told from a stall,
  so the port keeps trusting the record there. A capture that never wrote
  its row at all is the case described in
  [`table_not_captured`](#which-side-answers-a-statement-on-the-postgresql-port).
- **An index clock that steps back** past capture's last save makes that
  save read as just made, until the clock passes it again.

### Listing schemas, tables and columns on the PostgreSQL port

The statements tools send to list what a server holds are answered by the
port from the copy's real tables: psql's `\l`, `\dn`, `\dt` (with or without
a pattern), `\d`, `\d <table>` and `\d+ <table>`; JDBC's `getSchemas`,
`getCatalogs`, `getTables`, `getColumns` and `getPrimaryKeys` (what DBeaver and
Metabase call); SQLAlchemy's inspector (`get_schema_names`, `get_table_names`,
`get_view_names`, `get_columns`, `get_pk_constraint`, `has_table`,
`get_foreign_keys`, `get_indexes`, which Superset calls); and Grafana's table
and column lists. They were checked against PostgreSQL 16 and 18 with psql 13 to 18,
JDBC 42.7, SQLAlchemy 1.4 with psycopg2 and Grafana's queries: for the copy's
tables each prints what it prints for the source's, but for what follows.

SQLAlchemy 2 is answered too
([#3958](https://github.com/dbtrail/dbtrail/issues/3958)), checked against
PostgreSQL 17 with twelve versions from 2.0.0 to 2.1.10, each with psycopg2 and
with psycopg 3: schemas, tables, columns, primary keys and `has_table`, so
pandas' `read_sql_table` works. A [group of
servers](#a-group-of-servers-on-the-postgresql-port) lists the column
`dbtrail_server` and no primary key. `information_schema` is not among the
schemas. On a server that forwards with the capture account, and on one that
hides tables or columns, psycopg 3 connects through SQLAlchemy from the
version after 0.179.0 on
([#3967](https://github.com/dbtrail/dbtrail/issues/3967)); before, use
psycopg2 there. On those two, a type that an extension adds (`hstore`) is said
not to exist, so its values are read as text. asyncpg and pg8000 were not checked.

Each major version of psql writes these commands as statements of its own, and
the port answers each one's: the commands above were run with psql 13.23,
14.25 (the one Ubuntu 22.04 installs), 15.20, 16.16, 17.12 and 18.7, and every
one of them lists the same schemas, tables and columns. Up to DBTrail
0.137.0 only psql 16 was answered in full: 13 and 14 were refused `\dt`, `\d
<table>` and `\l`, 18 `\d <table>` and `\l`, 15 and 17 `\l`.

- **What the copy can be read for, and only that**: the tables and columns a
  statement on the copy reads. A table or a column the server hides is not
  listed, and neither is a primary key one of whose columns it hides. The
  copy's own schema (`main`, where the change log is) is not listed.
- **Each column has the type a result announces for it** (see
  [above](#sql-on-the-copy-from-psql)), so
  what a tool lists is what it then reads: a `varchar(n)`, `jsonb`, enum or
  `interval` column is listed as `text`.
- **`NOT NULL`, the default and the primary key are the source's**, as the
  snapshot recorded them, and so is the table's OID. The primary key is named
  as PostgreSQL names one by default (`<table>_pkey`): the snapshot does not
  record its name. A snapshot taken before DBTrail recorded a table's shape
  lists the table without them (a warning in the log names it); the next
  snapshot records them.
- **What the copy does not have is not listed**: no other index, no foreign
  key, view, sequence, policy, publication, comment, enum or domain, no
  access method, and no named `NOT NULL` constraint (the list psql 18's `\d+`
  prints for a PostgreSQL 18; a column's `not null` is listed). The owner of everything is the user the client connected
  as, and the one database is the one it connected to, with collation `C`
  (text compares byte by byte here).
- **Any other statement on the system catalog is refused** (`0A000`) by name:
  `pg_catalog`, `information_schema` and the `pg_` catalog tables are not run
  on the copy, whose engine has a catalog of its own that would answer with
  its internal schemas and types. `SHOW TABLES` and `DESCRIBE <table>` list
  the copy's tables and columns in its engine's terms. A client version that
  writes these statements otherwise than the versions above is refused the
  same way: a psql older than 13 or newer than 18 may be, for the commands it
  writes differently, until its statements are added.
- `\d` of an index is refused: the copy has no index; `\d <table>` shows the
  primary key. A connection reads the catalog once for a burst of statements:
  a table or a column hidden while it is connected leaves its listing within
  10 seconds, and is not readable in the meantime: a statement that reads the
  table or the column fails as soon as the rule applies.
- **A rule saved while a client is half way through a result does not reach
  the rest of that result.** A client of the extended protocol can ask for
  some rows of a statement and for the rest later (a cursor, a driver's fetch
  size). The port computes the whole result when the statement runs and keeps
  it for that client, so the rows it asks for after a rule that hides a
  column was saved still carry that column: they are rows of a statement it
  was allowed to run when it ran it. Its next statement is answered under the
  rule.

### Interactive `AS OF` from `psql`

The `_flashback` / `_snapshot` / `AS OF` time-travel grammar is also available
over the **PostgreSQL wire protocol**, so you can run single-row time-travel
straight from `psql` (or any PostgreSQL driver) rather than the MySQL-wire shim:

```bash
bintrail-pg flashback \
  --index-dsn 'root:…@tcp(127.0.0.1:3306)/bintrail_index' \
  --shim-config shim.yaml \
  --baseline-dir ./baselines      # optional; enables _snapshot
  # --listen 127.0.0.1:5433 is the default
```

Then connect and query. **Set `dbname` to your PostgreSQL schema** (e.g.
`public`); choose flashback-vs-snapshot with the `_flashback.` / `_snapshot.`
table prefix in the query, exactly like the MySQL shim:

```
psql "host=127.0.0.1 port=5433 user=<tenant> dbname=public"

-- binlog-only view of one row at a past instant:
SELECT * FROM _flashback.orders AS OF '5 minutes ago' WHERE id = 42;

-- baseline-aware view (also resolves rows untouched in the retained window):
SELECT * FROM _snapshot.orders  AS OF '2026-07-01 09:00:00' WHERE id = 42;

-- the bare form on the real table works too:
SELECT * FROM orders AS OF '5 minutes ago' WHERE id = 42;
```

Scope and behaviour track PostgreSQL's current time-travel maturity:

- **Single-row `AS OF` only** — a `WHERE <primary-key> = <value>` predicate.
  Full-table `AS OF` is refused with remediation: the shim's whole-table read
  needs the `CREATE TABLE` metadata a PG baseline does not carry. A whole
  table at a point in time is `reconstruct --output-format parquet` (see
  [Full-table snapshots](#full-table-snapshots)).
- Columns render as **text**, on purpose: a row as it was can carry other
  columns, and other types, than the table has now. Read each one as a string,
  or let your driver text-parse it into a typed target. One caveat: a
  binary/`bytea` value containing a `0x00` byte truncates at the first NUL in
  `psql`/libpq (their text protocol uses NUL-terminated C strings); a driver that
  reads the raw value (e.g. `pgx` scanning into `[]byte`) round-trips it intact.
- Both the **simple and the extended query protocol** are served, so a driver
  in its default mode can prepare `SELECT * FROM _flashback.orders AS OF $1
  WHERE id = $2` and run it with arguments. An argument cannot hold a single
  quote (`'`) here: write such a value in the statement's text.
- **Login** is SCRAM-SHA-256 against each tenant's password in
  `--shim-config` (`shim.yaml`), as on `pg-router`: the password never crosses
  the network. A client that asks for TLS gets it, with `--tls-cert` and
  `--tls-key` (`BINTRAIL_PG_FLASHBACK_TLS_CERT`, `_KEY`) or with a certificate
  made up at start; one that asks for none is answered in clear text. The
  default listen address is loopback, and a bind other machines reach is
  warned about at start.

`bintrail-pg` still ships the MySQL-wire `shim` command as well, if you prefer
to reach the index from MySQL tooling. See
[Time-Travel SQL Setup](time-travel-sql.md) for the full grammar.

---

## Sequences after recovery

Restoring **row data** does not restore the **sequence cursor** behind a
`SERIAL` or `IDENTITY` column. This is the classic PostgreSQL dump/restore
gotcha, and it applies to bintrail-recovered data too — read this section if
your tables use auto-generated ids.

### Why this happens

PostgreSQL's logical decoding does not replicate sequence state. In the words
of the PostgreSQL docs: *"Sequence data is not replicated. The data in serial
or identity columns backed by sequences will of course be replicated as part
of the table, but the sequence itself would still show the start value on the
subscriber."*

For bintrail that means:

- The **id values in your rows are fully captured** — the materialized id
  rides in the row image, and `recover` puts it back verbatim. No data is lost.
- The sequence's own `last_value` is a **separate catalog object** bintrail
  never sees. Nothing in the index knows how far the sequence had advanced.

So after loading recovered rows into a target, the sequence can lag behind the
ids that are now in the table — and the next `INSERT` that draws from it fails
with a duplicate-key error on the primary key.

This is the same boundary MySQL has with `AUTO_INCREMENT`, with one twist:
in PostgreSQL, an INSERT that supplies an **explicit id** (which is exactly
what `recover`'s reversal SQL does) never advances the sequence.

### When you need to fix the sequence

- **Recovering into a fresh or restored target** (a different database, or the
  same database rebuilt from a backup): **always**. The target's sequence
  reflects the backup — or the start value — not the history you just replayed.
- **After the sequence was reset on the source** (`TRUNCATE … RESTART
  IDENTITY`, a manual `setval`, `ALTER SEQUENCE … RESTART`): **yes** — the
  recovered ids are ahead of the rewound cursor.
- **Applying `recover` output on the same live database where the rows were
  deleted**: usually **not needed**. The sequence advanced when the rows were
  first inserted, and a sequence never goes backward on its own — the cursor is
  still past the re-inserted ids. Running the fix anyway is cheap and harmless,
  so when in doubt, run it.

### The fix: `setval` to MAX(id)

After the recovered rows are loaded, point each sequence just past the highest
id actually in the table. `pg_get_serial_sequence` finds the sequence name for
you (it works for both `SERIAL` and `IDENTITY` columns):

```sql
SELECT setval(
  pg_get_serial_sequence('public.orders', 'id'),
  COALESCE((SELECT MAX(id) FROM public.orders), 0) + 1,
  false
);
```

The `+ 1, false` form makes the next `nextval` return exactly `MAX(id) + 1`,
and handles an empty table (next value is 1). Run one `setval` per
sequence-backed column — a table can have more than one.

Avoid running it while writers are actively inserting into the table (the
`MAX` and the `setval` are not atomic together); recovery windows are normally
quiesced anyway.

To fix **every owned sequence in a schema** at once, generate the statements
from the catalog (covers `SERIAL` and `IDENTITY` columns; run the output it
prints):

```sql
SELECT format(
  'SELECT setval(%L, COALESCE((SELECT MAX(%I) FROM %I.%I), 0) + 1, false);',
  quote_ident(sn.nspname) || '.' || quote_ident(seq.relname),
  att.attname, tn.nspname, tbl.relname
)
FROM pg_class seq
JOIN pg_namespace sn ON sn.oid = seq.relnamespace
JOIN pg_depend dep ON dep.objid = seq.oid AND dep.deptype IN ('a', 'i')
JOIN pg_class tbl ON tbl.oid = dep.refobjid
JOIN pg_namespace tn ON tn.oid = tbl.relnamespace
JOIN pg_attribute att ON att.attrelid = tbl.oid AND att.attnum = dep.refobjsubid
WHERE seq.relkind = 'S'
  AND tn.nspname = 'shop';   -- your schema
```

### Out of scope: standalone sequences

A **standalone sequence** — one whose `nextval` values are used directly
(counters, ticket numbers) and never land in a captured table — is
**irrecoverable from bintrail**. Its values never entered the row history, so
there is nothing to derive a cursor from. If such sequences matter to you,
snapshot them by other means (e.g. include them in your regular dumps —
`pg_dump` records sequence state).

---

## Type support

bintrail-pg captures every value as its PostgreSQL text representation (the
`pgoutput` text format) and, on recovery, regenerates it as a standard-conforming
quoted literal that the target column's input function coerces back. Because the
value is stored verbatim as text — never reparsed through a numeric type in the
index — the `numeric`-via-`float64` precision class that the MySQL path had to guard
against simply cannot occur here. (A snapshot file may store some columns as
their type, [read back as the same text](#columns-a-snapshot-stores-as-their-type).)

The following types are **round-trip tested** two ways — insert → capture → index →
`recover` → re-execute the reversal against live PostgreSQL, asserting the column's
canonical `::text` is byte-for-byte identical (`TestOne_PGTypeRoundTripMatrix`), and
through the **baseline+delta reconstruct fold** under deliberately skewed session
GUCs (`TestOne_PGTypeMatrixThroughReconstructFold`) — in `internal/pgstreamrun`,
run across the PG 15/16/17/18 CI matrix:

| Category | Types | Notes |
|---|---|---|
| Integer | `smallint`, `integer`, `bigint` | exact |
| Arbitrary precision | `numeric` (`decimal` is its alias) | full **precision and scale** preserved — values > 2^53 and trailing zeros (`1.50`) survive |
| Floating point | `real`, `double precision` | rendered under pinned `extra_float_digits=3` (shortest-precise) on both capture and baseline sessions |
| Character | `text`, `varchar(n)`, `char(n)` | single quotes and backslashes escaped correctly (`standard_conforming_strings`); `char(n)` round-trips (trailing blanks are insignificant in `bpchar` — PostgreSQL trims them on cast to text) |
| Boolean | `boolean` | |
| UUID | `uuid` | |
| Binary | `bytea` | hex (`\x…`) form — guaranteed by the pinned `bytea_output=hex`, no longer default-dependent |
| JSON | `json`, `jsonb` | `jsonb` tested with an embedded quote |
| Date / time | `date`, `time`, `timestamp`, `timestamptz`, `interval` | rendered under pinned `TimeZone=UTC` / `DateStyle=ISO` / `IntervalStyle=postgres` on both capture and baseline sessions — no longer dependent on server defaults |
| Network | `inet`, `cidr`, `macaddr` | |
| Bit string | `bit(n)`, `varbit` | |
| Range | `int4range` | the other built-in range types share the same text mechanism |
| Array | `integer[]`, `text[]` | element quoting/escaping (e.g. a comma inside an element) preserved |
| Geometric | `point` | |
| Enum | user `ENUM` types | recovered **by label** — the target must declare the same enum type |
| Composite | user-defined composite types | field quoting preserved (embedded comma, doubled quote); the target must declare the same composite type |
| Money | `money` | round-trips, but its text form is **locale-dependent** (`$`-prefixed); recover into a target with the same `lc_monetary` |

The generated reversal SQL is PostgreSQL dialect (double-quoted identifiers,
standard-conforming string escaping, a `SET LOCAL standard_conforming_strings = on`
guard) — the dialect is selected automatically from the source recorded in the index,
so `bintrail-pg recover`, the web interface, and the MCP server all emit valid PostgreSQL
for a PostgreSQL source.

**Extension types** — PostGIS `geometry`/`geography` and pgvector `vector` — are
round-trip tested the same insert → capture → `recover` → re-execute way, in
dedicated CI cells running extension-bearing images
(`TestOne_PGExtensionTypeRoundTripMatrix`); see
[Extensions and custom types](#extensions-and-custom-types) below.

**Untested / best-effort:** `hstore` and other extension-provided types are covered
under [Extensions and custom types](#extensions-and-custom-types) below. Range
types beyond `int4range`, multirange, geometric types beyond `point`,
arrays beyond the tested `integer[]`/`text[]` (multi-dimensional, `NULL`-containing)
are not yet in the round-trip suite — they are captured as text and are expected to
coerce, but verify your own round-trip.

### How each type reads in SQL on the copy

A snapshot of a PostgreSQL source holds each value as the text PostgreSQL
wrote, which is what keeps recovery exact, or, for some columns, as the
value itself (see "Columns a snapshot stores as their type" below); either
way it reads back as the same text. SQL on the copy (the web
interface's SQL page, `bintrail views`, the views file inside each snapshot)
reads each column as the type the table declares, in the table's own column
order, from the shape the snapshot records beside the data. Nothing is
rewritten: a snapshot that records the shape reads this way whichever
version took it. One taken before the shape was recorded reads as text, in
alphabetical column order, until the next full snapshot; the log names such
tables once.

| PostgreSQL type | Reads as |
|---|---|
| `smallint`, `integer`, `bigint` | whole numbers of the same width |
| `numeric(p,s)` up to 38 digits | exact decimal with that precision and scale |
| `numeric` with no precision | exact decimal with 20 digits before the point and 18 after |
| `real`, `double precision` | floating point, `NaN` and `Infinity` included |
| `boolean` | boolean |
| `date`, `timestamp`, `timestamptz` | date and timestamps; `infinity` included |
| `time`, `timetz` | time of day, with its offset for `timetz` |
| `interval` | interval, with its months, days and time kept apart as PostgreSQL keeps them |
| `uuid` | uuid |
| `bytea` | bytes |
| `text`, `varchar(n)`, `char(n)` | text compared byte by byte, so `'Lima'` is not `'lima'` |
| an array of any type above but `bytea`, `numeric` with no precision, `time`, `timetz` and `interval` (`text[]`, `integer[]`, `date[]`, ...) | a list of that type: `labels[1]` is the first element, `'red' = ANY(labels)` works |
| everything else | the text PostgreSQL wrote |

"Everything else" is `json` and `jsonb`, enums, domains, ranges, a `numeric`
wider than 38 digits, with a negative scale or with a scale above its
precision, every extension type, and an array of any of these, of `bytea`,
of `numeric` with no precision, of `time`, `timetz` or `interval`.
`->>` reads a `json` column as it is; an array left as text is the text
`{a,b}`, so `labels[1]` is its first character, not its first element. A
column left as text still compares byte by byte. Each view names the columns
it left as text.

Two kinds of table are read as text throughout: one with two columns whose
names differ only in case (`"Id"` and `"id"`), which the copy cannot tell
apart, and any table in a views file that follows later snapshots
(`bintrail views` without `--pin-snapshot`), because a type written into
such a file would outlive a change of the column's type at the source.

A value its type here cannot hold fails the statement that reads it, with an
error that says so. It is never rounded and never read as NULL:

- `NaN` or `Infinity` in a `numeric` column.
- A `numeric` with no precision holding more than 18 decimals or more than
  20 digits before the point.
- A `date`, `timestamp` or `timestamptz` before the common era, or beyond the
  years the copy's types reach.
- A `bytea` not written as `\x` and hex digits.
- The `time` `24:00:00`, which the copy would show as midnight. A `timetz`
  of `24:00:00` reads as it is.
- An `interval` of `infinity` (PostgreSQL 17).
- An array of more than one dimension (`'{{1,2},{3,4}}'`), or one whose
  first element is not numbered 1 (`'[0:1]={1,2}'`).

The elements of a text array compare as the session compares text. On the
SQL card of a PostgreSQL server that is byte by byte. In a DuckDB of your
own with `default_collation = 'nocase'`, `labels[1] = 'RED'` matches `red`,
where a text column of the same views does not.

A statement that does not read that column is not affected, and neither is
recovery, which works from the text.

In the console's SQL card and the `sql` tool, a statement on a PostgreSQL
server runs by PostgreSQL's rules where the two engines differ in silence:
NULL is the largest value (last in `ORDER BY x`, first in `ORDER BY x DESC`),
`/` between two integers gives an integer cut toward zero (`9 / 2` is `4`,
`-9 / 2` is `-4`), and text compares byte by byte (`'a' = 'A'` is false). A
views file you run in a DuckDB of your own runs under that DuckDB's settings;
these three lines give it the same rules:

```sql
SET default_null_order = 'nulls_last_on_asc_first_on_desc';
SET integer_division = true;
SET default_collation = '';
```

Three things still answer differently from PostgreSQL, with no error:

- A division by zero is NULL, where PostgreSQL fails the statement.
- Text sorts by bytes. PostgreSQL sorts by the collation the database was
  created with, which for anything but `C` orders letters differently.
- `char(n)` compares with its padding, where PostgreSQL ignores trailing
  blanks. On the PostgreSQL port such a statement is not answered by the
  copy: it goes to the source, or is refused where nothing is sent there
  ([which side answers](#which-side-answers-a-statement-on-the-postgresql-port)).
  In the SQL card, the `sql` tool and a views file it is still the copy's
  answer.

A numeric with no precision prints with all 18 decimals (`12345.678` as
`12345.678000000000000000`); it compares, sorts and sums as the same number.

A `CASE`, `COALESCE`, `GREATEST` or `LEAST` whose values are numbers of
different scales can print more zeros on the copy than on PostgreSQL, for the
same value: PostgreSQL writes each value with its own decimals, the copy
gives them all one type and writes every one with that type's. Over a
`numeric(12,2)` column, `coalesce(sum(amount), 0)` of no rows is `0` on
PostgreSQL and `0.00` on the copy, and `CASE WHEN ... THEN amount ELSE 0 END`
writes `0.00` for the rows that take the `0`. The number is the same; a
client that reads it as a number sees no difference. Writing the other value
with the column's decimals (`coalesce(sum(amount), 0.00)`) makes both sides
print the same. (Around a `round()` the port does check this, value by
value, and sends a statement whose decimals would differ to the source.)

### Columns a snapshot stores as their type

Reading text costs most of what a report on the copy spends: every read
turns each value back into its type. So a snapshot stores these columns as
the value itself instead of as text:

- `smallint`, `integer`, `bigint` and `oid`
- `date`, `infinity` and `-infinity` included
- `uuid`
- `numeric(p,s)` up to 38 digits, with a scale below its precision
- `boolean`
- `timestamp` and `timestamptz`, `infinity` and `-infinity` included
- `time`

The views read such a column with the same type and the same values as from
text, so nothing changes in what a statement answers. The files are smaller
and the reads faster. In such a file, a text column whose values repeat
(the key's columns, often) is written with a dictionary, chosen from the
table's first rows; a column with a value per row is not. Every reader that needs PostgreSQL's text (recovery,
reconstruct, refreshes, a views file that follows later snapshots) gets
exactly the text the value was written from.

The columns of the primary key are stored as their type only when they are
`smallint`, `integer` or `bigint`. A filter or a join on such a key can
then skip the parts of the file whose values it cannot match, which it
cannot do on text. The changes after the snapshot find their rows by the
key's text, and a whole number has one text for each value, so every
reader that matches a key writes the stored number back as that text. A key
of text and a number, such as `(k text, id bigint)`, stores `id` as a
number and keeps `k` as text.

Some columns stay text all the same:

- the columns of the primary key of any other type (`uuid`, `numeric`,
  `date`, text...);
- every column of a table with no primary key;
- every column of a table that holds a value that would not read back as the
  same text, such as a `date` or a `timestamp` before the common era, `NaN`
  in a `numeric`, the time `24:00:00`, or a `timestamp` after
  294247-01-10, past what the copy's engine holds. The table is then
  written as text, as before, and the log says which column held such a
  value;
- `numeric(p,p)` (no digit before the point) and every type not listed above.
  Among them `real`, `double precision` and `interval`: the copy's engine
  writes their values back in other words than PostgreSQL does (`1.0` for
  `1`, `nan` for `NaN`, `3 months` for `3 mons`), so their text could not
  be read back from the value. A `char(n)` stays text with its padding,
  which is how it is read already.

A `timestamptz` reads back as PostgreSQL writes it under `TimeZone` UTC,
the setting a snapshot is taken with, whatever time zone the session that
reads the file is in.

A snapshot can hold tables of both kinds, and old snapshots, written as
text, read as before. A table that a refresh writes again in full, from its
file and the changes since, is written with the same columns typed and by
the same rules as a new snapshot of it, whether the file it starts from was
text or typed. It is written as text when a value in it would not read back
as the same text, or when writing it typed fails, which the log says.
Setting `BINTRAIL_PG_TYPED_COPY=0` (or `false`, `no`, `off`) stores
every column as text.

A report that filters or joins on the key skips the parts of a table's
file (row groups, of about 122,880 rows) whose smallest and largest key
cannot match, and a file whose rows are in no order has none to skip. With
`BINTRAIL_PG_SORTED_COPY=1` (or `true`, `yes`, `on`; off by default), an
update that writes a table again in full writes its rows in the order of
its primary key. A key column the file stores as a number (`smallint`,
`integer` and `bigint`, unless `BINTRAIL_PG_TYPED_COPY=0`) is in the order
of its value; every other one, `numeric`, `date` and `uuid` among them, in
the order of its text's bytes, not of PostgreSQL's collation. The switch is
read by `watch` and by `bintrail baseline refresh`. Only those updates: a full read copies the rows in
the order PostgreSQL gives them, so a large table gets its order the first
time an update writes it again. Until it is written again, the changes
since are beside the file, in no order. A table with no primary key is not
sorted. Nothing that reads the copy depends on the order: files in order
and files in no order are read alike, mixed in one snapshot, and turning it
off leaves each file as it is until its next write.

On 20,000,000 order lines (AWS c7g.xlarge, 2 threads and 4 GB for the
engine) writing the table from its file and a delta took 21.2 s in order
and 19.9 s without, the file came out at 305 MB instead of 527 MB, and 2 of
its 163 row groups could hold a given warehouse instead of all 164. The
process peaked at 3.2 GB of memory instead of 0.2 GB. A sort that does not
fit in the session's memory goes to the temporary folder (`TMPDIR`): with
512 MiB and one thread it took 1.2 GB there, for a file of 528 MB, and
41.3 s instead of 36.4 s. How much it takes follows the rows and not the
file: with data that compresses a lot, a file of 13 MB took 1,089 MB there
in another test, and that table was then written in no order, in 6.6 s
instead of 3.9 s, which such a table pays at every write.
One table is sorted at a time. The sort leaves free, in the temporary
folder, 1 GiB and 1.3 times what it reads, and is not started with less
than that and 1.3 times it again. When there is no room, or the write in
order fails, the table is written in no order, as with the option off,
the update goes on, and the log and the update's report say why.

Only this version and later read such a file as before. After upgrading,
write again any views file that follows `current` or the newest snapshot
(`bintrail views` without `--pin-snapshot`): one written by an older version
reads the stored columns as their type, and one written by the version
before this one reads a stored `boolean` as `true` and `false` and a stored
`timestamptz` in the reading session's time zone. A DBTrail older than this one must
not read the snapshots this one writes; until every reader is upgraded, set
`BINTRAIL_PG_TYPED_COPY=0` where snapshots are taken.

A file whose key is stored as a number says so in its footer. DBTrail
0.154.1 and earlier refuse such a file with a message to update DBTrail or
take a new snapshot; they never read the key as text. So going back to
0.154.1 or earlier leaves every table whose primary key has a `smallint`,
`integer` or `bigint` column unreadable there, not only the tables that
stored other columns typed, until that version takes a new snapshot. A
full read taken with `BINTRAIL_PG_TYPED_COPY=0` before going back avoids
it; an update with the switch off does not, as it leaves the table's file
as it is beside its changes. A
snapshot of an older version, its key as text, reads as before, and the
first refresh that writes the table again stores its whole number key as a
number, with nothing to do by hand.

---

### A proxy in front of the port

A proxy such as ProxySQL logs into the port twice:

- **With your application's login**, for every statement it sends. Save that
  username and password as the server's **application login** (the same one
  the MySQL port takes): it opens that server, whatever database the proxy's
  client named, unless that name is another server of this DBTrail (its id or
  its name), which the port refuses with `28000` so that a login never reads
  one server under another's name. If your application's database is called
  like another server here, rename that server, or have the proxy connect
  with the login's own server as the database.
- **With its monitor login**, for its health checks (ProxySQL's
  `pgsql-monitor_username` and `pgsql-monitor_password`). The port takes the
  **monitor login** saved for the MySQL port: one username and password for
  both ports. A connection opened with it opens no server, whatever database
  it names (ProxySQL's is `postgres`), and answers only what the monitor
  sends: an empty query as its ping, `SET`, and `SELECT pg_is_in_recovery()`,
  which is `true` on this port, so a server in a replication hostgroup stays
  among the readers. Any other statement is refused (SQLSTATE `0A000`).

`SELECT pg_is_in_recovery()` is `true` on every connection: the port is
read-only, as a standby is.

### Names the copy reads as its own words

The copy's SQL has words PostgreSQL does not, and a table or column with one of
them as its name is refused by the copy with a syntax error when the name is
written without quotes. PostgreSQL takes the same statement. Measured against a
real PostgreSQL with the comparison harness (`internal/pgcompare`), 169
statements: 73 refused, none answered differently.

- **Tables** named `pivot`, `unpivot`, `qualify`, `asof`, `anti`, `show`,
  `describe` or `summarize`: `SELECT id, v FROM pivot` is refused, and so is
  `FROM pivot AS t`.
- **Columns** named `at`, `by`, `anti`, `semi`, `asof`, `positional`,
  `qualify`, `pivot`, `pivot_longer`, `pivot_wider`, `unpivot`, `unpack`,
  `glob`, `lambda`, `show`, `describe` or `summarize`: `SELECT id, at FROM t`,
  `WHERE describe IS NOT NULL` and `sum(by)` are refused.

Written another way, each of them answers as PostgreSQL does: the name in
double quotes (`"at"`, `FROM "pivot"`), the table with its schema
(`FROM public.pivot`), or the column with its table (`t.at`). `SELECT *` is not
affected.

On the PostgreSQL port each of these names, written without quotes where a
name stands (a select item, a table after `FROM` or `JOIN`, an operand), is
quoted before the copy reads it, with or without a forwarding user, so the
statement answers as PostgreSQL does. Where PostgreSQL reads the word as its
own syntax (`GROUP BY`, `ORDER BY`, `PARTITION BY`, `AT TIME ZONE`, `SHOW` at
the start) it is left alone, and so is the copy's own syntax that PostgreSQL
refuses (`QUALIFY` as a clause, `ASOF JOIN`): through a forwarding user that
goes to your PostgreSQL, which refuses it. A name the port does not quote (an
alias written right after a table, `FROM t at`) still gets the copy's syntax
error (SQLSTATE `42601`), or goes to your PostgreSQL through a forwarding
user.

## Extensions and custom types

- **bintrail installs nothing in your database.** Capture is via the built-in
  `pgoutput` plugin only — no output plugin, no `CREATE EXTENSION`, no event
  trigger. This is a deliberate red line, and it is what lets bintrail-pg work
  against managed PostgreSQL (which forbids custom extensions).
- **PostGIS is round-trip tested.** `geometry` and `geography` columns stream
  as hex-EWKB, which embeds the SRID and round-trips losslessly back into
  PostgreSQL — proven empirically by `TestOne_PGExtensionTypeRoundTripMatrix`
  against the `postgis/postgis` image in CI. The target just needs PostGIS
  installed. (`REPLICA IDENTITY FULL` is required, as for any table: see
  step 3.)
- **pgvector is round-trip tested.** `vector` columns stream as their bracketed
  text form (`[0.5,-1.25,3.75]`) and round-trip byte-for-byte — same test,
  against the `pgvector/pgvector` image in CI. The target needs the extension
  installed.
- **Other extension/custom types** (`hstore`, …) are captured **as their text
  representation**. Recovery into a target that has the same extension installed
  is expected to work; treat exotic types as best-effort and test your
  round-trip. (Enums, ranges and user-defined composite types are round-trip
  tested — see the [Type support](#type-support) matrix.)
- **TimescaleDB hypertables are out of scope.** Logical decoding emits the
  underlying *chunk* tables (`_timescaledb_internal._hyper_*`), not the
  hypertable, so a hypertable is not captured coherently in this release.
  bintrail-pg detects a chunk relation in the stream and **warns once** (so you
  are never silently indexing raw chunks under their physical names) — but it does
  not synthesize the logical hypertable.

---

## Limitations

- **`UNLOGGED` tables are not captured.** They bypass the WAL by design, so logical
  decoding never sees them. bintrail-pg **warns** when an UNLOGGED table is in
  capture scope (at `stream` startup and in `bintrail-pg doctor`) — under a
  `FOR ALL TABLES` publication and under a `FOR TABLES IN SCHEMA` (PostgreSQL
  15+) publication's member schemas alike — but the changes are still not
  captured, so don't rely on bintrail for UNLOGGED data.
- **A cascade child must be in the publication.** A foreign-key `ON DELETE CASCADE`
  / `SET NULL` is captured (PostgreSQL performs it as ordinary row changes) **only
  if the child table is published**. If a published parent has an unpublished
  cascade child, the cascade rewrites are not captured — bintrail-pg warns (startup
  + doctor); add the child to the publication.
- **`TRUNCATE` is recorded as an audit marker, not a reversible change.** A
  PostgreSQL `TRUNCATE` emits no per-row `DELETE`, so left uncaptured it would be
  indistinguishable from "nothing happened". bintrail-pg records it as a
  `schema_changes` row (`ddl_type = TRUNCATE TABLE`) — the same durable audit
  trail MySQL's DDL leaves — surfaced by the `list_schema_changes` MCP tool and in
  the `schema_changes` table. It is a *record that the truncate happened*, not a
  reversible event: `recover` has no per-row before-images to put back, and a
  `reconstruct` whose window crosses the truncate refuses instead of bringing the
  removed rows back. A multi-table `TRUNCATE a, b` records one marker per
  published table; a truncate of an out-of-scope table records nothing. All of
  this needs a publication that publishes `truncate`: without it PostgreSQL
  sends nothing and no marker is recorded (see
  [step 4](#4-create-a-publication)).
- **Other schema changes are inferred, not read.** See
  [Schema changes on PostgreSQL](#schema-changes-on-postgresql).
- **Sequence cursors are not captured.** The materialized id values in your rows
  *are* captured; the sequence's own `last_value` (a separate catalog object) is
  not — logical decoding does not replicate sequences. After a restore, re-point
  each `SERIAL`/`IDENTITY` sequence past `MAX(id)` — recipe and when it matters
  in [Sequences after recovery](#sequences-after-recovery).
- **`GENERATED ... AS IDENTITY` / generated columns** can need care on recovery
  (`GENERATED ALWAYS AS IDENTITY` rejects an explicit insert; `STORED` generated
  columns are absent from the stream before PostgreSQL 18). Treat as best-effort.
  The copy never holds a generated column: the database computes it. On
  PostgreSQL 18 a table with a `VIRTUAL` generated column cannot be captured,
  and one with a `STORED` one needs `publish_generated_columns = stored` on the
  publication (see step 3 of the setup).
- **Full-table `reconstruct` writes snapshots** (`--output-format
  parquet`, and `baseline refresh`) **or SQL psql loads** (`--output-format
  psql`); a mydumper dump stays MySQL's (see
  [Full-table snapshots](#full-table-snapshots)). `bintrail-pg drill`
  rehearses the restore into a scratch PostgreSQL from the psql files.
  `verify` is supported too: baseline-anchored, live-source, and
  recover-input modes are all supported for PostgreSQL sources (see
  [verify — Notes per source](verify.md#notes-per-source), including how the
  live-source coverage check differs). **Single-row** `reconstruct` and
  the shim's single-row `_snapshot` work against a PG baseline and are
  validated end-to-end for scalar types — including the GUC-sensitive set,
  rendered under session GUCs pinned identically at capture and baseline;
  container types remain best-effort (see
  [Querying and recovering](#querying-and-recovering)). (`recover` and
  `recover-cascade` work unconditionally, with no baseline needed; cascades
  are captured as ordinary row changes — see
  [Querying and recovering](#querying-and-recovering).)
- **No connection attribution.** `pgoutput` does not carry the backend PID, so
  the `connection_id` column is empty for PostgreSQL sources. Forensic
  attribution ("which session made this change") is therefore a MySQL-only
  capability today, and this is a **settled decision, not a pending gap**
  ([#1212](https://github.com/dbtrail/dbtrail/issues/1212)): the only way to
  recover the backend PID is to install something into your database, and
  bintrail installs nothing into a source. Everything else forensics offers —
  the full before/after row images, the change timeline, `--query-hash`
  grouping where the source logs statements — works identically on PostgreSQL.
- **One database per slot.** A logical slot is scoped to a single database; to
  capture multiple databases on one cluster, run one `bintrail-pg stream` (and
  slot/publication) per database.
- **No BYOS agent.** The web interface captures PostgreSQL sources (**+ Add
  server** → PostgreSQL); `bintrail agent` (BYOS) does not support PostgreSQL.

The data-safety gates for PostgreSQL are closed
([#597](https://github.com/dbtrail/dbtrail/issues/597)): the data-safety set
(type fidelity, identity/generated recovery, slot/WAL monitoring, RI-FULL
validation, DDL-drift handling, the silent-loss coverage guards above),
baseline-anchored single-row `reconstruct` / time-travel with the
baseline↔delta rendering-GUC identity and its fold-validated type matrix
(#593), the managed-PostgreSQL smoke matrix (RDS and Aurora — see
[Managed PostgreSQL](#managed-postgresql)), and source-aware web interface
presentation including the live replication-health panel (v0.20.1).
**Full-table** `reconstruct` writes snapshots (`--output-format parquet`, and
`baseline refresh`) or SQL psql loads (`--output-format psql`); a mydumper dump
stays out of scope (above). `verify`
(baseline-anchored, live-source and recover-input) is supported.

---

## Schema changes on PostgreSQL

PostgreSQL's change stream carries row changes, not schema statements: no
`CREATE TABLE`, `ALTER TABLE` or `DROP TABLE` ever reaches bintrail-pg as text.
What the stream does carry is a description of each table (its name and its
columns with their types) sent before the first change made under a new shape.
bintrail-pg compares each description with the last one it saw for the same
table, identified by the table's internal number (its OID, which survives a
rename), and records what changed in `schema_changes`:

| What the stream shows | Recorded as |
|---|---|
| Same table, new name or new schema | `RENAME TABLE` (one row under each name) |
| Same table, other columns | `ALTER TABLE`, listing the columns added, dropped and retyped (a renamed column reads as one dropped plus one added, and the text says so) |
| A new table under a name another table held, the old one gone | `DROP TABLE` then `CREATE TABLE` |
| A new table under a name another table held, the old one still there under another name | `RENAME TABLE` for the old one, then `CREATE TABLE` |
| A table that was not in the publication when capture started | `CREATE TABLE` (labelled when it is a partition), or `ALTER PUBLICATION` when the catalog shows it was added to the publication after it existed |
| A table taken out of the publication and added back | `ALTER PUBLICATION`, marked `gap=uncaptured`: its changes while it was out were never captured, and `reconstruct` and the snapshot-pair `verify` refuse a window across it |
| A `TRUNCATE` | `TRUNCATE TABLE` |

Nothing is installed in your database for this; it is read from the stream
alone.

**A change no write followed is not in the stream.** Until the next change
made to the table, nothing of an `ALTER TABLE` reaches bintrail-pg, and the
copy keeps the columns of the table's snapshot until its next snapshot. The
PostgreSQL port does not wait for either: before the copy answers a
statement, it compares the columns of the tables the statement reads with
the source's catalog, and sends the statement to the source when they differ
(see [Which side answers a statement](#which-side-answers-a-statement-on-the-postgresql-port)).

**Which rows belong to which shape is exact.** PostgreSQL decodes every
change with the table as it was when that change was made, so a row is never
assigned to the wrong set of columns.

**When the change happened is a range, not an instant.** The stream says the
change happened after the last change made under the old shape and at or
before the first one under the new shape, nothing finer. Each inferred row
starts with a marker carrying that range, for example:

```
/* dbtrail: inferred from relation shape; oid=16411; instant=at-or-before; low=0/16B3748@2026-10-17T10:00:00Z; high=0/16B9A20@2026-10-17T10:20:00Z */ ALTER TABLE shop.orders: added note (text)
```

**The exact instant, when the server keeps commit times.** With
`track_commit_timestamp = on` (a server setting that needs a restart; on
managed PostgreSQL, check that your provider lets you set it; `bintrail-pg
doctor` says whether it is on), bintrail-pg reads from the catalog when the
statement that gave the table the shape the stream shows committed, and the
marker says `instant=exact; at=<time>`, the range still beside it. When several
changes fall in one range (a column added, then retyped), that is the last of
them. It does so only where the catalog can prove it:

- an added column, or a retyped one whose change rewrote the table, when the
  column's catalog row and the table's still agree and the column has no
  column-level grant (a later statement on that column, such as `SET
  STATISTICS` or `SET NOT NULL`, or on the table, such as a `GRANT`, moves one
  of them; a retype that does not rewrite the table, such as `varchar(10)` to
  `varchar(20)`, is never exact);
- a dropped column, whose catalog row is never written again;
- a rename or a schema move, from the table's row type, which a later `GRANT`
  or column change does not move;
- a new table, from its row type, when the table's earliest column carries the
  same time.

Not caught, and read as the change's time: an `ALTER ... OWNER TO` later in the
range for a rename, and one later statement that rewrites both a changed
column and the table (a multi-part `ALTER`). The catalog must also show the
table with the columns the stream does (when bintrail-pg is catching up past a
later change, it does not), and the time must lie inside the range. Anything
else stays "at or before". A renamed column is never exact. Reading the times
uses a connection of its own and never stops capture: if the catalog cannot
answer, bintrail-pg logs a warning (at most every ten minutes, with how many
reads failed) and dates the rows by range.

The row's `detected_at` is the exact instant when there is one; otherwise the
start of the range (the end, when the range has no start). Its stream position
is the end. `reconstruct` places an inferred row by its range either way. `reconstruct` refuses a point in
time whose window overlaps the range of an inferred `DROP TABLE` or `RENAME
TABLE`, since the table may or may not have changed yet at that point; the
refusal says so and says which points in time can still be rebuilt. A
`TRUNCATE TABLE` is reported by PostgreSQL with its exact transaction, so it
has no range and refuses exactly where it happened. A table that was not written
to for a while after the change has a wide range.

**Tables added to the publication.** A table added to a `FOR TABLE`
publication has a row in the catalog written when it was added, and with
`track_commit_timestamp = on` bintrail-pg reads its time. A table first seen
after capture started whose catalog row is later than the table itself is
recorded as added (`ALTER PUBLICATION`), not created; its changes from before
are outside what capture covers, like the changes before capture started. A
known table seen again after it was added back is recorded with the gap, so a
rebuild that would need the changes made while it was out refuses instead of
missing them. A table that no change has shown yet is caught too when it was
in the publication when capture started and its row is later than that. When
the catalog shows an add later than the change being read (bintrail-pg is
behind), the stretch is refused as well, since the table may also have been
out before. Changing a table's row filter or column list (PostgreSQL 15+)
rewrites the same row and reads the same way; the row says so. Not seen: a
table added back while `track_commit_timestamp` is off, or while the catalog
cannot be read (bintrail-pg warns); a table no change had shown, taken out and
added back while bintrail-pg was stopped; a table taken out again and not yet
added back; tables covered by a `FOR ALL TABLES` or `FOR TABLES IN SCHEMA`
publication or through a published parent (they are not added one by one); and
a server clock stepped back across the add, since the add is placed by time.
The live-source `verify` compares with the source as it is now and does not
read these rows: a gap shows there as a difference.

**What cannot be seen.** Anything that changes neither a column's name or type
nor the table's name or schema: indexes, constraints, defaults, `NOT NULL`,
ownership, grants, comments, `SET LOGGED` / `UNLOGGED`. A `DROP TABLE` that is
not followed by a new table of the same name leaves no row: the table simply
stops appearing. A table created while bintrail-pg was stopped is taken as
already existing when capture starts again, so it gets no `CREATE TABLE` row.
On the first restart after upgrading to a version that records table
identities, a table whose stored shape predates that is matched by name: if
its columns differ, the change is recorded as an `ALTER TABLE` whose text says
it could also have been a drop and a create, and `reconstruct` does not refuse
on it the way it does on a `DROP TABLE`. The statement text and the role that
ran it are never available.

**If detection cannot start.** What detection needs is read when capture
starts. If that read fails (for example a very slow index database),
bintrail-pg captures rows as usual and does not detect schema changes until
its next restart, and logs that at ERROR level. The table shapes seen during
that run are stored without their position in the stream, so the next start
compares against the last shapes detection did see, and a change made in
between is still found then (its range covers the whole run).

**After a restart.** PostgreSQL resends changes from the point it last
confirmed, which can be earlier than what bintrail-pg had already recorded.
Each table description is compared with the shape that table had just before
it in the stream, so a resent stretch is read exactly as it was the first time,
and a change already recorded is not recorded again.

**Changes that look like DDL but are not.** Narrowing a publication's column
list (`ALTER PUBLICATION ... SET TABLE t (a, b)`, PostgreSQL 15+), or on
PostgreSQL 18 turning `publish_generated_columns` on or off, changes the
columns the stream carries without changing the table. It is recorded as an
`ALTER TABLE`.

**Where names come from during catch-up.** When bintrail-pg is behind and a
name moved to a new table, whether the old table was dropped or renamed (and
to what) is read from the database as it is now, which can be later than the
point being processed. The row says so.

## Managed PostgreSQL

Logical replication works on managed offerings that expose it; the only setup
difference is *how* you set `wal_level` and grant replication.

| Provider | Validated? | `wal_level = logical` | Replication privilege |
|---|---|---|---|
| **Amazon RDS for PostgreSQL** | **Smoke-validated** (PostgreSQL 16) | Set `rds.logical_replication = 1` in the parameter group, then **reboot**. (A parameter group set at *instance creation* applies at the initial boot — no reboot needed.) | Master user has it (`rds_replication`); grant others with `GRANT rds_replication TO <role>;`. |
| **Amazon Aurora PostgreSQL** | **Smoke-validated** (16-compatible, Serverless v2) | Same, in the **cluster** parameter group. | Same as RDS. |
| **Google Cloud SQL** | Documented only — **not validated** | Set the `cloudsql.logical_decoding` flag on, then restart. | Use a user with `cloudsqlsuperuser` / the replication grant. |

**Smoke-validated** means the full pipeline was exercised end-to-end against a
real instance of that flavor: `bintrail-pg doctor` passes, `stream` creates its
slot and captures INSERT/UPDATE/DELETE into `binlog_events` with full
before/after images, and `recover` generates a correct reversal. The smoke is
`scripts/managed-pg-smoke.sh` (it runs against *any* PostgreSQL DSN — the
managed part is the provisioning), and a gated CI job
(`.github/workflows/managed-pg-smoke.yml`, `workflow_dispatch`-only) provisions
an ephemeral RDS or Aurora instance, runs it, and tears everything down.

Cloud SQL is *expected* to work — bintrail-pg is an ordinary
logical-replication client — but it has **not** been smoke-validated, so its
row is setup documentation, not a support claim. Extending the validated
matrix follows demand ([#535](https://github.com/dbtrail/dbtrail/issues/535)).

Two observations from the RDS/Aurora validation runs: the master user captures
out of the box (it already holds `rds_replication`), and both flavors default
`max_slot_wal_keep_size` to `-1` (unlimited) — `doctor` WARNs about it; set a
bound as you would for any production source.

In all cases bintrail-pg connects as a **client** — there is nothing to install
on the managed instance beyond the publication and `REPLICA IDENTITY FULL` on
the tables to capture, which are plain SQL.

---

## Troubleshooting

> Tip: run `bintrail-pg doctor` to catch most of the rows below *before* they cost
> you a debugging cycle — it checks `wal_level`, publication coverage, replica
> identity, `max_slot_wal_keep_size`, and live slot health in one shot.

| Symptom | Cause / fix |
|---|---|
| `wal_level is "replica", must be 'logical'` | Set `wal_level = logical` and **restart** the server (a reload is not enough). |
| `publication "…" does not exist — create it` | Create the publication first (step 4) — bintrail-pg never creates it. |
| `publication "…" does not cover requested table(s) […]` | Your `--schemas`/`--tables` include tables not in the publication; `ALTER PUBLICATION … ADD TABLE …` (or widen the publication). |
| `table is not at REPLICA IDENTITY FULL; its changes are NOT captured` | `ALTER TABLE <t> REPLICA IDENTITY FULL` (each partition too, for a partitioned table); capture of the table resumes by itself, and its next full read brings the copy up to date (step 3). On PostgreSQL 18, read the generated-columns note in step 3 first. |
| `cannot undo a change in … was not captured, because the table was not at REPLICA IDENTITY FULL` | The window holds an `UPDATE` or a `DELETE` that version 0.138.0 recorded while the table was not at `FULL`. It cannot be undone (step 3). |
| `table's replica identity does not hold its primary key; its changes are NOT captured` | `ALTER TABLE <t> REPLICA IDENTITY FULL`; capture of the table resumes by itself (step 3). |
| `table has a primary key declared DEFERRABLE; its changes are NOT captured` | Make the key not deferrable (`ALTER TABLE <t> DROP CONSTRAINT <key>, ADD PRIMARY KEY (...)`), or take the table out of the publication (step 3). |
| `publication "…" applies a row filter or column list to table(s) […]` | A PG15+ `WHERE (...)` row filter or column list makes pgoutput emit only a subset of changes (silent data loss). Recreate the publication — or `ALTER PUBLICATION … SET TABLE …` re-listing the tables — without `WHERE (...)` / column lists. |
| `publication "…" does not publish […] — those changes would be silently lost` | The publication was created with a narrowed `publish` option (e.g. `WITH (publish = 'insert')`). Run `ALTER PUBLICATION … SET (publish = 'insert, update, delete, truncate')` (it keeps the publication's tables and other options), or recreate it leaving `publish` unset (the default publishes all operations). |
| `replication slot "…" is invalidated (wal_status=lost; max_slot_wal_keep_size exceeded)` | The source dropped WAL the slot still needed (slot was stopped too long). The data since the checkpoint is gone — `bintrail-pg reset` (drops the slot + clears the checkpoint), re-seed, and raise `max_slot_wal_keep_size` / keep the consumer running. `bintrail status` shows this as a loud `EVENTS PERMANENTLY LOST` banner. |
| `no table was read: replication slot "…" is still being created after 5m0s` | A snapshot was asked for while capture was creating the slot, and the slot did not get its position in 5 minutes: write transactions open on the source since before the creation began are holding it back (`pg_stat_activity`: the oldest `xact_start` among the rows with a `backend_xid`). Nothing was read. Run the snapshot again once the slot has a `confirmed_flush_lsn` in `pg_replication_slots`. |
| `replication slot "…" no longer exists: it was removed while the snapshot was read` | The slot the snapshot started from was dropped before the read ended, so the changes made since may not be captured. The snapshot was not kept. Run it again once capture is attached. |
| `the snapshot is not published: capture of this server started reading the source at …, after …` | The slot was replaced while the tables were read, and capture started from the new one. The snapshot was not kept. Run it again. |
| `the table's snapshot holds its changes from … on, and capture of the server started reading the source at …, after it` | The snapshot was taken before capture had its slot (possible before this check existed), so changes between the two were never captured. The update is refused; a scheduled update is replaced by a full read of the source, and a snapshot taken by hand (`snapshot run`) repairs it too. |
| `whether the table's snapshot starts before capture of the server did could not be checked` | The update could not read where capture started from the index (`stream_state`), within 5 seconds. The update is refused rather than letting the table through, because once rewritten a gap in it could not be seen again; a scheduled update is replaced by a full read, as for any failed update. Check the index is reachable and the account can read `stream_state`. |
| `resuming from a saved checkpoint but replication slot "…" no longer exists` | The slot was dropped while a checkpoint still pointed at it. Creating a fresh slot would skip data, so bintrail-pg refuses — `bintrail-pg reset --index-only` to clear the checkpoint and start fresh if the gap is acceptable. |
| `must include replication=database` (connection error on `--repl-dsn`) | Add `replication=database` to the `--repl-dsn` connection string. |
| Permission denied opening replication / creating slot | The role needs the `REPLICATION` attribute (`ALTER ROLE <r> REPLICATION;`), or on managed PG the provider's replication grant. |

---

## See also

- [Install](install.md) — all install methods and the env-file convention.
- [Streaming](streaming.md) — index requirements and the streaming model.
- [Query & Recovery](query-and-recovery.md) — querying history and generating
  reversal SQL (flavor-agnostic — same for PostgreSQL, MySQL, and MariaDB).
- [MariaDB as a source](mariadb.md) — the sibling source.
