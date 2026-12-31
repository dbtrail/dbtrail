# Support scope

This document is the canonical statement of what the DBTrail project does
and does not support. Issue triage links here; reports outside this scope
are closed with a pointer to this file.

## The contract

DBTrail's contract with your infrastructure is one line:

> **A reachable MySQL 8.0, 8.4 or 9.7 via `--index-dsn`.**

DBTrail installs and versions **its own schema** on that server — databases
(`CREATE DATABASE IF NOT EXISTS`), tables, and idempotent migrations, via
`init`, `up`, and the control plane in `bintrail-console watch`. The **bintrail binary** never
installs, supervises, or operates a mysqld **on the host** (no apt/yum
mysql-server, no managed daemon) — that boundary is architectural and
permanent.

The project does **ship** a packaged MySQL, in two forms: the bundled
`docker-compose.yml` includes a pinned, containerized MySQL 8.4 as the default
index store, and `install-server.sh` (the installation without Docker) puts a
pinned MySQL 8.4 in place as the **history store**, run by systemd. BYO via
`--index-dsn` stays co-equal in both. In neither does the bintrail binary
start or manage that mysqld: the container's entrypoint and systemd do.
Shipping it is **not** operating it; see the ship-vs-operate boundary below.

## In scope (we own this)

- The bintrail binaries and their commands, flags, and documented behavior.
- The index **schema**: its tables, migrations, and data correctness
  (every row event, full before/after images).
- DBTrail's own tooling for operating the index *data*: `rotate`, `status`,
  `doctor`, `archive reconcile`, Parquet archives and their queries.
- The recovery and consistency tooling: `query`, `recover`, `recover-cascade`,
  `reconstruct`, `baseline`, and `verify` (the data-consistency check that
  proves a recovery would reproduce the source).
- The web interface, the MCP server, the time-travel shim.
- The Docker images we publish, **including the pinned MySQL 8.4 index image
  bundled in docker-compose**: its build, tuned defaults, and documented
  upgrade path. We ship and version that image; we do not operate your running
  instance of it (see ship-vs-operate below).
- `install-server.sh` and the **history store** it sets up: the pinned MySQL
  8.4 build and its checksum, its options and memory rule, its systemd unit,
  the generated credentials, re-runs and the documented 8.4 upgrade path. We
  ship and configure it; we do not operate it.

## Out of scope (the operator owns this)

**Operating the running index MySQL** is the operator's responsibility in the
free core — and this holds whether you bring your own server, run the MySQL
8.4 image we bundle, or run the history store `install-server.sh` sets up.
Shipping it is not operating it. All of it is yours:

- Sizing, InnoDB tuning, and capacity planning — the math is documented
  in [Capacity Planning](./capacity.md); running the numbers and the
  disk is yours.
- Backups and restore of the index server, and replication of the index
  itself. One case is the exception, on Kubernetes only: with the Helm
  chart's `historyStore.replica`, the chart runs a second history server and
  DBTrail keeps it as a replica of the first and puts it in its place when
  the first one's node is lost ([Kubernetes](./kubernetes.md), which also
  says what that does not cover). DBTrail does this with SQL statements
  only; it still never installs, starts or stops a MySQL. Everything else
  in this list stays yours for both servers.
- Disk-full conditions, corruption, and crash recovery of the server.
- Executing MySQL version upgrades (including the bundled 8.0→8.4 path; the
  8.4 datadir is non-downgradable), and distribution/managed-flavor quirks
  (RDS, Aurora, Cloud SQL, MariaDB) of the **index** server.

The **supported surface is two cells, both tested in CI** (the 8.0/8.4/9.7
integration matrix): (1) a **MySQL 8.0, 8.4 or 9.7 reached via `--index-dsn`**
(BYO; the 9.x Innovation releases between LTS lines are not supported),
and (2) the **pinned MySQL 8.4 we ship**, as the bundled image or as the
history store `install-server.sh` puts in place (the same version and
tuning). We own those builds and the schema/migrations on them; the *operation* of whatever server
you actually run — BYO or bundled — is not part of our defect matrix.

> Want the index **operated** for you — sized, backed up, upgraded, kept
> alive on-call? That is exactly what the managed service at
> [dbtrail.com](https://dbtrail.com) is for.

## The bundled MySQL 8.4 index: we ship it, you operate it

The root `docker-compose.yml` bundles a pinned, containerized **MySQL 8.4** as
the default index store so the four-line quickstart works with zero
prerequisites. It holds the forensic record (`binlog_events` with full
before/after images) — **it is your system of record, not a throwaway.**
The boundary triage cites:

- **We ship it.** We package, pin, and tune the image, generate its
  credentials (no static default), and document its `8.0→8.4` upgrade path.
  Bugs in *that* — the image build, the tuned defaults, the migration runbook
  — are ours.
- **You operate it.** The running instance is yours: disk and disk-full,
  backups and restore, corruption and crash recovery, and *executing* the
  upgrades we document. **Volume loss = re-index** (back up the
  `bintrail-index-data` + `bintrail-index-secret` volumes together). The
  managed tier at [dbtrail.com](https://dbtrail.com) operates it for you.
- **BYO stays co-equal.** Set `INDEX_DSN` in `.env` to a MySQL 8.0, 8.4 or 9.7 you run
  and remove the bundled `index-init` + `index-mysql` services (see
  [docker.md](./docker.md)) — same ship-vs-operate split, your server.

## The history store without Docker: we ship and configure it, you operate it

`install-server.sh` installs DBTrail as systemd services and sets up the
**history store**: a pinned MySQL 8.4 from Oracle's generic Linux build, with
its own programs (`/opt/dbtrail-history`), data directory
(`/var/lib/dbtrail-history`), option file, system account, port on
`127.0.0.1` and service (`dbtrail-history`). It never installs a MySQL package
from apt, never reads or changes a MySQL the machine already runs or its
option files, and never initialises a data directory that is not empty. See
[install.md](./install.md#install-on-a-linux-server-without-docker).

- **We ship and configure it.** The pinned build and its checksum, the options
  and memory rule (the bundled container's), the unit, the generated
  credentials (`0600` root), what a re-run does, and the documented in-place
  8.4 upgrade. Bugs in *that* are ours.
- **You operate it.** The running instance is yours, as for the container:
  disk and disk-full, backups and restore (`/var/lib/dbtrail-history` with
  `/etc/dbtrail-history` and `/etc/bintrail/bintrail-console.env`),
  corruption and crash recovery, and *running* the re-run that upgrades it.
- **BYO stays co-equal**: `INDEX_DSN` given to the installer, or already in
  `/etc/bintrail/bintrail-console.env`, and no history store is set up.

## Source server configuration (required for correct capture)

DBTrail captures changes from your **source** database — **MySQL**, **MariaDB**,
or **PostgreSQL**; see [Supported source families](#supported-source-families)
below. The requirements here cover a **MySQL** (and MariaDB) source's ROW-format
binary logs; PostgreSQL's capture requirements (logical replication, `wal_level`,
`REPLICA IDENTITY`) live in [docs/postgres.md](./postgres.md). Faithful capture
requires the source to be configured **server-wide** (not just per-session):

- `binlog_format = ROW`.
- `binlog_row_image = FULL`. Partial images (`MINIMAL`/`NOBLOB`) — **including from
  a per-session `SET SESSION binlog_row_image = MINIMAL`** while the global is `FULL`
  — are **out of scope**: DBTrail indexes incomplete before/after images as if
  complete, so `recover` emits NULLs for unchanged columns and its `WHERE` clause
  matches nothing.
- `binlog_row_value_options` must **not** include `PARTIAL_JSON` — partial JSON
  updates log only a diff, leaving no complete after-image to recover from.

DBTrail's startup preflight and `bintrail doctor` validate the `binlog_row_image`
they see on bintrail's own connection; bintrail can't observe what other
application sessions set, so preventing per-session overrides is the operator's
responsibility. Data captured while the source violated these requirements is out
of scope — configure the source (see
[deployment.md → Source MySQL Requirements](./deployment.md#2-source-mysql-requirements))
and re-index.

## Supported source families

DBTrail captures from three source families. **All of them index into the same
MySQL index** — there is no per-source index store, and the index schema is
identical across sources (that portability is deliberate). Pointing `--index-dsn`
at a non-MySQL server is **not** supported.

| Source | Status | Capture mechanism | Guide |
|---|---|---|---|
| **MySQL** 8.0, 8.4 and 9.7 LTS (incl. Percona, RDS, Aurora, Cloud SQL) | Supported | ROW-format binlog over the replication protocol | [streaming.md](./streaming.md) |
| **VillageSQL** 0.0.8 (MySQL 8.4, Percona Server 8.4 and MySQL 9.7 bases) | Supported for tables whose columns use only MySQL's own types; a table with a column of a type an extension defines is left out, and named by `server add` and `doctor` | Same as MySQL | [villagesql.md](./villagesql.md) |
| **MariaDB** 10.11+ (10.11, 11.4, 11.8 and 12.3 tested) | Supported | ROW-format binlog (MariaDB GTID) | [mariadb.md](./mariadb.md) |
| **PostgreSQL** 15 to 18 (14 may work, best effort) | Supported, via the separate `bintrail-pg` binary | Logical replication (`pgoutput`) | [postgres.md](./postgres.md) |

**MongoDB** 6.0.9+ is **experimental**, through a separate `bintrail-mongo` binary
built from source, and is not supported: see [mongodb.md](./mongodb.md).

**We install nothing in your source database.** DBTrail connects as an ordinary
read-only replication client. For PostgreSQL specifically, capture uses the
**built-in `pgoutput`** logical-decoding plugin only — DBTrail never installs a
custom output plugin, runs `CREATE EXTENSION`, adds an event trigger, or places
any other server-side component in your source, and it never writes to the
source. This keeps managed PostgreSQL (RDS/Aurora/Cloud SQL) in scope. We
**validate** the source's configuration (`wal_level`, `REPLICA IDENTITY`, the
publication); we never create it for you.

**Operating the source-side capture prerequisites is the operator's
responsibility** — the same ship-vs-operate split as the index. In particular, a
PostgreSQL logical replication **slot retains WAL** until DBTrail consumes it: if
`bintrail-pg` is stopped long enough, the slot can fill the source's disk. Sizing
`max_slot_wal_keep_size`, monitoring slot lag, and the source's own disk are
yours (`bintrail-pg doctor` reports slot/WAL health — see
[postgres.md](./postgres.md)). Capturing from a misconfigured source
(non-`FULL` row image, `PARTIAL_JSON`, a PostgreSQL table that is not at
`REPLICA IDENTITY FULL`) is out of scope: such a PostgreSQL table is not
captured, and `bintrail-pg doctor` says so ([postgres.md](./postgres.md)).

**MariaDB topologies that are not supported.** DBTrail captures a MariaDB
source that is one server, including one server that writes into several GTID
domains. These are not supported, and data captured from them is out of scope:

- Galera clusters;
- multi-master rings;
- several servers writing into the same GTID domain;
- a primary failover that changes the `server_id` within a domain while
  capture runs.

See [mariadb.md](./mariadb.md#limitations).

## Reporting issues

Bugs in DBTrail's binaries, schema, tooling, web interface, or docs: please open
an issue with reproduction steps — those are always in scope. If your report
is about the index MySQL server's own operation (disk, backups, upgrades,
corruption), or about data captured under an unsupported source configuration
(non-`FULL` row image, `PARTIAL_JSON`, or one of the MariaDB topologies listed
above), see the lists above first.
