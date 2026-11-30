# Streaming from MySQL

This page explains `bintrail stream` — the real-time indexing mode that connects to MySQL over the replication protocol instead of reading binlog files directly.

---

## The Source MySQL User

Before streaming (or monitoring a source from the web interface's "+ Add server" form), create a user on the **source** MySQL with the privileges DBTrail needs. Run this on the source:

```sql
CREATE USER 'dbtrail'@'%' IDENTIFIED BY <choose a password>;
GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'dbtrail'@'%';
-- For the first copy of your tables (the baseline) and every later full read.
-- MySQL/Percona 8.0 or later:
GRANT RELOAD, BACKUP_ADMIN, PROCESS, SHOW VIEW ON *.* TO 'dbtrail'@'%';
-- MariaDB and MySQL 5.7 have no BACKUP_ADMIN; run this instead:
-- GRANT RELOAD, PROCESS, SHOW VIEW ON *.* TO 'dbtrail'@'%';
-- Managed MySQL (RDS, Aurora, Cloud SQL) and RDS for MariaDB: run this
-- instead of GRANT RELOAD:
-- GRANT LOCK TABLES, SHOW VIEW ON *.* TO 'dbtrail'@'%';
```

Put a password of your own in quotes where it says `<choose a password>`. As written, MySQL refuses the line on purpose, so no user is created with a password copied from this page. On MariaDB or MySQL 5.7, run the `CREATE USER` line on its own first and check it worked: there, a `GRANT` to a user that does not exist can create it with no password.

Run both `GRANT` lines. The first one is what capture uses, and each privilege in it maps to exactly one thing DBTrail does:

| Privilege | Why DBTrail needs it |
|---|---|
| `REPLICATION SLAVE` | Consume the binlog event stream — DBTrail registers as a replica (`COM_BINLOG_DUMP`). |
| `REPLICATION CLIENT` | Discover the start position and detect gaps: `SHOW BINARY LOG STATUS` / `SHOW MASTER STATUS`, `SHOW BINARY LOGS`, `@@gtid_purged`, `@@gtid_executed`. |
| `SELECT` | Snapshot the schema (column types, primary keys, foreign keys) from `information_schema`, and run the preflight checks. |

DBTrail **never writes to the source**, and nothing on the capture path ever locks it. Capture does not use `RELOAD`, `LOCK TABLES`, `PROCESS`, `SHOW VIEW`, or `EXECUTE`. The second `GRANT` is for the baseline, below.

This account is for capture alone. The MySQL port (served by `bintrail-console router`) never forwards statements with it under [Engine Routing](time-travel-sql.md#engine-routing-mysql-answers-the-copy-takes-the-heavy-reads): it uses a server's [forwarding account](time-travel-sql.md#the-forwarding-account), a second user you create for it, and does not forward for a server that has none (the copy answers that server alone). What this account reads is every table its `SELECT` covers, and `SELECT ON *.*` covers the `mysql` schema too, password hashes included; the least-privilege variant below bounds it to the monitored schemas.

<a id="if-you-also-want-baselines-add-a-lock-privilege-and-show-view"></a>

### The baseline needs a lock privilege and `SHOW VIEW`

A **baseline** is the first full copy of your tables, and it is part of the
setup, not an extra. The copy you query and its scheduled updates,
`reconstruct`, Time-travel and `verify` all start from one. The web interface
takes it with **Read database now**, and the command line with
`bintrail dump` and `bintrail baseline`. Capture on its own only gives you the
changes made from now on (row history and undo): a row nobody has touched
since is not in it.

DBTrail reads the source in full again later too: when a column is added,
dropped, renamed, retyped or given another character set, on a `TRUNCATE`, `DROP` or `RENAME` of a table,
and when a new table appears. So the account needs these privileges for as
long as it is in use, not just on the first day.

Grant them when you create the user. Leaving them out fails late: capture
starts clean, and the first copy is refused hours or days afterwards. A
baseline is a `mydumper` run, and it needs:

```sql
-- MySQL/Percona 8.0 or later:
GRANT RELOAD, BACKUP_ADMIN, PROCESS, SHOW VIEW ON *.* TO 'dbtrail'@'%';
-- MariaDB and MySQL 5.7 (BACKUP_ADMIN does not exist there):
-- GRANT RELOAD, PROCESS, SHOW VIEW ON *.* TO 'dbtrail'@'%';
```

`PROCESS` lets the read see every connection's running statement, so it waits
until none has run for 1 s or more before it takes the lock: without it, a long
query by another account is not waited for, and writes to the tables it reads
stop until it ends ([measurements](snapshot-lock-measurements.md#ftwrl-waits-for-a-quiet-source-first)).
`SHOW VIEW` lets the dump copy views: mydumper stops the whole baseline at the
first view it cannot read (`SHOW VIEW command denied`), in every lock mode.
The lock privilege depends on the lock mode below: managed MySQL cannot use the
default one, so it uses `lock-all`, which needs `LOCK TABLES`.

Baselines are **point-consistent by default**: every worker thread opens its
snapshot at the same instant, so the result represents one moment rather than a
table stitched together from several. That guarantee is what needs a lock, held
only for the moment the threads synchronize — never for the duration of the
dump. A baseline that is not point-consistent yields a table state that never
existed, and every answer reconstructed from it inherits that silently.

**That moment can stretch.** The lock itself is held for tens of milliseconds
(a median of 13 to 73 ms measured, never above 141 ms). Before it is granted,
the server may wait for work already running, and what stops during that wait
depends on the mode and the server:

- `ftwrl` on MySQL waits for a query already reading a dumped table, and writes
  to *that* table stop until the query ends, so an application whose
  transactions touch it stops too. A running `ALTER TABLE` delays the start of
  the dump but does not stop writes, and once the dump starts no schema change
  can run until it ends.
- `ftwrl` on MariaDB does not wait for queries, but it does wait for a running
  `ALTER TABLE`, and while it waits **every write on the server stops**, until
  the `ALTER` ends or, past 60 seconds, the snapshot fails.
- `lock-all` waits for an open transaction that wrote to a dumped table and has
  not committed. On MySQL, writes to some of the other dumped tables stop until
  that transaction commits.

Take baselines that read the source when no long queries, long transactions or
`ALTER TABLE` are running, and on MariaDB with `ftwrl` never during an
`ALTER TABLE`. The numbers are in
[How long a snapshot blocks writes](snapshot-lock-measurements.md).

Two ways to satisfy it, both point-consistent:

| Lock mode | Privileges | Use when |
|---|---|---|
| `ftwrl` (default) | `RELOAD` or `FLUSH_TABLES`, **plus** `BACKUP_ADMIN` on MySQL/Percona 8.0+ | Self-hosted MySQL, Percona and MariaDB. |
| `lock-all` | `LOCK TABLES` (global, or on the dumped schemas) | Anywhere, and the only option on managed MySQL and RDS for MariaDB — see below. |

Both also need `SHOW VIEW` when the dumped schemas hold views.

**On Amazon RDS and Aurora, use `lock-all`.** `BACKUP_ADMIN` cannot be granted
there at all (`GRANT BACKUP_ADMIN` fails with *"ERROR 1227 … you need the
RDSADMIN USER privilege"*), and `ftwrl` issues `LOCK INSTANCE FOR BACKUP` first,
so it cannot work no matter what else you grant. mydumper says so itself: *"We
support LOCK_ALL and SAFE_NO_LOCK modes for RDS/Aurora."*

The web console's snapshots pick it **on their own**: when no lock mode was
set, a source whose host name is an Amazon RDS or Aurora endpoint
(`*.rds.amazonaws.com`, RDS Proxy included) gets `lock-all`, and a snapshot
whose default `ftwrl` is refused (the global lock denied, or `RELOAD` /
`BACKUP_ADMIN` missing, as on an RDS reached through an IP or a CNAME) is
retried once with `lock-all`. It never falls back to a mode without a lock.
The snapshot records the mode it used. `BINTRAIL_CONSOLE_BASELINE_LOCK_MODE`
(`BASELINE_LOCK_MODE` in `.env` on the compose install) only overrides that
choice, for every server. `bintrail dump` does not choose: pass
`--lock-mode lock-all` there.

If you grant neither, capture still runs and the baseline is refused, with a
message naming the exact `GRANT` to run. Until it is granted there is no copy
to query, to update or to rebuild a table from. It never quietly falls
back to a snapshot it cannot vouch for. The low-privilege escape hatches are
`safe-no-lock` (needs nothing extra, but **aborts** rather than write a torn
snapshot, so expect it to refuse on a write-active source) and `no-lock` (accepts
a torn snapshot — see [dump-and-baseline.md](dump-and-baseline.md)).

**Least-privilege variant, for a server that captures chosen schemas.** `SELECT ON *.*` covers every schema on the server, MySQL's own `mysql` schema with its account tables included, and capture reads none of that. When you name the schemas to capture (the **Schemas** field of the server, `--schemas` on the command line), grant `SELECT` on those alone. It is the only privilege you can scope: the two `REPLICATION` grants are global-only in MySQL.

```sql
CREATE USER 'dbtrail'@'%' IDENTIFIED BY <choose a password>;
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbtrail'@'%';
GRANT SELECT ON `shop`.* TO 'dbtrail'@'%';      -- repeat per monitored schema
-- On Amazon RDS or Aurora only: the source check reads the binlog retention here.
-- GRANT SELECT ON mysql.rds_configuration TO 'dbtrail'@'%';
```

The web interface writes this block for you: type the schemas in **Schemas** on the server's form and the SQL it shows grants `SELECT` on those, one line each. A server with **Schemas** left blank captures every schema, so it needs the global grant of the first block.

In a `GRANT`, `_` and `%` in a schema name match any character, so `` `shop_eu` `` also covers a schema named `shopXeu`.

The baseline `GRANT` from the first block stays as written: `RELOAD` and
`BACKUP_ADMIN` are global-only as well.

If you scope `SELECT`, it must cover **every column of every monitored table**, or the schema snapshot fails with `no columns found for the requested schemas`.

> The source must also have `binlog_format = ROW` and `binlog_row_image = FULL`. The preflight check (and `bintrail doctor`) refuses to start otherwise — verify with `SHOW VARIABLES LIKE 'binlog_%';`. Set `binlog_row_image = FULL` **server-wide**: the preflight only sees its own connection, so a per-session `SET SESSION binlog_row_image = MINIMAL`/`NOBLOB` on another connection still writes partial images that index as incomplete (unsupported — see [SUPPORT.md](./SUPPORT.md)). Also keep `binlog_row_value_options` clear of `PARTIAL_JSON`, which logs only a JSON diff.

---

## MariaDB as a source

bintrail can stream from a **MariaDB** source (the index stays MySQL). It
detects MariaDB from the server's `VERSION()`, so no flag is needed. Everything on this page applies, including gap
detection on resume, which now works for MariaDB in both position and GTID mode.
The MariaDB-specific setup, version support, limitations, and
troubleshooting live on the dedicated page: **[MariaDB](mariadb.md)**.

## PostgreSQL as a source

bintrail also captures from **PostgreSQL** via the separate `bintrail-pg`
binary, over logical replication (`pgoutput`) — the index still stays MySQL.
Setup, requirements, the slot/WAL operator boundary, type support, and
limitations live on the dedicated page: **[PostgreSQL](postgres.md)**.

---

## The Problem

`bintrail index` reads binlog files from disk. That works well for self-managed MySQL where you have filesystem access, but it doesn't work for managed MySQL services (Amazon RDS, Aurora, Cloud SQL). Those services don't give you file access to the binlog directory.

The solution is to connect to MySQL as if you were a replica. MySQL's replication protocol sends binlog events over the network in real time. `bintrail stream` uses this protocol to receive and index events continuously, without ever touching a file.

---

## MySQL Replication Protocol Basics

When MySQL runs as primary in a replication setup, replicas connect using the `COM_BINLOG_DUMP` command and receive an event stream. The primary sends every event as it commits: `GTIDEvent`, `QueryEvent`, `RowsEvent`, `RotateEvent`, etc.

**GTID vs position mode**: MySQL supports two ways to identify a position in the binlog stream:

- **Position mode** (`--start-file`, `--start-pos`): The traditional approach — a filename and byte offset. Simple but tied to a specific server instance.
- **GTID mode** (`--start-gtid`): Each transaction gets a globally unique ID (`server-uuid:sequence-number`). MySQL tracks which GTIDs have been executed and resumes from the right point even after a failover. Use GTID mode on any setup where GTID replication is enabled (which is most managed MySQL services).

**First-run auto-discovery**: with no `--start-file`/`--start-gtid` and no saved checkpoint, `bintrail stream` (and `bintrail up` / `bintrail-console watch`, which take no start flags) discovers the start point from the source. On a MySQL source with `gtid_mode=ON` it reads `@@GLOBAL.gtid_executed` and starts in **GTID mode** — which is what makes live-source `bintrail verify --source-dsn` work without any flags. Otherwise it falls back to the current binlog file/position and starts in position mode: when GTIDs are off, or when the executed set is empty (a fresh server with zero transactions — starting from an empty set would replay the binlog from the beginning instead of from now). A **MariaDB** source always starts in GTID mode: it reads `@@gtid_binlog_pos` (one GTID per replication domain) and starts from there. MariaDB gives every transaction a GTID, so on a server that has written nothing yet (`@@gtid_binlog_pos` is empty) it starts in GTID mode from the empty set, which means "from the first transaction". A MariaDB capture that already has a position-mode checkpoint keeps resuming in position mode; see [MariaDB](mariadb.md#moving-a-position-mode-capture-to-gtid) to move one.

---

## Checkpointing and `stream_state`

The `stream_state` table has exactly one row (enforced by a `CHECK (id = 1)` constraint). It records:

| Column | Description |
|--------|-------------|
| `mode` | `"position"` or `"gtid"` |
| `binlog_file` | Current binlog filename |
| `binlog_position` | Byte offset — in GTID mode, the last processed event; in position mode, the end of the last **complete** transaction (or DDL), which may trail the last processed event |
| `gtid_set` | Full accumulated GTID set (GTID mode only) |
| `events_indexed` | Running count |
| `last_event_time` | Timestamp of the last indexed event |
| `last_checkpoint` | When the checkpoint was last written |
| `server_id` | The `--server-id` used |
| `bintrail_id` | The server identity this checkpoint belongs to |
| `flavor` | Source flavor — `mysql`/`mariadb` (this command) or `postgres` (written by `bintrail-pg`); selects the recovery SQL dialect |
| `gap_lost_at` / `gap_lost_detail` | Stamped when an unfillable gap permanently lost data — see [Binlog Gap Detection](#binlog-gap-detection) and the [continuity signal](rotation-and-status.md#stream-continuity-no-data-lost). Never cleared |
| `gap_acked_at` | When an operator acknowledged that loss by stopping the server in the web interface. It silences the alarm only; every new loss sets it back to NULL |

`gap_lost_at` holds one moment: when the newest loss was detected. Every loss is also kept as its own row in the `capture_losses` table, with the stretch of time its events can lie in: from where the lost events can start (`lost_from`: the last event capture had read, or the first event of a transaction it had started and not finished, whichever is older) to the detection (`lost_at`). A later loss adds a row and never removes one. Reconstruct, `verify --check recover`, `export`, the MCP `reconstruct` tool and the web interface refuse a window that overlaps any of these rows, or the `gap_lost_at` moment. That covers a loss noticed after the window ended, and an earlier loss whose `gap_lost_at` a later one replaced. An index that has not been migrated since this table was added (any streaming command creates it) is checked against `gap_lost_at` alone, as before, and a warning says so once. An account that may not read the table (a per-table grant list that predates it) cannot rule a loss out: reconstruct reports the window as not evaluable and `verify` as inconclusive. An account that may not write it (with grants per table, MySQL refuses the table whether or not it exists) does what every build before the table did: it stamps `gap_lost_at` and goes on, so capture keeps running and the alarms fire, and it logs an ERROR on every loss saying what to do: have an account that may `CREATE` tables in the index database run any capture command (or `init`) so the table exists, then grant `SELECT`, `INSERT` and `UPDATE` on `capture_losses` to the account that writes the index. It also marks the stretch of that loss in `stream_state` (`loss_record_incomplete_from` .. `loss_record_incomplete_until`), and every reader refuses a window that overlaps the stretch as not evaluable, because a loss in it may be in no record once a later loss replaces `gap_lost_at`. If even that mark cannot be written, capture stops at the loss, as the last resort. A window after the stretch is not affected, so once the grant is fixed, a full snapshot taken after it works as usual. The mark is never cleared by capture. To clear it, after fixing the grant and accepting that the windows inside the stretch may be missing changes, run on the index database: `UPDATE stream_state SET loss_record_incomplete_from = NULL, loss_record_incomplete_until = NULL WHERE id = 1`. Short of that, `--allow-gaps` (CLI) or `allow_gaps: true` (MCP) reconstructs over it with a warning.

Nothing removes a row from `capture_losses`, and that includes a row that should not be there. One way to get such a row: a capture that lost its lock to another process (for example, two daemons pointed at the same index) can have a write still in flight that reaches the index after the new owner started, and records a loss the new owner never had. A window that overlaps such a row is refused like any other. To reconstruct over it anyway, pass `--allow-gaps` on the command line or `allow_gaps: true` to the MCP `reconstruct` tool; the result then carries the loss as a warning (and a snapshot built that way records it in its metadata).
| `source_health` | Periodic source-health snapshot (JSON) powering the web interface's replication-health panel (e.g. a PostgreSQL slot's state) |

**GTID accumulation**: In GTID mode, the stream state doesn't store just the latest GTID — it stores the entire accumulated executed GTID set. This is how MySQL replication works: when resuming, you tell MySQL "I've already seen all of these GTIDs, send me everything after."

**Checkpoint interval**: Default 10 seconds, configurable via `--checkpoint`. On MySQL and MariaDB the position is also saved soon after capture writes complete transactions to the index, at most every 150 ms (see below), so on a source that is being written the interval mostly matters when nothing else saved. The interval is the maximum amount of data that could be re-received from MySQL if the process crashes — batches are written to `binlog_events` independently of the checkpoint ticker (whenever a batch fills at the end of a transaction, a second after a transaction ended, or a DDL boundary is hit), so a crash between a write and the next checkpoint can leave already-indexed events beyond the durable checkpoint. On resume, `bintrail stream` deletes any `binlog_events` rows at or beyond the actual replay start (the saved position, or the gap-auto-advanced position if a purge was detected) before streaming resumes, so the re-received events are re-inserted cleanly instead of duplicating (single-writer index, so this is safe). In GTID mode this also removes any rows from a transaction that was still open — flushed but not yet committed — when the last checkpoint was written, since GTID replay restarts a transaction from its beginning rather than from a byte offset.

**Checkpoint-boundary safety**: in GTID mode the checkpoint advances **only at transaction-commit boundaries**, never mid-transaction, so a saved `gtid_set` is always a set of fully-applied transactions — a crash can't persist a partial GTID that would skip the rest of that transaction on resume. In position mode the persisted `binlog_position` advances **only at the end of a transaction or a DDL**, never inside a transaction — it may trail the last processed event, and a resume reads the open transaction again from its start. This holds for sources with `gtid_mode=OFF` too: their transaction ends (an XID, or a `COMMIT`/`ROLLBACK` query for a non-transactional table) are recognized without a GTID.

**How soon a change is in the index**: complete transactions are written together in batches. A batch is written when it holds `--batch-size` rows, and otherwise one second after capture read the end of the oldest transaction in it. A busy source fills its batches and never waits; a quiet one has each change in the index about a second after capture read it. Before, a change that did not fill a batch waited for the checkpoint, 10 seconds by default. `BINTRAIL_COMMIT_WITHIN` changes the second (`500ms`, `2s`); `off` brings back the wait for the checkpoint. With Docker Compose it is `COMMIT_WITHIN` in `.env`. On MySQL and MariaDB the position is saved right after such a write, and after a full batch, once no complete transaction waits unwritten, at most every 150 ms; a transaction with no row capture keeps (another table's, a DDL) moves it too. So the saved position (`stream_state`) is a fraction of a second behind what capture read, not up to 10 seconds, which is what lets a reader compare it with the source's own position. It never names a transaction whose rows are not in the index. A crash between a write and that save leaves rows past the saved position, as a crash before the checkpoint always could, and the cleanup in the paragraph above removes them on resume. On a source written all the time this is up to about seven one-row writes a second to `stream_state`. On PostgreSQL the write saves the position with it, because a resume there deletes nothing and would index those rows twice. The cost is, on a source that writes little, up to one small write to the index per second.

**What a reader sees**: a reader of the index (`query`, `recover`, `reconstruct`, the MCP tools, the web interface, a copy refresh) sees each source transaction whole or not at all. Rows of complete transactions are still written together in batches, as before. Rows of a transaction larger than one batch are written into an index transaction of their own, which commits when the source transaction's end is captured. Two caps bound that index transaction: 100,000 rows, and 10 seconds open. The row cap keeps the commit within what the index server accepts in one transaction; the time cap keeps partition rotation from waiting on it. A transaction past either cap is made visible in parts, readers can see part of it until its end arrives, and each split is counted in `bintrail_stream_transaction_splits_total`, with a warning in the log the first time a transaction splits. A split does not move the checkpoint: a resume still reads that transaction again from its start, and the cleanup above removes the parts already written.

**How long that cleanup takes**: it is bounded by the checkpoint, not by the size of the index. Every checkpoint records the lowest `event_id` the next cleanup could possibly need to delete, and the delete only looks above it — a range on the primary key instead of a scan of the whole table. Measured on a 20,000-row, partitioned fixture: 20,002 rows touched without the bound, 201 with it; the GTID pass, which is the slower of the two, goes from 59,606 to 203. Two cases have no bound recorded and run the old full scan, once each: the first resume after upgrading, because the saved checkpoint predates the column, and the first resume after `--reset`, which discards the position the bound described along with the checkpoint itself. Both heal at the next checkpoint. An unfillable-gap auto-advance keeps its bound — the advance only ever moves forward, so a row at or beyond the new position was captured after the old one and still sits above it, and a daemon recovering from a purge is the last one that should also be handed a full table scan.

**What a restart looks like while that cleanup runs**: it is a delete over `binlog_events`, and on an index with no recorded bound it can take minutes. Capture does not start until it finishes, so the daemon is up but no events are arriving. It says so now: one log line when the step starts (naming the mode, the file and the position it is cleaning from, and that capture is blocked), and one when it ends, with how many rows it deleted and how long it took, including when it deleted none, which is the usual outcome after a clean stop. In GTID mode a third line separates the two passes, because the second one (the scan for open-transaction rows) can take longer than the delete before it. In the web interface, the server keeps its Start/Stop controls and its row shows `CLEANING UP` instead of `PENDING`; over the API the same fact is `monitor_phase: "resume_cleanup"` on `/api/servers`, and `phase` inside the `monitor` object on `/api/servers/{id}/monitor`. The `bintrail_stream_*` metrics now exist from before this step rather than after it, so a restart shows up as a scrape target reporting zeros instead of one that disappeared. Those zeros are what the shipped `BintrailNothingBecomingRecoverable` rule reads (`time() - bintrail_stream_last_flush_timestamp_seconds > 300`, `for: 5m`), so on a long cleanup it now fires about five minutes in rather than five minutes after the cleanup ends. The alert is right either way (nothing is becoming recoverable while the cleanup runs) but it arrives earlier than it used to, and the log lines and `CLEANING UP` phase above are what tell whoever it wakes that the daemon is working rather than stuck.

**Restarting while that cleanup runs**: the restart ends the daemon, but the delete keeps running inside the index server until it finishes. The next start used to send a second delete, which waited on the locks of the first and failed after 50 seconds with `Lock wait timeout exceeded`, and each further restart left one more delete behind. Now the start looks at the index server's process list first. If a cleanup from an earlier run is still there (same user, same database, the cleanup's own statement), it does not send another: it prints `Cleanup: a cleanup from a previous run is still running on the index (connection 812, running for 14m0s); waiting for it`, looks again every 5 seconds, and starts its own cleanup when the earlier one is gone. In the web interface the row shows `WAITING FOR EARLIER WRITES`; over the API that is `monitor_phase: "resume_cleanup_waiting"` with `monitor_phase_detail` naming the connection. The wait has a ceiling, `--cleanup-wait-timeout` (default `1h`, `0` turns the look off). Past it the start fails with an error that names the connection and how long it has run, and the `monitor` object carries `error_code: "earlier_cleanup_running"`. A server added from the web interface is tried again on its own; the source given on the command line is not, and that daemon exits. The look needs no extra grant: a MySQL user sees the connections of its own account. If the process list cannot be read, the start goes on as it did before. DBTrail does not end the earlier delete for you; `KILL <connection id>` on the index server does, and the next start then runs a cleanup of its own.

**Restarting while an index write runs**: the same holds for the batch INSERT that ended a run by passing `--write-timeout`, and for a checkpoint write that passed it: the client stops waiting, the statement keeps running inside the index server. So the start looks for those too (an INSERT into `binlog_events` or `stream_state` with the statement DBTrail sends, same user, same database) and waits for them before it reads the saved checkpoint and again before the cleanup, printing `Cleanup: an index write from a previous run is still running on the index (connection 812, running for 40s); waiting for it, up to 1h0m0s`. Starting beside them was not only an outage: a batch INSERT waiting on a gap lock does not block the cleanup, so it landed after the replay and indexed its rows twice, and a checkpoint write that landed after the next start had read the older checkpoint moved capture past rows that start had already deleted. If the cleanup still runs out of lock wait (`Lock wait timeout exceeded`, from a lock the process list does not show, such as an idle open transaction), nothing of that run was written yet, and the source given on the command line is restarted under the same backoff and give-up rule as a write-deadline failure instead of ending the daemon. The same holds for a deadlock (`Deadlock found`) of the cleanup. The looks of one start share the ceiling: the look before reading the checkpoint and the one before the cleanup wait `--cleanup-wait-timeout` in total, not that much each. `--cleanup-wait-timeout 0` turns all of this off, the protection against duplicated and lost rows included. Another DBTrail process that writes the same index database as the same MySQL user, such as a file-mode `bintrail index`, sends the same batch INSERT, so a restart waits for it too. A run counts as healthy, and resets the restart rule, when one of its passes captured for more than 10 minutes without a break: each pass of the stream, including the passes capture starts by itself after a transaction cut by a disconnect, is measured from its first checkpoint or first indexed batch (for a server added from the web interface, its first progress) to its end. A pass that only waited counts zero, so a start that only waits is never healthy, and a long pass followed by a short one still is.

### Mode switching

The stream command supports seamless switching between position mode and GTID mode. If a saved checkpoint exists in `stream_state`, the saved mode is used regardless of which `--start-*` flags are passed on the command line. This makes restarts idempotent — you can always pass the same flags without worrying about overriding the saved state.

To explicitly switch modes (e.g. from position to GTID after enabling GTIDs on the source), use the `--reset` flag:

```sh
# Switch from position mode to GTID mode
bintrail stream \
  --index-dsn  "..." \
  --source-dsn "..." \
  --server-id  99999 \
  --start-gtid "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5000" \
  --reset
```

`--reset` discards the saved checkpoint in `stream_state` and replaces it once the new start position is resolved, forcing the command to use the `--start-file`/`--start-gtid` flags from the command line. Without `--reset`, the saved checkpoint always takes precedence.

**`--reset` skips history permanently.** Every event between the discarded checkpoint and the new start position is never indexed. A reset that lands anywhere other than the discarded checkpoint's exact coordinates — including an *earlier* position (direction is not inferred) — is durably recorded as a continuity loss (`gap_lost_at` / `gap_lost_detail` in `stream_state`): `bintrail status` shows the `EVENTS PERMANENTLY LOST` banner and `status --fail-on-gap` exits non-zero, exactly as after an unfillable-gap auto-advance. Such a reset also replaces any earlier loss record in `gap_lost_at` / `gap_lost_detail`, acknowledged or not, with its own: the time and the detail are the reset's, and an acknowledgement of the earlier loss is withdrawn, so the alarm is raised again. The earlier loss keeps its own row in `capture_losses`, so windows that overlap it are still refused. A reset that lands on the same coordinates it discarded records nothing and leaves any prior loss record untouched — note the check is coordinates-only: after a source rebuild (`RESET MASTER` + restore) the same coordinates can name a different history. One cross-mode refinement: a reset that discards a **position**-mode checkpoint and restarts in **auto-discovered GTID mode** (a MySQL source with `gtid_mode=ON`, or any MariaDB source, and no start flags were given) compares the discarded checkpoint against the source's *current* binlog coordinates — equal means nothing was skipped and no loss is recorded; unequal, or the source unreadable, records the loss conservatively.

**When to use `--reset`:**
- Switching from position mode to GTID mode (or vice versa)
- Forcing a restart from a known position after a disaster recovery
- Skipping ahead past corrupted binlog events

---

## Binlog Gap Detection

When a stream is restarted after downtime, MySQL may have continued generating binlog events that DBTrail did not capture. On every restart from a saved checkpoint, DBTrail automatically detects whether a gap exists and handles it:

### How it works

**Position mode** (`--start-file`/`--start-pos`):
1. Queries `SHOW BINARY LOGS` on the source MySQL.
2. If the checkpoint file still exists in the list, the gap is **fillable** — DBTrail resumes from the checkpoint and replays all missed events before switching to live tailing. First it checks that the file under that name is the file the checkpoint was read from (see [When the binary log numbering starts over, in position mode](#when-the-binary-log-numbering-starts-over-in-position-mode)).
3. If the checkpoint file has been purged, the gap is **unfillable** — DBTrail logs a warning and auto-advances to the earliest available binlog file.

**GTID mode** (`--start-gtid`):
1. Queries `@@gtid_purged` and `@@gtid_executed` from the source MySQL.
2. If the checkpoint GTID set does not intersect with the purged set, the gap is **fillable** — MySQL still has all required binlog events.
3. If the checkpoint includes purged GTIDs, the gap is **unfillable** — DBTrail logs a warning and advances past the purged GTID set.

### What happens during an unfillable gap

When binlogs have been purged and the gap cannot be filled:

1. A warning is logged with details about what was lost:
   ```
   WARN binlog gap detected but CANNOT be filled: required file mysql-bin.000038 has been purged;
   earliest available binlog is mysql-bin.000050; events between these positions are permanently lost
   ```
2. The checkpoint is **immediately updated** to the new (advanced) position. This prevents a crash loop if the stream fails during startup — the next restart will not hit the same purged-binlog error.
3. The stream resumes from the earliest available position.
4. **The loss is recorded durably** — it is not just a log line that scrolls away. The gap is stamped in `stream_state` (`gap_lost_at` / `gap_lost_detail`), so `bintrail status` reports `Continuity: ⚠ GAP LOST` and a loud `=== ⚠ EVENTS PERMANENTLY LOST ===` banner from then on (and `stream.continuity.status: "gap_lost"` under `--format json`), even after the capture process has exited. The index up to the gap stays valid for recovery; resuming capture cleanly requires a re-baseline. To alert on this in CI/cron, run `bintrail status --fail-on-gap` (exits non-zero, fails closed). See [Rotation & Status](rotation-and-status.md#stream-continuity-no-data-lost). Nothing erases the record. Stopping the server in the web interface acknowledges it (`gap_acked_at`), which silences the alarm. A snapshot update or a reconstruction whose window spans the gap is still refused, before and after the acknowledgement; a full snapshot taken after the gap is not affected, so updates from it run. `bintrail status` reports the acknowledged gap as `gap_acknowledged`, not `ok`, while the changes the index still holds reach it (see [Rotation & Status](rotation-and-status.md#stream-continuity-no-data-lost)).

#### Known and accepted: duplicate rows after a GTID-mode auto-advance

An unfillable-gap auto-advance in **GTID mode** is the one case where the
resume-time dedup described under [Checkpointing and `stream_state`](#checkpointing-and-stream_state)
is deliberately **skipped**. The stream logs it explicitly:

```
WARN skipping dedup-on-resume after GTID gap auto-advance; re-received events in this
window may be duplicated — this is a known, accepted trade-off (deleting on the
pre-advance coordinates would destroy already-captured rows below the purge floor)
```

If any events in the advanced-over window had already been indexed before the
crash, MySQL may re-send some of them and they will be inserted a second time
under new `event_id`s. Recovery SQL generated across such a window can therefore
replay the same row change twice. Because fresh streams on a `gtid_mode=ON`
source now select GTID mode automatically, this window applies to default
(no-flags) deployments too — not only to operators who passed `--start-gtid`.

**Why it is not closed.** The dedup deletes everything at or beyond the position
the stream will actually replay from. After an auto-advance, that new start
point is expressed as a *GTID set* — the purge floor — and there is no
equivalent `(binlog_file, position)` cut for it. Deleting on the stale
checkpoint's coordinates instead would destroy rows the source has already
purged and can never re-send: the only surviving copy. The trade-off is
deliberately asymmetric — a duplicate is visible and repairable, a deleted
pre-floor row is gone for good. Position mode has no such problem: its advance
*does* produce a new `(file, pos)`, so the delete is keyed on the advanced
position and the dedup still runs.

**What to do about it.** An auto-advance is already a permanent-data-loss event
that is stamped durably in `stream_state` and surfaced by `bintrail status`
(above) — a re-baseline is the documented way back to a clean index, and that
also clears the duplicate window. Running with `--no-gap-fill` prevents the
situation from arising at all, at the cost of refusing to start.

#### Known limitation: tagged GTIDs (MySQL 8.3 and later)

MySQL 8.3 added tagged GTIDs: a session can run
`SET gtid_next = 'AUTOMATIC:<tag>'` and its transactions get a GTID of the form
`server-uuid:<tag>:N`. Capture does not track these transactions. It reads their
rows, but it never adds their GTIDs to the accumulated `gtid_set` it saves in
`stream_state`. What follows from that:

- **Rows can be indexed twice.** On a reconnect or a restart, capture asks the
  source for every transaction not in the saved set. The tagged ones are never
  in it, so the source sends them again and their rows are inserted a second
  time. Recovery SQL generated over those rows can replay the same change twice.
- **A purged tagged binlog reads as lost data.** Once the source purges a binlog
  that held tagged transactions, the gap check on the next start finds tagged
  GTIDs in `@@gtid_purged` that the checkpoint does not cover, and reports an
  unfillable gap (`EVENTS PERMANENTLY LOST`) even though those rows were
  captured.
- **The web interface cannot say capture is up to date.** A source that has
  written tagged GTIDs always holds transactions the saved set does not, so the
  capture state shows as unknown instead of up to date.

Untagged GTIDs, MariaDB GTIDs and position mode are not affected. Tagged GTIDs
only appear when an application or operator sets a tag on purpose; if yours
does, capture that source in position mode (`--start-file`/`--start-pos`, or
`--reset` to move an existing capture, see [Mode switching](#mode-switching)).

#### When the source's GTID numbering starts over (`RESET MASTER`)
`RESET BINARY LOGS AND GTIDS` (MySQL 8.2+), `RESET MASTER`, a restore from an
older backup or a rebuilt server start the source's GTID numbering over. The
saved GTID set then no longer describes what capture has read: the numbers in it
now name other transactions. On every GTID-mode restart, capture checks that the
source's GTID history still continues the checkpoint, before anything is deleted
or replayed:

- **MySQL** (the check runs only when the source has `gtid_mode=ON`). The source
  went backwards when the saved set holds GTIDs of the source's own
  `server_uuid` that its `gtid_executed` no longer contains; when the checkpoint
  lies past the end of the source's binary log (a file numbered after its newest
  one, or past that file's size) while the source keeps no other server's
  history; or when the source shares no GTID history with the checkpoint at all
  (a server rebuilt with a new `server_uuid`). Capture then keeps every event
  already indexed, records a capture loss (`gap_lost_at` / `gap_lost_detail`,
  the same `EVENTS PERMANENTLY LOST` signal as an unfillable gap) that says what
  happened, and restarts from the start of the source's binary log, so the new
  numbering's transactions are all captured. With `--no-gap-fill` it refuses
  instead. A source that lost the end of its binary log in a crash
  (`sync_binlog != 1`) looks the same from SQL as one that was reset, so it is
  handled the same way: the transactions still in its binary log that capture
  had already read are indexed again (duplicates), never skipped.
- **MariaDB.** The same check uses the source's `server_id` and
  `@@gtid_binlog_state`. Capture refuses to start, deletes nothing, and the
  error says how to resume: restart once with
  `--reset --start-file <the source's oldest binary log> --start-pos 4`, which
  captures the new numbering from its first transaction (in position mode) and
  records the jump as a capture loss. To return to GTID mode later, stop
  capture cleanly first (a graceful stop writes a final checkpoint; the switch
  of mode skips the resume cleanup, which only runs when the mode stays the
  same, so rows indexed after the last checkpoint would be indexed again),
  read its checkpoint (the `Position` line of `bintrail
  status`), and restart once with `--start-gtid` set to what
  `SELECT BINLOG_GTID_POS('<file>', <position>)` returns on the source. Not the
  source's current `@@gtid_binlog_pos`: that skips what the source wrote since
  the checkpoint.

The binary-log comparison only runs between a checkpoint and the server it was
read from. Every checkpoint records the source's identity (`source_identity`
in `stream_state`: `@@server_uuid` on MySQL, `server_id:<n>` on MariaDB), and
binlog file numbers of two servers say nothing about each other: when capture
moves to another server behind the same address (a replica to its primary),
the files are not compared. A checkpoint written before this column existed is
not compared either.

A source that is only **behind** is never reported: a lagging replica is
missing other servers' transactions, never its own, and only its own can prove
it went backwards. Cases this check cannot see:

- Once the new numbering has passed the old one, only the binary log can tell,
  and only while the source's newest file sorts before the checkpoint's file
  (or is that file, shorter than the checkpoint's offset). A source that has
  rotated back up to or past the checkpoint's file number by then is not seen.
  Position mode tells that file apart by its identity (next section).
- A source rebuilt with a new `server_uuid` from a backup that still shares
  part of the old history looks like a lagging replica.
- Group Replication / InnoDB Cluster: transactions carry the group's UUID, not
  the member's `server_uuid`, so only the "no shared history" case applies.
- MariaDB Galera (`wsrep_on=ON`): nodes can share `server_id` and GTIDs while
  each numbers its own binlog files, so a Galera node records no identity and
  its files are never compared.
- The identity is read once, when capture starts, while the replication client
  reconnects by itself during a run. A failover to B and back to A behind one
  address within a single run can file B's positions under A's identity; the
  restart on A then reads them as a numbering that started over: a false
  capture-loss stamp and duplicates from A's oldest binlog, nothing deleted.
- When the checkpoint was written against another server, or by an older
  build that did not record the source's identity, there is no binary-log
  comparison.

When the comparison applies and `SHOW BINARY LOGS` fails, capture does not
start (retry); it never decides without the list. That makes `REPLICATION
CLIENT` (MariaDB: `BINLOG MONITOR`) required for every GTID-mode restart, as
the privilege table above lists; without it the error names the grant.

The restart reads the source's binary log from its oldest file, which after a
reset holds only GTID transactions. A source that was not reset but lost the
end of its binary log, and still keeps files from before `gtid_mode=ON`, refuses
that restart (`Cannot replicate anonymous transaction when AUTO_POSITION = 1`)
on every start; `--reset` resumes from its current position.

A running capture normally meets the reset long before either: the source ends
the binlog dump when its binary log is reset (`could not find next log`), and
the restart that follows sees the source went backwards.

#### When the binary log numbering starts over, in position mode
A position-mode checkpoint is a binlog file name and an offset. `RESET BINARY
LOGS AND GTIDS` / `RESET MASTER` start the numbering over, and the new
numbering reuses every name. When the checkpoint's file is gone on restart, or
shorter than the checkpoint, capture moves to the source's oldest file, keeps
every indexed event and records a capture loss. When the new numbering has
already grown back to the checkpoint's file name and past its offset, the
names and sizes look exactly like the checkpoint's own file. Capture used to
resume there: it deleted the events indexed after the last checkpoint (the
source never sends them again) and read the new file from the middle of an
event (`ERROR 1236 ... log event entry exceeded max_allowed_packet`).

Each checkpoint therefore also records the identity of its binlog file
(`binlog_file_identity` in `stream_state`, added on startup): the time the
server created the file and the `server_id` that wrote it, both from the
file's first event (the format description event). The server writes that
time once, when it creates the file, and sends it unchanged on every read; a
reset gives the file under the same name a new one (checked on MySQL 8.0 and
8.4, MariaDB 10.11 and 11.4). On a position-mode restart whose checkpoint
recorded it and whose file is still listed, capture opens a short binlog dump
of that file, with the capture's own connection settings and `server_id`,
reads its first event and compares:

- **Same identity:** the restart resumes from the checkpoint as before, and
  prints `Source: binlog file <name> has the identity the checkpoint recorded
  (fde:<time>:<server_id> ...)`. That says the file was created at the same
  second by the same `server_id`, not that its content is the same.
  The "cannot verify the source was not rebuilt" warning is not printed.
- **Different identity:** the restart deletes nothing, records a capture loss
  that names both identities, and restarts from the start of the source's
  oldest binary log, so every change of the new numbering is captured. With
  `--no-gap-fill` it refuses instead.
- **The dump fails:** capture does not start, and changes nothing; the check
  runs again on the next start. The dial and each read are bounded by
  `--gap-timeout`. If it keeps failing, `--reset` resumes from the source's
  current position and records the skipped range as a capture loss.

If the source serves another file under a name the running stream already
read (its numbering started over under a reconnect), the stream logs a warning
and keeps the first identity for that name, so a restart while the checkpoint
still names that file sees the difference instead of verifying the new file.

The dump needs only `REPLICATION SLAVE`, which capture already has. `SHOW
BINLOG EVENTS` does not show the time, so it cannot replace the dump.

The checkpoint also records the source's identity (`source_identity`, see the
GTID section above). It decides only when the file's identity cannot: a
server whose `server_id` changed, or a clone with a new `server_uuid`, still
serves the same files, and reading them as another server's would read its
whole binary log again. When the checkpoint recorded no file identity and was
written against another server, capture restarts from that server's oldest
binary log, keeps every indexed event and records a capture loss; changes the
two servers' binary logs share are indexed again (duplicates). When the
checkpoint's file is gone and the checkpoint was written against another
server, the advance to the oldest file deletes nothing either.

Cases this check cannot see, and what the restart says about them:

- A checkpoint written before this version has no file identity, so the first
  restart after the upgrade runs as before, with the "cannot verify" warning.
  So does the start checkpoint of a first run, or one written by a gap advance
  or `--reset`, until the stream
  reads its file and writes the next checkpoint (within one checkpoint
  interval).
- A numbering that starts over under a running stream (a reconnect after a
  reset) is caught at the next restart only while the checkpoint still names a
  file the stream had already read under the old numbering. Once the stream
  moves on to a name it never read before, that file's identity belongs to the
  new numbering, the restart verifies it, and the warning logged when the
  stream met the reused name is the only record of the break.
- A self-hosted source rolled back to a VM or disk snapshot: its binary logs
  and its identity roll back together, so the checkpoint's file comes back with
  the same creation time and `server_id`. Once it grows past the checkpoint,
  the identity matches and the ordinary cleanup deletes the indexed rows of the
  discarded timeline at or after the checkpoint.
- The time has one-second resolution: a reset that regrows a file of the same
  name within the second the old one was created is not seen.
- A new numbering that grew past the checkpoint's file name and whose files up
  to that name were purged before the restart: the checkpoint's file is gone,
  so its identity cannot be read, and the oldest surviving file sorts above
  the checkpoint exactly as after an ordinary purge. The restart still deletes
  the indexed rows at or after that file, which is right after an ordinary
  purge and wrong after a reset. It says so before deleting
  (`Cleanup: the checkpoint <file>:<pos> was purged; removing rows ...`).
- A checkpoint with no dedup floor (written before 0.83.0 and never rewritten):
  the cleanup compares binlog positions only, so on an index that holds rows
  of an older numbering it also deletes those in files that sort at or after
  the checkpoint. The restart says so (`Cleanup: the checkpoint has no dedup
  floor ...`), in both modes. Once that run indexes a change, its checkpoints
  carry a floor.
- After an index write deadline (`--write-timeout`), the timed-out batch can
  still commit on the index server after the restart read the highest
  `event_id` for the fresh dedup floor a renumbering takes. Those rows carry
  the old numbering's positions above that floor; if the new run stops before
  its first checkpoint, the next cleanup can delete them. A restart that takes
  that floor logs a warning naming this.

### The `--no-gap-fill` flag

By default, DBTrail auto-advances past unfillable gaps. If you want the stream to **refuse to start** when a gap is detected (so you can investigate and decide how to proceed), use:

```sh
bintrail stream --no-gap-fill --index-dsn "..." --source-dsn "..." --server-id 99999
```

With `--no-gap-fill`, the stream exits with an error if an **unfillable** gap is detected (i.e., required binlogs have been purged). Fillable gaps are always replayed automatically since no data is lost. This flag is useful for self-hosted deployments where data loss must be explicitly acknowledged.

### The `--gap-timeout` flag

Gap-detection queries (`SHOW BINARY LOGS`, `@@gtid_purged`, `@@gtid_executed`) run with a 30-second default timeout. On managed MySQL with **many** binlog files, `SHOW BINARY LOGS` can take longer than this — for example, an Amazon RDS `db.t4g.micro` with 24h retention and high write throughput can accumulate ~300 binlog files and take >10 seconds to enumerate them. If you see:

```
gap detection failed: SHOW BINARY LOGS: context deadline exceeded
(use --reset to skip gap detection and start from a new position)
```

raise the timeout (it only applies to the one-shot startup query, so a higher ceiling has no ongoing cost):

```sh
bintrail stream --gap-timeout 60 --index-dsn "..." --source-dsn "..." --server-id 99999
```

Reducing binlog retention is also a valid mitigation, but loses the ability to fill larger gaps.

### The `--write-timeout` flag

Every write to the index has a deadline, 3 minutes by default. When the batch INSERT does not finish in time, capture stops with an error that starts with:

```
batch INSERT of 1000 events exceeded the 3m0s write deadline
```

This is the index being slow or a stalled network link, not the index refusing the write. Raise the deadline when a healthy write runs long, for example large batches over a slow link:

```sh
bintrail stream --write-timeout 10m --index-dsn "..." --source-dsn "..." --server-id 99999
```

Lowering `--batch-size` makes each write smaller and is the other way out.

**What happens next depends on which command is capturing.**

| Command | On a write deadline |
|---|---|
| `bintrail stream` | Exits with a non-zero status. Nothing in the process starts it again. |
| `bintrail-console watch` | Restarts capture by itself: waits 15 seconds, doubling up to 5 minutes, and stops trying after 6 hours of continuous failures. |

So run `bintrail stream` under something that restarts it, such as systemd with `Restart=always` or a container restart policy. Without one, a single slow write ends capture until someone starts it by hand.

A restart is safe. The stream resumes from its last checkpoint and removes the rows written after that checkpoint before it captures them again, so a batch that timed out on the client but still committed on the server does not leave duplicates. Do not re-run a timed-out INSERT by hand for the same reason: it may already be in the index.

One thing to know when alerting on `bintrail-console watch`: it keeps running through a write deadline, so an alert on the process being down does not fire. Alert on `time() - bintrail_stream_last_flush_timestamp_seconds` instead.

### RDS: stream from the primary, not a read-replica

**Important for AWS RDS users:** `bintrail stream` connects as a binlog client and registers itself as a replication slave (`COM_REGISTER_SLAVE`). RDS read-replicas are `read_only=1` by default and reject the registration with:

```
ERROR 1290 (HY000): The MySQL server is running with the --read-only option so it cannot execute this statement
```

Always point `--source-dsn` at the **primary** RDS instance, not a read-replica. If your application reads through a read-replica to spare the primary, DBTrail still needs to stream from the primary — the binlog activity it adds is comparable to a single managed read-replica connection.

### RDS: backup retention enables binlog

**Important for AWS RDS users:** RDS for MySQL only enables binary logging when `backup-retention-period >= 1`. Even with a custom parameter group setting `binlog_format=ROW` and `binlog_row_image=FULL`, `@@log_bin` stays `0` if backup retention is `0`, and `bintrail stream` / `bintrail index` will fail with:

```
ERROR 1381 (HY000): You are not using binary logging
```

`SHOW VARIABLES` happily reports the custom parameter-group values, which makes this easy to miss. Enable binlog by raising backup retention to at least 1 day:

```sh
aws rds modify-db-instance \
  --db-instance-identifier <id> \
  --backup-retention-period 1 \
  --apply-immediately
```

The modification reaches the instance in ~2 minutes. After that, `SELECT @@log_bin` reports `1` but `SHOW BINARY LOGS` may still return an empty set until RDS completes its first automated snapshot (another ~30s–1min). Wait for `SHOW BINARY LOGS` to return at least one row before launching `bintrail stream` — until then auto-discovery returns no row and the streamer exits with `auto-discover binlog position: ...`. Set `binlog retention hours` (see below) so RDS keeps binlogs long enough for DBTrail to index them before purge:

```sql
CALL mysql.rds_set_configuration('binlog retention hours', 48);
```

### Binlog retention requirement

**Important:** Configure your MySQL server's binlog retention to be **at least 2 days**. This gives DBTrail enough time to fill gaps after planned maintenance, restarts, or brief outages. With very short retention (seconds or minutes), binlogs may be purged before DBTrail has a chance to replay them, resulting in permanent data loss.

For MySQL 8.0+:
```sql
SET PERSIST binlog_expire_logs_seconds = 172800;  -- 2 days minimum
```

For MySQL 5.7:
```sql
SET GLOBAL expire_logs_days = 2;  -- 2 days minimum
```

For managed MySQL services (RDS, Aurora, Cloud SQL), check your provider's documentation for binlog retention settings. Amazon RDS defaults to `NULL` (no retention), which means binlogs are purged as soon as they are no longer needed for replication — you **must** set a retention period:

```sql
-- Amazon RDS
CALL mysql.rds_set_configuration('binlog retention hours', 48);
```

RDS caps `binlog retention hours` at **720 (30 days)**. Values above the ceiling are rejected with `ERROR 1644 (45000)`. Longer historical reach is the DBTrail index's job (and `bintrail baseline` for replay anchors before the index window) — not RDS's binlog buffer.

### TLS/SSL for managed MySQL (RDS, Aurora, Cloud SQL)

Managed MySQL services often require TLS. `--ssl-mode` controls the security of **both** connections the streaming daemon opens — the source replication stream **and** the index write connection, which carries full before/after row images (PII) plus the index credentials:

| Mode | Behavior |
|------|----------|
| `disabled` | No TLS |
| `preferred` (default) | Attempt TLS (no certificate verification), fall back to unencrypted if unavailable |
| `required` | TLS mandatory (no certificate verification), fail if unavailable |
| `verify-ca` | Validate server certificate against CA (no hostname check) |
| `verify-identity` | Full verification (certificate + hostname) |

> **Scope.** `--ssl-mode` covers the streaming daemon (`stream`, `up`, `bintrail-console watch`) only. `required`/`verify-*` make TLS mandatory on both connections, so a server with TLS disabled fails fast with an actionable error rather than silently sending data in cleartext. The offline read commands (`query`, `recover`, `reconstruct`, `verify`, `shim`) have no `--ssl-mode` flag — encrypt their index connection with a DSN parameter instead (`...?tls=true`, or `?tls=skip-verify` for self-signed dev certs). An explicit `tls=` in a DSN takes precedence over `--ssl-mode` for the connections that honor it (the index write + source helper); the source **binlog replication stream** always uses `--ssl-mode` and ignores a `tls=` set on the source DSN.

**Amazon RDS example** (download the [RDS CA bundle](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html) first):

```bash
bintrail stream \
  --index-dsn  "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --source-dsn "bintrail_repl:a-strong-password@tcp(mydb.abc123.us-east-1.rds.amazonaws.com:3306)/" \
  --server-id  99999 \
  --start-gtid "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-50000" \
  --ssl-mode   verify-ca \
  --ssl-ca     /path/to/rds-combined-ca-bundle.pem \
  --metrics-addr :9090
```

For **mutual TLS** (client certificate authentication), add `--ssl-cert` and `--ssl-key` to any stream command above:

```bash
bintrail stream \
  --index-dsn  "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --source-dsn "bintrail_repl:a-strong-password@tcp(source-db:3306)/" \
  --server-id  99999 \
  --ssl-mode   verify-identity \
  --ssl-ca     /path/to/ca.pem \
  --ssl-cert   /path/to/client-cert.pem \
  --ssl-key    /path/to/client-key.pem
```

---

## Graceful Shutdown

When you send `SIGINT` or `SIGTERM` (or press Ctrl-C), the rows of every complete transaction are written before exit — no events are lost. A transaction still being read when the signal arrives is not written, so it never shows up half done; the next start reads it again from the checkpoint.

---

## Prometheus Metrics

When `--metrics-addr :9090` is set, a Prometheus HTTP endpoint starts at `/metrics`. The stream loop updates these metrics on every event and batch flush:

| Metric | Type | Description |
|--------|------|-------------|
| `bintrail_stream_events_received_total` | Counter | Row events received from the replication stream |
| `bintrail_stream_events_indexed_total` | Counter | Events successfully written to `binlog_events` |
| `bintrail_stream_batch_flushes_total` | Counter | Number of batch INSERT statements, including ones inside an index transaction a stop later rolled back |
| `bintrail_stream_checkpoint_saves_total` | Counter | Successful checkpoint writes |
| `bintrail_stream_transaction_splits_total` | Counter | Times a source transaction past the row or time cap was made visible in parts (see [What a reader sees](#checkpointing-and-stream_state)) |
| `bintrail_stream_last_event_timestamp_seconds` | Gauge | Unix timestamp of the last received event |
| `bintrail_stream_replication_lag_seconds` | Gauge | `now() - last_event_timestamp` in seconds — **receive-time**, set before batching |
| `bintrail_stream_index_commit_latency_seconds` | Histogram | Seconds from replication read to the event being **queryable** (per event) |
| `bintrail_stream_availability_lag_seconds` | Gauge | Approximate seconds from source commit to queryable — the effective RPO |
| `bintrail_stream_last_flush_timestamp_seconds` | Gauge | Unix timestamp of the last batch committed to the index |
| `bintrail_stream_errors_total{source,type}` | Counter | Errors by type: `batch_flush`, `checkpoint`, `gtid_update` |
| `bintrail_stream_batch_size` | Histogram | Distribution of events per batch flush |

Every metric in the table above carries a `source` label so concurrent streams
in one process stay distinguishable (the top-level
`bintrail_statement_dml_dropped_total` and
`bintrail_unhandled_rows_dropped_total` counters are the exception — see
[observability.md](observability.md#capture-loss-bintrail_statement_dml_dropped_total)). For a standalone `bintrail stream` it is the server's resolved
`bintrail_id` (`default` if unresolved); under `bintrail-console watch` it is the
monitored entry's ID, and the **daemon** serves one `/metrics` endpoint covering
all supervised streams (per-stream endpoints would fight over the bind).

`replication_lag_seconds` tells you how far behind the stream is relative to
real time. If it grows steadily, the index database can't keep up with the
write rate. With multiple sources, alert per label:
`bintrail_stream_replication_lag_seconds{source="<entry-id>"}`.

**It is not a recoverability signal.** It is set when an event comes *off* the
stream, before batching, so an event can sit in an unflushed batch — up to a
full batch or a checkpoint interval — while this gauge reads "caught up",
though the event is not yet queryable and not yet recoverable. Its semantics
are unchanged on purpose, so existing dashboards keep meaning what they meant.

For recovery readiness use the commit-side metrics, published only after a
batch is durably in the index:

- `index_commit_latency_seconds` — read→queryable, per event. Both ends are
  this process's own clock, so it is skew-free and sub-second: **the one to
  alert on.**
- `availability_lag_seconds` — source commit→queryable, the effective RPO.
  Approximate: it crosses the source's clock and ours, the source timestamp has
  one-second resolution, and negatives are clamped to 0. Reported as the batch
  maximum, since the oldest change defines the recovery point.
- `last_flush_timestamp_seconds` — alert on `time() - <metric>`. Every gauge
  above freezes under idle traffic, so a dead stream looks identical to a
  healthy one; dividing on the flush timestamp is what distinguishes them.

See [observability.md](observability.md) for the alert rules, and
`bintrail status --fail-on-lag` for the offline (metrics-free) equivalent.

The metrics HTTP server shuts down gracefully (5-second timeout) on command exit.

---

## `bintrail index` vs `bintrail stream`: When to Use Which

| | `bintrail index` | `bintrail stream` |
|---|---|---|
| **Access requirement** | Filesystem access to binlog files | TCP access + replication user |
| **Use case** | Self-managed MySQL, one-time backfill | Managed MySQL (RDS, Aurora, Cloud SQL), continuous |
| **Execution model** | One-shot — processes files and exits | Long-running daemon |
| **Parallelism** | Processes multiple files sequentially | Processes one event at a time |
| **Checkpointing** | Per-file in `index_state` | Periodic timed, in `stream_state` |
| **Start from** | Specific files or `--all` | `--start-file`, `--start-gtid`, or saved checkpoint |
| **Suitable for systemd** | `Type=oneshot` | `Type=simple`, `Restart=always` |

For managed MySQL, `stream` is the only option. For self-managed MySQL, both work — `index` is simpler for batch backfill, `stream` is better for continuous real-time indexing.

## Usage telemetry

`stream` reports metadata-only usage statistics in official release builds: at
most one "still running" beacon per UTC day, plus the command's own outcome.
Never your rows, schemas, table names, hostnames, DSNs, or binlog positions.

It never runs on the replication path — events are appended to a local file and
delivered by a background goroutine — so it cannot introduce replication lag.

The daemon logs one line at startup when reporting is on. Disable it for a host
or a fleet with either of:

```sh
BINTRAIL_TELEMETRY=off
DO_NOT_TRACK=1
```

Full details, including every field and the tests that enforce them:
[TELEMETRY.md](./TELEMETRY.md).
