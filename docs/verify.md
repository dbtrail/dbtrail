# Verifying a recovery (`bintrail verify`)

`bintrail verify` checks that reconstructing a table — merging a baseline
snapshot with the indexed binlog deltas on top of it — reproduces the same
row content as a reference read from your database (a baseline taken from a
dump, or the live source) at the specific anchor points being compared: see
[Baseline-anchored](#baseline-anchored-default-drift-free). It answers a narrower
question than "would my recoveries work": *at these anchor points, for the
tables and columns compared, does the full-table reconstruction/`_snapshot`
merge agree with the reference?*

It is read-only and never writes to your source or your index.

## What a MATCH does and does not prove

- **The comparison is a 64-bit, additive, non-cryptographic multiset
  fingerprint** over each table's rows — not a cryptographic hash. An
  accidental collision (two different row sets producing the same digest) has
  roughly a 2⁻⁶⁴ chance, and the digest is trivially forgeable by anyone able
  to write rows to the table being compared. A MATCH against a reference read
  from your database is strong evidence the capture-and-reconstruct pipeline
  works; it is not tamper-evident or
  forensic-grade proof.
- **The default (content) check does not exercise the `recover` path.** With
  `--check content` — the default — `verify` reconstructs full-table state from
  the *latest* event per PK (`row_after`, `LimitPerPK=1`). `recover`'s reversal
  SQL additionally depends on `row_before` images, DELETE row images, and
  intermediate events later superseded by a newer event on the same PK — none
  of which a table-content match touches. A corrupt `row_before`, a corrupt
  DELETE image, or a corrupt superseded intermediate event can all pass a
  content check cleanly while still producing a wrong `recover` reversal from
  that same data.

  **`--check recover` closes exactly that hole** — see
  [Recover-input](#recover-input---check-recover) below. It is a *separate
  run*: a clean `--check content` still proves nothing about `recover`'s
  inputs, and a clean `--check recover` proves nothing about full-table
  content. Run both to cover both.
- **`--check recover` proves internal consistency, not external truth.** It
  asserts the stored images agree *with each other* along each primary key's
  chain. It has no independent ground truth, so a chain that was captured
  self-consistently but wrongly (e.g. every image for a row derived from the
  same bad source read) still passes. It also cannot prove the reversal SQL
  *applies* to today's schema — a column dropped after capture makes `recover`
  refuse at generation time, which is a schema-drift concern, not an image one.
- **It does not exercise point-in-time reconstruction to an arbitrary instant
  between two anchors.** Baseline-anchored mode compares two baseline anchors
  (or a baseline vs. the live source at scan time); there is no independent
  ground truth for an arbitrary `--at`/`AS OF` instant in between, so nothing
  checks one.
- **It does not cover the restored *schema*.** `CREATE TABLE` definitions,
  indexes, `AUTO_INCREMENT` state, triggers, and collations are outside the
  row-content digest.
- **In default (baseline-anchored) mode, a table with no baseline yet is out
  of scope** — the same tables `reconstruct` also cannot materialize.
  `verify` reports these `inconclusive`, never as proof of correctness.
- **Live-source mode needs an exact snapshot position to run on a table
  with writes.** The reconstruction is cut at the position the live read was
  taken at, so writes committed during the check are left out of both sides.
  That position is exact on Percona Server, MariaDB and PostgreSQL (when the
  source role has the `REPLICATION` attribute), and on MySQL with GTIDs on
  only with `--pause-writes`, which briefly pauses writes to each checked
  table on the source; see [Live-source](#live-source). Everywhere else
  (MySQL by default, MySQL with `gtid_mode=OFF`, a source account without the
  grants, a PostgreSQL role without `REPLICATION`) the rule is unchanged: **no
  writes to the table while it is read**, or a write shows as a MISMATCH even
  though the reconstruction is correct. The result says when that rule
  applies.

## The modes

`--check` selects **what** is verified; within the default `--check content`,
passing or omitting `--source-dsn` selects **what it is compared against**.

| | Reads | Answers |
|---|---|---|
| `--check content` (default), no `--source-dsn` | two baselines + index | does the reconstruction match the table's last read of the database? |
| `--check content` + `--source-dsn` | baseline + index + live source | does the reconstruction match the live table? |
| `--check recover` | index only | are the before/after images `recover` consumes internally consistent? |

### Baseline-anchored (default, drift-free)

Omit `--source-dsn`. For each table, `verify` takes the **last baseline that
read it from your database** (a dump: `bintrail baseline`, or a scheduled run
that took a full backup) and the baseline just before that one. It reconstructs
the older one *forward*, applying indexed binlog events up to the read's exact
binlog anchor, and fingerprints the result against what the database held at
that read.

Both sides are at-rest data (Parquet snapshots), so this mode reads **no live
source** and has **no production impact**. Run it any time after a baseline — for
example right after `bintrail baseline`, or on a schedule (cron/CI). Because
neither side is the live table, it can't be fooled by drift that happened on the
source after capture.

**Why the last read and not the two newest baselines.** A baseline that a
refresh built from the recorded changes never read the database, so it is not an
independent reference. The read is. The check replays the recorded changes onto
the older baseline, from that baseline's own starting point (where its chain
started, when a refresh kept the table's changes beside its file), up to the read's
anchor. A match therefore says the capture between the two is complete. It does
not open the change files a refresh keeps beside a table (table deltas), and it
covers the chain up to the last read, not the refreshes after it. A schedule
with a full backup every so often (for example every 7 days) gives this check a
new read to test each time. The JSON report names the read each table was
compared against (`compared_to`). That read is the last one the newest baseline
was built from: normally the last full backup, but not a full backup that a
later refresh could not build on (one still being written when the refresh
started, or unreadable at the time).

A `mismatch` on a table with a foreign key that cascades into it (`ON DELETE` or
`ON UPDATE` with `CASCADE`, `SET NULL` or `SET DEFAULT`) names that key as the
likely cause: MariaDB and MySQL before 9.6 apply those changes to the child
rows without writing them to the binary log, so a baseline built from the
recorded changes keeps rows the database already removed. The database is not
affected, and the next full backup brings the baseline back in line.

A table is reported `inconclusive` instead of compared when:

- the baseline that last read it is no longer kept (with both `--baseline-dir`
  and `--baseline-s3` given, and in the console when the server has both, a
  baseline the directory no longer keeps is read from S3 for the check, so
  this means it is in neither place);
- its last read is the oldest baseline that holds it, so there is nothing before
  it to compare with;
- when the database was last read for it is not on record (a baseline that a
  refresh built before DBTrail recorded that);
- a TRUNCATE, DROP or RENAME of the table ran between the two baselines: it
  records no row changes to replay, so the older baseline cannot be carried
  forward to the read. The reason names the statement and when it ran.

**When a snapshot was read with no locks.** A snapshot records how the
database was locked when it was read (see
[dump-and-baseline.md](dump-and-baseline.md)). `verify` reads that record on
both snapshots of a comparison, and it changes what a difference means:

| The two snapshots | A difference is reported as |
|---|---|
| both `consistent` | `mismatch` |
| one is `torn` (read with `no-lock`) | `inconclusive`, and the reason names the snapshot |
| none is `torn`, one has no record (`unknown`) | `mismatch`, and the reason says which one has no record |

A torn snapshot copies its rows at different moments, so it can differ from
the recorded changes with nothing wrong in them. A snapshot with no record
does not get that benefit: every snapshot taken before the record existed has
none, and excusing them would hide real differences. A table that matches is a
`match` whatever the locks were. The per-table `snapshot_lock` field in the
JSON output carries the worst of the two.

A difference over a torn snapshot still fails the run: a difference was
found, and only its cause is in doubt. The table is `inconclusive` with
`inconclusive_kind: "torn-snapshot"`, it is counted in
`summary.inconclusive_differs`, and one such table makes the run's verdict
`differs` and the exit code non-zero, even when every other table matched.
The run is never called verified, and the `watch` daemon sends a warning and
does not close an open verify alert. A torn snapshot that matches is a
`match`, and every other `inconclusive` behaves as before. This holds in all
three content modes: baseline-anchored, live-source (`--source-dsn`) and
PostgreSQL. A point-in-time database read makes the table checkable
again.

The next full backup makes such a table checkable. A run where no table was
proven exits non-zero. The window between the two baselines can be days old, so
the events may come from the Parquet archives rather than the live index; with
`--no-archive`, or after rotation dropped them unarchived, the table is
`inconclusive` with the gap as the reason.

A baseline folder that cannot be read at or after the second newest baseline
refuses the whole run and names the folder, whatever `--tables` selects: fix
its permissions first. An older one affects only the tables whose check it
could change (it may hold the baseline before a table's last read, that read
itself, or an earlier baseline of a table read only once): those tables are
`inconclusive`, naming the folder, and every other table is still checked, so
the run can exit 0 on the tables that matched. Such an older folder that holds
only another schema affects no table outside it.

```sh
# All tables, baselines on local disk
bintrail verify --index-dsn "$IDX" --baseline-dir /data/baselines

# With a row-level drill-down on any mismatch
bintrail verify --index-dsn "$IDX" --baseline-dir /data/baselines --explain
```

### Live-source

Pass `--source-dsn`. For each table, `verify` reads the **live source** table
inside one consistent snapshot, reconstructs the table to that snapshot's
position, and compares the two. It reads the whole table off the live server,
so the load is a full scan of each table checked.

**Writes during the check.** The reconstruction is cut at the snapshot's own
position (a GTID set, turned into a binlog coordinate from the index), so a
table that keeps taking writes compares equal. How that position is pinned
depends on the server:

| Source | How the position is pinned | Writes during the check |
|---|---|---|
| Percona Server (`gtid_mode=ON`) | the server's own snapshot position (`Binlog_snapshot_gtid_executed`), no lock | fine |
| MariaDB | the server's own snapshot coordinate (`binlog_snapshot_file`/`_position`, through `BINLOG_GTID_POS`), no lock | fine |
| MySQL (`gtid_mode=ON`) with `--pause-writes` | `LOCK TABLES <table> READ` on a second connection while the snapshot opens: **writes to that one table on the source wait while it is held**, the time it takes to open a snapshot and read one variable; reads never wait | fine, unless steady writes keep the lock from being granted (then `inconclusive`) |
| PostgreSQL, role with `REPLICATION` (on Amazon RDS, `rds_replication`) | a temporary logical slot (built-in `pgoutput`) created for the read: the table is read at the snapshot the slot exports, and the reconstruction stops at the slot's consistent point. The slot goes away when the read has started; nothing is installed in the source | fine. Creating the slot waits for the write transactions open on the server at that moment; one still open after 10 seconds makes the table `inconclusive`, naming the oldest open transaction. Needs one free slot in `max_replication_slots` |
| MySQL by default (no `--pause-writes`), MySQL without the grants, MySQL with `gtid_mode` other than `ON` (`ON_PERMISSIVE` still commits transactions without a GTID), PostgreSQL role without `REPLICATION` (or no free slot, or no replication entry in `pg_hba.conf`) | not pinned | **none allowed**: a write while the table is read shows as a MISMATCH |

**`--pause-writes` (stock MySQL only, off by default).** Exactly who waits,
on the production source:

- **Writers of the checked table** wait while the lock is held: from the
  moment it is granted until the snapshot is open and one variable is read
  (two short statements on the source). Writers of other tables never wait.
- **Readers** never wait: a read lock lets every reader through.
- **While the lock is being asked for, nobody waits.** It queues behind
  transactions that wrote the table and are still open, but holds no new
  writer or reader back (measured on MySQL 8.0 and 8.4: a new writer and a
  new reader each went through in about 60 ms while it waited).

The other side of that last point: on a table with steady writes the lock
may not be granted. `verify` asks up to 10 times, waiting at most 1 second
each time; if it never gets it, the table is reported `inconclusive` ("the
snapshot's position could not be pinned"), never compared against a guessed
position. It needs the `LOCK TABLES` privilege (and `SELECT`) on the table.
`verify` never takes this lock unless the flag is given; the web console's
verify never takes it. Percona Server and MariaDB do not need it.

Why not `FLUSH TABLES <table> WITH READ LOCK`, which would be granted sooner
under steady writes: measured on MySQL 8.0.46 and 8.4.9, when a long `SELECT`
has the table open, that statement gives up after its lock timeout but
leaves the table waiting for a flush, and a **new reader** of the table then
waited 18 seconds, until the long `SELECT` ended, after the check was gone. A
check must not be able to freeze a production table for its readers, so
`verify` never uses it.

Why stock MySQL needs the lock: measured on MySQL 8.0 and 8.4 under concurrent
commits, a snapshot can already see transactions that `@@gtid_executed` does
not list yet, even when the set read just before and just after opening the
snapshot is the same. Reading the set around the snapshot is therefore never
taken as exact.

A running capture is a few seconds behind a table with writes, so for each
table `verify` waits up to a minute for the capture to reach the snapshot it
read (only while the capture's checkpoint is recent, so a stopped capture is
reported at once; and once one table has waited the whole minute without the
capture's saved position moving, later tables of the run do not wait again). When the result is not cut at the snapshot's position, its
detail says so and says why.

```sh
bintrail verify --source-dsn "$SRC" --index-dsn "$IDX" \
  --baseline-s3 s3://bucket/baselines --tables mydb.orders,mydb.users

# stock MySQL, a table that keeps taking writes: pause them briefly per table
bintrail verify --source-dsn "$SRC" --index-dsn "$IDX" \
  --baseline-s3 s3://bucket/baselines --tables mydb.orders --pause-writes
```

For a PostgreSQL source the same command works unchanged — pass the
`postgres://` DSN as `--source-dsn`; the index's recorded source flavor routes
the fingerprint. See [Notes per source](#notes-per-source) for how the PG
fingerprint and its coverage check differ under the hood.

### Recover-input (`--check recover`)

Pass `--check recover`. Instead of comparing table content, `verify` walks each
primary key's **event chain** in time order and asserts the images are
internally consistent — the data `bintrail recover` actually reads to build
reversal SQL:

| `recover` reverses | by reading |
|---|---|
| `DELETE` → `INSERT` | `row_before` (the deleted row) |
| `UPDATE` → reverse `UPDATE` | `row_before` (the `SET`) **and** `row_after` (the `WHERE`) |
| `INSERT` → `DELETE` | `row_after` (the `WHERE`) |

So per event it checks that every image `recover` dereferences is present, that
no unchanged-TOAST marker survived capture, and — the core assertion — that
each `UPDATE`/`DELETE` **`row_before` equals the state the previous event on
that same key left behind**. Events superseded by a newer event on the same key
are walked too; that is precisely the class `--check content` skips.

Each key's changes are walked in binary log order (commit order), not by the
time their statement started, so a row that two sessions changed at once (one
waited on the other's row lock) reads as the whole chain it is
([#2156](https://github.com/dbtrail/dbtrail/issues/2156)). When that order
cannot be established for some rows (see "Most recent" is the order of the
binary log in [query-and-recovery.md](query-and-recovery.md)), those rows are
walked by time, and a mismatch's detail ends with `order of changes unproven:
...`: the break can then be a false alarm on such a row. The window itself is
cut by statement time, so a change that started outside it and was committed
between two changes inside it is not walked, and the change after it reads as
a break.

It reads **the index only** — no baseline, no live source — so
`--baseline-dir`/`--baseline-s3` are not required, and `--source-dsn` and
`--explain` (a content-mode drill-down it could never print) are rejected.

```sh
# Walk the last 7 days of chains for every table in the schema snapshot
bintrail verify --index-dsn "$IDX" --check recover --lookback 7d

# One table, machine-readable, for a CI gate
bintrail verify --index-dsn "$IDX" --check recover \
  --tables mydb.orders --format json
```

**A window that begins mid-history is `inconclusive`, never `mismatch`.** The
first event on a key inside `--lookback` usually has no predecessor in the
window (the row already existed), so there is nothing to assert against it —
that is the normal case for any retention window, not corruption. Later events
on the same key *are* asserted, so a table is still proven as long as at least
one comparison was made; a table where *none* was reports `inconclusive`.

Three other conditions also report `inconclusive` rather than risk a false alarm:

- a **coverage gap** in the window (a chain with an interior hole cannot be
  asserted against);
- a **recorded permanent loss** inside the window — `bintrail status` shows it
  as `GAP LOST`, and it is stamped in `stream_state.gap_lost_at`. Those events
  are gone from live MySQL *and* from every archive, so the chains that cross
  the loss have a hole nothing can be asserted across. An index whose
  continuity record cannot be read at all (one predating those columns) reports
  `inconclusive` for the same reason: *unknown* is not *no gap*;
- a window that **exceeded `--max-events`** — only its oldest events were
  walked, so a clean result would be a partial check.

A mismatch found inside a truncated window *is* still conclusive: the events
that were walked are real.

**A chain break tells you the chain broke, not why.** A `mismatch` here means
`row_before` did not match the state the previous event on that key left. Two
explanations produce byte-identical evidence, and the check cannot choose
between them:

1. **The events in between were never captured.** Coverage detection is
   *partition-existence* based, so a hole *inside* an hour whose partition
   exists is invisible to it — an `ALTER` without a re-`snapshot` (the indexer
   logs a column-count warning and *skips that table's events*), a mid-history
   `--tables`/`--schemas` filter change, a `stream --reset`, or an outage
   shorter than the pre-created partition horizon.
2. **The stored before-image is stale or corrupt.**

To tell them apart, check `bintrail status` continuity and the indexer/stream
logs for skipped tables, filter changes, resets or downtime covering the
window, and compare against the source's own binlog history. Do not start from
the assumption that the images are corrupt — a capture hole is at least as
likely.

**Partial coverage annotates a verdict, it does not erase it.** A table is
proven as soon as *one* before-image comparison was conclusive; everything that
stayed unproven is carried as a note on that verdict (visible in `reason`)
rather than collapsing the table:

| Not checked | Effect |
|---|---|
| chains beginning mid-history | noted |
| a value whose representation could not be normalized (an unmapped `ENUM` ordinal, a JSON document the event image cannot render faithfully) | noted |
| **drift rows** — events the index holds with no primary key (`pk_values` NULL) | noted; they belong to no chain and are never walked |
| the entire tail of the window (`--max-events` exceeded) | **collapses** the table to `inconclusive` |

Only a table where *nothing* was conclusive reports `inconclusive`. This
matters for CI: one unresolvable JSON value in a 200,000-event window used to
discard every clean assertion beside it and fail the gate on a healthy index.

> **The `30d` default assumes your window is actually covered.** If partitions
> older than your retention were rotated out of MySQL and never archived to
> Parquet, a 30-day lookback covers hours that no longer exist, and *every*
> table reports `inconclusive` with a coverage-gap reason. That is correct
> behavior, not a bug — but the fix is to **shorten `--lookback`** to your real
> retention (or enable archiving), not to ignore the result. Since an
> all-inconclusive run exits non-zero, a cron gate will tell you immediately.
> An index **younger** than the lookback is called out explicitly: the reason
> says *nothing rotated away; the index did not exist yet*, and the remedy is
> the same: shorten `--lookback` to the index's age or less.

Memory bound: the walk loads at most `--max-events` events per table (default
200,000) plus one row of state per distinct primary key seen. The cap is a
**row count, not a byte budget** — a BLOB/TEXT-heavy table is still large at a
given event count, so lower `--max-events` or narrow `--lookback` for those.

## What it reports

Results are **per table**, one of:

- **match** — the reconstruction reproduces the comparison exactly.
- **mismatch** — they differ. The chain would not reproduce this table; investigate.
  The reconstruction takes each row's latest change in binary log order
  (commit order), not by the time its statement started, so a row that two
  sessions changed at once is taken at the change the database holds
  ([#2156](https://github.com/dbtrail/dbtrail/issues/2156)). When that order
  cannot be established for some rows (see "Most recent" is the order of the
  binary log in [query-and-recovery.md](query-and-recovery.md)), those rows
  are taken by time and the mismatch's detail ends with `order of changes
  unproven: ...`: the mismatch can then be a false alarm on a row that two
  sessions changed at once. `--explain` prints the same note above its rows
  (`order_note` in JSON). A PostgreSQL source keeps its order: its recorded
  time is the commit time.
- **inconclusive** — verify could not prove the table either way, and this is
  **never reported as a failure**. Causes include: no predecessor baseline yet,
  the index is behind the baseline anchor, an unsupported primary key, a coverage
  gap, a recorded permanent loss that overlaps the window (any row of
  `capture_losses`, or `gap_lost_at`), a
  digest-contract skew between a pre-pin baseline and the current scan
  (regenerate the baseline — see below), or a value class this version cannot yet
  compare.

  One cause names itself: **the source's binary log started again after the
  snapshot** ([#2174](https://github.com/dbtrail/dbtrail/issues/2174)). verify
  reads the changes since a snapshot from its binlog position. After a `RESET
  MASTER` (`RESET BINARY LOGS AND GTIDS`), or a failover to another server,
  every later change sorts before that position and cannot be found, so the
  comparison would be a mismatch with no real divergence. When the snapshot
  records the newest change the index held (every snapshot written since
  [#2160](https://github.com/dbtrail/dbtrail/issues/2160)), verify runs the
  same check as a snapshot update and reports the table inconclusive with "the
  changes since the snapshot cannot be found by binlog position" and what
  happened. In the baseline pair mode the snapshot checked is the older one
  of the pair, so the table is checkable again from the **second** full
  snapshot taken after the restart; the live-source mode needs one. In pair
  mode the check asks only about what the pair reads: a change of this table
  indexed after the older snapshot's mark, recorded between the earliest
  time the read reaches back to and the newer snapshot, that sorts before
  the mark. A pair whose two snapshots both come before the restart, or a
  restart whose later changes touched only other tables, is still checked;
  capture moving to another server counts only when capture recorded the
  move after the older snapshot and at or before the newer one. The
  live-source mode asks the same question of what it reads: from the
  snapshot up to the moment of the comparison
  ([#2186](https://github.com/dbtrail/dbtrail/issues/2186)). `--explain`
  refuses the same way.

  In both modes, hours of the window that rotation already moved into Parquet
  archives are checked too ([#2186](https://github.com/dbtrail/dbtrail/issues/2186)):
  verify reads them from the archives with the same position filter, so the
  check reads them as well, and a snapshot older than the index's retention
  (a quiet table keeps its old snapshot file) is checked like a recent one.
  When the snapshot's mark itself has been archived, the check first finds
  it in the archives, so it reads the archives only from a mark they still
  hold. An archive whose newest change was indexed at or before the
  snapshot's mark is skipped (`archive_state` records it); every other
  archive file of the window is read for this table, once per snapshot and
  table (what it holds is remembered). An archive with
  no `archive_state` row is not checked: `bintrail archive reconcile --prune`
  removes the row of an archive whose file is gone from every backend, and
  from then on nothing records that the hour held a change, so a late change
  there is no longer seen (the read cannot read it either).

  Not checked: a snapshot without that record, which includes every snapshot
  made with the CLI `bintrail baseline` (only the web interface's and the
  daemon's snapshots and snapshot updates record it). A failed read of
  whether `bintrail index` wrote into the index is reported as an error, not
  skipped.

  When the check **cannot tell** whether the binary log started again, the
  table is inconclusive and the detail starts with "binlog numbering not
  checked:" and the reason ([#2186](https://github.com/dbtrail/dbtrail/issues/2186)):
  `bintrail index` also wrote into the index, so its event ids do not follow
  the binary log; the event the snapshot's mark names was deleted while older
  ones remain (a restarted capture's cleanup), in the index or, once its hour
  was archived, in the archives; the mark's id now names another event (the
  index was rebuilt); the mark does not read, or comes from an older binlog
  numbering than the snapshot's own position; or an archived hour of the
  window has no file this process can open (no local copy, and no S3 copy or
  one that is not there). S3 says an object is not there only to a reader
  that may list the bucket (`s3:ListBucket`); without that permission it
  answers "access denied", which verify reports as an error. A match over such a
  window would prove nothing, so it is not reported as one. `--explain` still
  shows the rows of such a pair.

  Under `--check recover`, inconclusive is subdivided by `inconclusive_kind`
  so a summary can be read: `no-activity` (nothing changed in the window),
  `nothing-to-assert` (every chain is a single INSERT — an append-only shape
  where zero assertions is the expected outcome, in every window), and
  `unproven` (there was content the walk could not prove: chains beginning
  mid-history, unresolvable values, or a truncated window). The first two are
  benign and counted in `summary.inconclusive_nothing_to_check`; the remainder
  — including an inconclusive with **no** kind, from a content mode or an
  older producer — is the slice worth a look. The exit contract is unchanged:
  an all-inconclusive run still exits non-zero, whatever the kinds.

## Machine-readable output (`--format json`)

`--format json` (default `text`) emits the whole run as one JSON document, so a
scheduled consumer can tell **which** table diverged — and whether the run was
all-inconclusive — instead of scraping the text columns. The exit code is
identical in both formats.

```sh
bintrail verify --index-dsn "$IDX" --baseline-dir /data/baselines --format json
```

```json
{
  "mode": "baseline-anchored",
  "baseline_source": "/data/baselines",
  "verdict": "mismatch",
  "tables": [
    {
      "schema": "mydb",
      "table": "orders",
      "status": "mismatch",
      "source_rows": 1042,
      "reconstruct_rows": 1041,
      "source_digest": "v2:…",
      "reconstruct_digest": "v2:…",
      "anchor": "binlog.000007:4711",
      "reason": "content digest differs"
    }
  ],
  "summary": { "match": 8, "mismatch": 1, "inconclusive": 2,
               "inconclusive_nothing_to_check": 1, "inconclusive_differs": 0,
               "error": 0, "total": 11 }
}
```

- `mode` — `baseline-anchored`, `live-source`, or `recover-inputs`.
- `verdict` — the run outcome, matching the exit code: `verified` (exit 0),
  `mismatch`, `error`, `unproven` (tables reported, none proven — exit non-zero),
  or `no_predecessor` (only one baseline; reported, exit 0, with a `message`),
  or `differs` (a table differs from a snapshot read with no locks; exit
  non-zero).
- `tables[].status` — `match` / `mismatch` / `inconclusive` / `error`, the same
  bucket counted in `summary`. `anchor` is the point the comparison was anchored
  to (a GTID set in MySQL live-source mode, a `file:pos` binlog coordinate in
  MySQL baseline-anchored mode, an `LSN:` WAL position for a PostgreSQL
  source); `reason` is the detail behind the verdict.
- `tables[].snapshot_lock`: `consistent`, `unknown` or `torn`: how the
  snapshots this table was compared with were locked when the database was
  read, the worst of them. Omitted on a table that was compared with no
  snapshot.
- `tables[].inconclusive_kind` — only on `status: "inconclusive"` rows and
  only under `--check recover` (omitted otherwise, mirroring the counters
  below): `no-activity`, `nothing-to-assert`, or `unproven` — see the
  taxonomy above. One more kind is set in every mode: `torn-snapshot`, a
  difference over a snapshot read with no locks.
  `summary.inconclusive_nothing_to_check` is always present
  and counts the benign kinds; it is a subdivision of `summary.inconclusive`,
  not a fifth bucket.
- `tables[].events_checked` / `chains_checked` / `chains_inconclusive` —
  present only under `--check recover` (omitted entirely otherwise, so a
  content-mode document is unchanged): how many events the chain walk visited,
  how many distinct primary keys it walked, and how many of those held at
  least one event with no predecessor state to assert against — the chain
  began mid-window, a PK-changing `UPDATE` moved the row off the key, or the
  chain was restarted after a nil-image or unresolved-TOAST finding (the state
  after such an event is unknowable). The row-count and digest
  fields stay absent in this mode — it compares no table content.
- `tables[].changes_not_captured` — `--check recover` only, omitted when zero:
  how many `UPDATE`s and `DELETE`s of the table kept only the key of the
  earlier row, because the PostgreSQL table was not at `REPLICA IDENTITY FULL`
  when they were made. They cannot be checked, and `recover` cannot undo them;
  they are never counted as a mismatch, and each row's history starts over
  after one. A table holding one is reported inconclusive (`unproven`), never
  as a match, because `recover` refuses every window that contains it.
- `explain[]` — present only with `--explain`: per mismatched table, the capped
  list of differing rows (`pk`, `kind`, and per-column `recovery` vs `baseline`
  values), `total_differing_rows`, `overflow_by_kind` for the rows beyond the
  cap, and `deferred_type_note`. A drill-down that could not be produced appears
  as an `unavailable` string instead of failing the run.

Errors follow the CLI-wide convention: with `--format json`, the message is
written to **stderr** as `{"error":"…"}`.

The report carries **no stream-continuity signal** — `verify` never reads
`stream_state`, and reporting a continuity verdict it did not check would be
false assurance. That signal is `continuity.status` in
[`bintrail status --format json`](rotation-and-status.md#stream-continuity-no-data-lost);
a thorough cron gate runs both.

## Exit codes (for cron / CI)

- **Non-zero** on any **mismatch** or error, **or** when comparable tables
  existed but none could be proven (all inconclusive). An `inconclusive` table
  never *by itself* fails the run — but a run where *no* table could be proven does.
- **Zero** when a source has only one baseline (no predecessor to compare yet) —
  this is reported, not failed.
- **Non-zero** when *no* baselines are found at all — that's a misconfiguration
  (wrong `--baseline-dir`/`--baseline-s3`), not a "nothing to do."

This makes `bintrail verify` safe to wire straight into a pipeline: a clean exit
means "nothing disproved the recovery chain."

## `--explain` — row-level drill-down

In baseline-anchored mode, add `--explain` to print, below the per-table report,
exactly which rows diverged on a mismatch: the differing primary keys and, for
changed rows, the differing columns with the reconstructed value vs the new
baseline's. It re-runs the same reconstruction the verdict came from (byte-
identical by construction) — no live source, scratch database, or external
diff tool involved.

## Flags

| Flag | Default | Description |
|---|---|---|
| `--index-dsn` | *(required)* | DSN for the index MySQL database |
| `--source-dsn` | *(empty)* | Live source DSN (MySQL DSN, or `postgres://` for a PostgreSQL source). Pass it for **live-source** mode; omit for **baseline-anchored** mode |
| `--baseline-dir` | *(empty)* | Local directory of baseline Parquet snapshots |
| `--baseline-s3` | *(empty)* | S3 URL prefix of baseline snapshots (e.g. `s3://bucket/baselines/`) |
| `--tables` | *(all)* | Comma-separated `schema.table` list (default: all tables in the latest schema snapshot; in baseline-anchored mode, snapshot tables with no baseline report `inconclusive` — "never baselined") |
| `--no-archive` | `false` | Query live MySQL partitions only; skip Parquet archive discovery |
| `--pause-writes` | `false` | Live-source mode, stock MySQL: take `LOCK TABLES <table> READ` **on the source** while each table's snapshot opens. Writers of that table wait while it is held (the time to open a snapshot and read one variable); readers never wait; nobody waits while it is being asked for. Needs `LOCK TABLES`. Under steady writes it may not be granted (10 attempts of 1 s), and the table is then `inconclusive`. See [Live-source](#live-source) |
| `--explain` | `false` | On a baseline-anchored mismatch, print a per-row drill-down. Rejected under `--check recover` |
| `--format` | `text` | Output format: `text` or `json` (see [Machine-readable output](#machine-readable-output---format-json)) |
| `--check` | `content` | What to verify: `content` (reconstructed table content) or `recover` (`recover`'s before/after image inputs, index-only) |
| `--lookback` | `30d` | `--check recover` only: how far back to walk each key's event chain (e.g. `30d`, `24h`). Rejected under `--check content` |
| `--max-events` | `200000` | `--check recover` only: per-table cap on events loaded; exceeding it reports `inconclusive` rather than a partial check. Rejected under `--check content` |

One of `--baseline-dir` or `--baseline-s3` is **required** for `--check content`
(both of its modes read baselines). `--check recover` reads the index only, so
it requires neither — and rejects `--source-dsn` and `--explain`, which it
would not honour. Symmetrically, `--check content` rejects `--lookback` and
`--max-events`, which only the recover-input walk reads: a flag that is
accepted must be a flag that was honoured.

It also accepts the shared DuckDB tuning flags (`--ultrafast`,
`--duckdb-threads`, `--duckdb-memory-limit`) — see the DuckDB resource tuning
section in [Query & Recovery](query-and-recovery.md).

## How it relates to `recover` and `reconstruct`

- **`recover`** undoes *specific touched rows* from stored before/after images
  (delta-only).
- **`reconstruct`** materializes a *full table or row* at a point in time
  (baseline + deltas).
- **`verify`** doesn't recover anything — it *checks* that these are sound, so
  you find out your recoveries are trustworthy **before** you need them.
  `--check content` checks the `reconstruct` chain (baseline + deltas → full
  state); `--check recover` checks the images `recover` itself consumes
  (`row_before`, DELETE pre-images, superseded events). They cover different
  data and neither implies the other.

See also: the stream-continuity "no data lost" signal in
[`bintrail status`](rotation-and-status.md#stream-continuity-no-data-lost), which
verifies the *other* half — that no events were dropped from the capture stream.

## Charset contract: raw stored bytes

This section (including the digest version tag below) describes the **MySQL**
rendering contract. A PostgreSQL source has no charset-transcoding layer in
this path — its rendering contract is the pinned session GUCs described in
[Notes per source](#notes-per-source); the digests still carry the same
version tag, and comparisons are always within one source, never across.

The row-content fingerprint is computed over the bytes MySQL returns for each
column. To make that byte stream independent of the connection charset, the
checksum scan pins `character_set_results = binary`, so the server returns each
string column's **raw stored bytes** with no transcoding — the same contract
mydumper's `SET NAMES binary` writes the baseline Parquet under. A `latin1` `é`
(byte `0xE9`) therefore hashes as `0xE9` on both the live-scan side and the
baseline side, instead of the server transcoding it to utf8mb4 (`0xC3 0xA9`) on
one side only. Without this pin, every non-ASCII row of a legacy-charset
(`latin1`, `sjis`, …) table would differ in bytes even under a byte-correct
restore — a permanent, conclusive false **MISMATCH**. The pin removes the
charset dependency by construction.

A `latin1` column is the one exception on the copy's side: the snapshot and
the index hold its text as UTF-8 (the copy cannot read anything else), so
verify renders it back into the `latin1` bytes before hashing. Both sides
then hash `0xE9` for `é`, as before. The digest a snapshot records when it is
written is taken over the dump's stored bytes, before the conversion.

### Digest version tag

Each digest carries a leading version tag (currently `v2:`) recording the
contract it was computed under — the Go-side encoding plus the MySQL-side
rendering (text protocol, session time zone UTC, and
`character_set_results = binary`). Pinning the binary charset bumped the tag
from `v1:` to `v2:`. Two digests are only byte-comparable when their tags match;
a **version skew** — e.g. a persisted `v1:` baseline digest written before the
pin, compared against a current `v2:` scan — is reported as **inconclusive**
with a "regenerate the baseline" hint, never as a false MISMATCH. Re-run
`bintrail baseline` to refresh the tag: the raw-byte content is unchanged, only
the contract tag differs.

## Notes per source

`verify` runs against the MySQL index, so every mode works wherever its data
sources exist:

- **MySQL** — all three modes. Live-source mode anchors on `@@gtid_executed`,
  pinned to the snapshot with a brief table lock when `--pause-writes` is
  given (Percona Server: its own snapshot position, no flag needed), and refuses to compare when the index is behind the
  snapshot after waiting for the capture; on a `gtid_mode=OFF` source it
  proceeds with a `coverage unverified` note and the table must take no
  writes during the read.
- **MariaDB** — baseline-anchored and recover-input as MySQL. Live-source
  mode anchors on the snapshot's own binlog coordinate, as a GTID position
  (MariaDB has no `@@gtid_executed`), and
  compares it with the index's checkpoint domain by domain: the index must
  have reached the source's sequence number in every domain. An index behind
  the snapshot is inconclusive, as on MySQL. The check needs the capture to
  run in GTID mode, which is how a new MariaDB capture starts. A capture in
  binlog-position mode (started with `--start-file`, or by an older version
  that started MariaDB in position mode) cannot be compared, so live-source
  verify reports inconclusive instead of assuming the index is current. See
  [MariaDB](mariadb.md#moving-a-position-mode-capture-to-gtid) to move one.
- **PostgreSQL** — baseline-anchored verify works against the PG capture
  (`bintrail-pg stream` / the web interface's PostgreSQL servers), anchored on WAL
  LSNs instead of binlog coordinates; recover-input works too (index-only —
  it carries no anchor). Live-source mode is supported
  too: the source is fingerprinted inside one `REPEATABLE READ` snapshot,
  read in PostgreSQL's own text rendering under the same pinned session GUCs
  the capture and baseline run under (`TimeZone=UTC`, `DateStyle=ISO`,
  `extra_float_digits=3`, `bytea_output=hex`, `IntervalStyle=postgres`), and
  anchored on a WAL position (which one is below). Its coverage check differs from MySQL
  by necessity: an index checkpoint at-or-past the anchor **proves** the
  index absorbed everything the snapshot reflects; a checkpoint behind it
  proves nothing (WAL from other databases and non-transactional activity —
  autovacuum, checkpoints — advances the anchor without ever producing
  indexable events), so the run proceeds and the result carries a
  `coverage unverified` note — the same documented trade-off as a GTID-off
  MySQL source, where a genuinely-behind index surfaces as an investigable
  mismatch rather than being masked. A permanent capture loss (`gap_lost`)
  stamped **inside the comparison window** reports `inconclusive`, never a
  false mismatch; a loss older than the baseline snapshot is outside the
  window — the baseline is a fresh dump of the source, so it re-covers
  whatever the gap lost — and does not degrade the verdict. With a role that
  has `REPLICATION`, the table is read at the snapshot of a temporary logical
  slot created for the read, and the anchor is that slot's consistent point:
  the snapshot holds exactly the transactions committed before it, and every
  change the PostgreSQL capture indexes carries its commit LSN, so the
  reconstruction stops strictly before that point, on the index and on the
  archives alike, and a table with writes compares equal. The check then
  waits (up to 60 seconds per table) for a running capture to save a position
  at or past that point. On a quiet database no later commit moves the
  capture's position past that point, so the capture also saves how far
  PostgreSQL has sent it the WAL (the position in the walsender's keepalive
  messages, saved only once every change received before it is indexed).
  When that position reaches the point, every commit before it is in the
  index, and the table is compared with no note. If it does not reach the
  point within the wait, the table is `inconclusive`: a capture held up
  before receiving a commit (a large transaction still being decoded, heavy
  WAL in other databases, network lag) cannot be told apart from a quiet one
  otherwise. A capture older than this check saves no such position; there
  the wait ends once the capture has saved its position twice without it
  moving, and the result carries the `coverage unverified` note (that is not
  proof: a capture held up before delivering a commit saves the same
  position too). A capture still moving its position, but not yet at that
  point, when the wait runs out is behind: the table is `inconclusive`.
  Without `REPLICATION` (or with no free slot, or no replication entry
  in `pg_hba.conf`), the read is anchored on `pg_current_wal_lsn()` and not
  cut, the result says why, and there must be no writes to the table while
  it is read.
