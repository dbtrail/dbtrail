# How Rotation and Status Work

This page explains how `bintrail rotate` manages the partition lifecycle of the `binlog_events` table, and how `bintrail status` reports the state of the index.

---

## The Partition Management Problem

The `binlog_events` table grows continuously. On a busy database, it can accumulate millions of rows per day. You need a way to reclaim space without slow, lock-heavy `DELETE` operations.

MySQL's solution is table partitioning.

---

## Why Partitioning?

`binlog_events` is partitioned by `RANGE (TO_SECONDS(event_timestamp))`. Each partition holds one hour's worth of events. This gives you two powerful properties:

**Instant deletes**: Dropping a partition is a metadata operation — MySQL removes the partition's data files directly, without scanning or logging individual row deletions. Dropping 30 days of events takes milliseconds instead of minutes.

**Partition pruning**: When you query with a time range (`--since`/`--until`), MySQL's optimizer sees that only certain partitions can contain the matching rows and skips the rest entirely. A query for "events in the last hour" touches one or two partitions out of potentially hundreds.

---

## The `p_future` Catch-All

There is always a special partition:

```sql
PARTITION p_future VALUES LESS THAN MAXVALUE
```

`p_future` catches any event whose timestamp is beyond all named partition boundaries. This is MySQL's safety net — without it, inserting an event with a timestamp in the future would fail with an error.

**The invariant**: `p_future` must always exist. You can add or drop any other partition, but never drop `p_future` — `bintrail rotate` always re-appends it at the end of every `REORGANIZE PARTITION` operation.

---

## Dropping Old Partitions

```sh
bintrail rotate --index-dsn "..." --retain 7d
```

The `--retain` flag accepts a duration: `7d` (days) or `24h` (hours). The command:

1. Computes `cutoff = now - retain_duration` (truncated to the current hour UTC).
2. Lists all partitions from `information_schema.PARTITIONS`.
3. Parses the hour from each `p_YYYYMMDDHH` name (`p_future` is skipped automatically because `indexer.PartitionDate` returns `false` for it).
4. Collects all partitions whose date is before the cutoff.
5. Issues a single `ALTER TABLE binlog_events DROP PARTITION p1, p2, p3` statement.

A single `ALTER TABLE DROP PARTITION` statement for multiple partitions is more efficient than separate statements — MySQL does it in one pass.

The statement needs the table to itself for an instant. MySQL makes it wait for every statement already running on `binlog_events` and every transaction left open on it, and makes every new statement on the table wait behind it, including the inserts of a running `stream`. So rotation waits at most 2 seconds for the table, steps aside, and tries again after 3 seconds, up to 5 times. If the table is still in use, the partitions stay in place, the command prints `skipped drop for ...` and the log says so, and the next run drops them. Adding future partitions waits the same way. When a run dropped partitions and could not add their replacements, it exits with an error that names the `--add-future` value to run, because a later plain run would not add them. If the same step is skipped run after run, look for a long statement or an open transaction on `binlog_events`.

After dropping, the command automatically adds the same number of future hourly partitions to keep the rolling window size constant (e.g. dropping 168 partitions adds 168 new ones). Use `--no-replace` to suppress this auto-replacement when you genuinely want to reclaim space:

```sh
bintrail rotate --index-dsn "..." --retain 7d --no-replace
```

After dropping, the command warns if `p_future` contains data. If events are landing in `p_future`, it means events are arriving with timestamps beyond all named partition boundaries — you need to add more future partitions.

---

## Adding Future Partitions

```sh
bintrail rotate --index-dsn "..." --add-future 14
```

Adding future partitions converts the `p_future` catch-all into specific hourly partitions, then appends a new `p_future` at the end. This is done with `REORGANIZE PARTITION`:

```sql
ALTER TABLE `binlog_index`.`binlog_events`
REORGANIZE PARTITION p_future INTO (
    PARTITION p_2026021900 VALUES LESS THAN (TO_SECONDS('2026-02-19 01:00:00')),
    PARTITION p_2026021901 VALUES LESS THAN (TO_SECONDS('2026-02-19 02:00:00')),
    ...
    PARTITION p_future VALUES LESS THAN MAXVALUE
)
```

`REORGANIZE PARTITION` moves data from `p_future` into the appropriate new named partitions and creates a fresh `p_future`. Any data that was already in `p_future` goes to the right named partition — nothing is lost.

`nextPartitionStart` determines where to start adding partitions: it finds the latest existing `p_YYYYMMDDHH` partition and starts the hour after. If no named partitions exist yet, it starts from the current hour (UTC).

---

## Partition Naming

Each hourly partition is named `p_YYYYMMDDHH` in UTC (e.g. `p_2026021914`); the only exception is the `p_future` catch-all.

---

## Archiving Partitions to Parquet

Before dropping old partitions, DBTrail can serialize each partition's events to a Parquet file. This gives you a long-term queryable record outside the index database — without requiring the original binlog files.

### Archiving to a local directory

Pass `--archive-dir` to write Parquet files locally before each drop:

```sh
bintrail rotate \
  --index-dsn           "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --retain              7d \
  --archive-dir         /mnt/archives \
  --archive-compression zstd
```

Each archived partition becomes a single Parquet file under a Hive-partitioned directory: `<archive-dir>/bintrail_id=<uuid>/event_date=<YYYY-MM-DD>/event_hour=<HH>/events.parquet`. If any archive write fails, no partitions are dropped — the command aborts before touching the table.

`--archive-compression` accepts `zstd` (default), `snappy`, `gzip`, or `none`.

### Retrying after a failure

If archiving or S3 upload fails partway through, re-run with `--retry` to skip work that already completed:

```sh
bintrail rotate \
  --index-dsn           "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --retain              7d \
  --archive-dir         /mnt/archives \
  --archive-s3          s3://my-bintrail-archives/events/ \
  --archive-compression zstd \
  --retry
```

With `--retry`:
- **Local Parquet files**: Partitions whose Parquet file already exists on disk are skipped.
- **S3 uploads**: Partitions whose `s3_uploaded_at` is already recorded in the `archive_state` table are skipped, once a `HeadObject` shows the object at the key has the local file's size. An object of another size, or one that cannot be checked, is uploaded again: the stamp says an upload happened, not that it was of this file.

When a partition is archived again into a file with other rows or another size, its `s3_uploaded_at` is cleared, so the partition is not dropped until that file is uploaded (by `rotate` with `--archive-s3`, or by `bintrail upload --index-dsn`). Archiving the same rows again keeps the stamp.

This makes the command safe to re-run without re-archiving or re-uploading partitions that already succeeded.

### A partition that changes after it was archived

Rows can reach a partition after it was archived. Capture can write events with an old timestamp into it, for example when it catches up after a stop, or a transaction that was open during the archive can commit. Capture can also delete rows from it: when capture restarts, it removes what it indexed after its last saved position and indexes those events again, under new event IDs, and an event read again can land in a different partition than the first time. Dropping such a partition would lose rows that are in no archive.

So before it drops an archived partition, rotation compares the partition with what `archive_state` recorded for its archive: the row count and the highest event ID. If either differs, the partition stays, its archive is discarded, the command prints `skipped drop for ...`, and the next run archives the partition again. Any row indexed after the archive has a higher event ID than every row in it, so a deleted row and a new one in its place are caught even when the count is the same. The one change this misses takes rows deleted from the partition plus the same number of rows that commit late with event IDs handed out before the archive, none of them the highest.

`restore-index` and `archive reconcile --repair` register archives without their highest event ID, on purpose (snapshot updates read an archive registered that way). When the archive file is on local disk and matches its record, rotation reads the highest event ID from the file for the comparison, and records nothing. A record without it whose file is not on local disk makes rotation archive the partition again before it drops it.

The last comparison and the drop happen in one step. Rotation locks `binlog_events` for writing (`LOCK TABLES ... WRITE`), compares on that connection, drops the partition, and releases the lock. No write can land between the comparison and the drop. The lock is requested the same way as any other rotation statement: it waits up to 2 seconds, and if the table is in use it gives up and retries, up to 5 times. A deadlock, or a `KILL QUERY` of the request, is retried the same way.

While the lock is held, every statement on `binlog_events` waits for the count: capture's inserts, and reads too (the web console, queries, the MCP tools, the check of whether a copy is still current). The count runs right after an unlocked count of the same partition, so its pages are already in memory. On a 16-core test machine it took about 0.25 seconds per million rows. The server stops the locked count at twice the time the unlocked count took, with a minimum of 10 seconds and a maximum of 60. A capture whose `--write-timeout` is below that wait can time out an insert and restart the stream; the default, 3 minutes, is above it.

When the server stops the count, only that partition stays, with its archive kept: the command prints `skipped drop for ... (counting it with the table locked took over ...)`, and the other partitions are dropped and future partitions are added as usual. The built-in rotation defers that partition for at most three cycles in a row. On the fourth, it drops the partition the way it did before this lock: it compares without the lock, right before a plain `DROP PARTITION`, and logs a warning. The `rotate` command keeps no count between runs, so it drops the partition that way the first time. A count stopped early by a `KILL QUERY` only defers the partition to the next run.

`LOCK TABLES` needs the `LOCK TABLES` privilege on the index database. `GRANT ALL ON <index database>.*` includes it, and the bundled index connects as `root`. If the index server refuses the lock (an account without the privilege, or a server that does not allow `LOCK TABLES`, such as a Percona XtraDB Cluster in `pxc_strict_mode=ENFORCING`), rotation still drops the partition, but the comparison and the drop are then two separate steps, as they were before this lock was added. Each such drop logs a warning that says so and names the `GRANT` to run. Any other error from the lock request ends that rotation run with an error, and the next run tries again.

### Archive state tracking

Each archived partition is recorded in the `archive_state` table (created by `bintrail init`). This table tracks:

| Column | Description |
|--------|-------------|
| `partition_name` | The partition that was archived (e.g. `p_2026021300`) |
| `bintrail_id` | Server identity UUID |
| `local_path` | Filesystem path of the Parquet file |
| `file_size_bytes` | Size of the Parquet file |
| `row_count` | Number of rows written |
| `s3_bucket` | S3 bucket (when uploaded) |
| `s3_key` | S3 object key (when uploaded) |
| `s3_uploaded_at` | When the S3 upload completed |
| `min_event_ts` / `max_event_ts` | Content-derived `MIN`/`MAX(event_timestamp)` of the archived rows (NULL on archives written before this column existed, or registered by `upload`/`archive reconcile`) |
| `archived_at` | When the archive was created |

The `--retry` flag on rotate uses this table to determine which S3 uploads can be skipped.

#### Backfilled events and the hour label

A partition's *name* is not a reliable statement of what it holds. When a
stream backfills events whose hourly partitions were already rotated away
(e.g. resuming from an old checkpoint after a multi-day capture stall, with
`--retain` shorter than the stall), MySQL's RANGE partitioning files those
old rows into the **oldest live partition** — and rotation then archives that
partition under its own hour label, so the Parquet file's
`event_date=`/`event_hour=` path disagrees with the timestamps of the rows
inside it.

That is why rotation records `min_event_ts`/`max_event_ts` at archive time:
the query planner counts every hour in that content range as archive-covered,
and time-scoped reads are told to open the mislabeled file even when its hour
label falls outside the queried window (date-scoped S3 listings included).
Row-level time filters still bound what the file contributes.

When a partition's content range escapes its hour label, rotation also logs:

```
WARN archived partition contains events outside its hour label (backfilled rows);
     recording true content time range so time-scoped archive reads still find them
     partition=p_2026072401 min_event_ts=2026-07-22T19:10:00Z max_event_ts=2026-07-24T01:30:00Z
```

Archives created **before** this column existed have NULL ranges and keep the
old label-only pruning; if such an archive is known to contain backfilled
rows, re-populate the columns manually (`UPDATE archive_state SET
min_event_ts=..., max_event_ts=... WHERE partition_name=...`) using the
Parquet file's own footer statistics (see [Parquet
debugging](parquet-debugging.md)).

### Archiving directly to S3

Pass `--archive-s3` alongside `--archive-dir` to upload each Parquet file to S3 after writing it locally:

```sh
bintrail rotate \
  --index-dsn         "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --retain            7d \
  --archive-dir       /tmp/rotate-staging \
  --archive-s3        s3://my-bintrail-archives/events/ \
  --archive-s3-region us-east-1
```

`--archive-dir` is still required — files are written locally first, then uploaded. You can use a temporary directory if you don't need local copies after upload.

**Hive-partitioned layout**: S3 objects are stored with a Hive-compatible directory structure for compatibility with Athena, Glue, and DuckDB:

```
s3://my-bintrail-archives/events/
  bintrail_id=abc123de-0000-0000-0000-000000000001/
    event_date=2026-02-13/
      event_hour=00/
        events.parquet    ← p_2026021300
      event_hour=01/
        events.parquet    ← p_2026021301
      ...
    event_date=2026-02-14/
      event_hour=00/
        events.parquet
      ...
```

The `bintrail_id` partition key is the stable UUID of the DBTrail server instance that indexed the data (see [Server Identity](server-identity.md)). Multiple DBTrail instances indexing different MySQL sources can share the same S3 prefix without collision.

**AWS credentials**: DBTrail uses the standard credential chain — environment variables (`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`), `~/.aws/credentials`, or EC2/ECS instance metadata. `--archive-s3-region` is optional if `AWS_REGION` is already set.

### Querying archived events

Once partitions are archived to S3, query them alongside live index data with `--archive-s3` on the `query` command. Provide `--bintrail-id` to scope the archive path to a specific server:

```sh
bintrail query \
  --index-dsn   "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --schema      mydb \
  --table       orders \
  --since       "2026-01-01 00:00:00" \
  --until       "2026-01-31 23:59:59" \
  --archive-s3  s3://my-bintrail-archives/events/ \
  --bintrail-id abc123de-0000-0000-0000-000000000001
```

Results from the live MySQL index and from Parquet archives are merged, deduplicated by `event_id`, and sorted by timestamp before being returned. Per-source archive query failures (expired credentials, S3 `AccessDenied`, corrupted Parquet, etc.) are non-fatal — the command prints a `Warning: archive query failed for <src>: <err>` line to **stderr** (regardless of `--log-level` or `--log-format`) and continues with whatever other sources succeed. Context cancellation (Ctrl-C or deadline expiry) aborts the whole query with a non-zero exit instead of continuing. See [query-and-recovery.md § Archive Fetch Error Handling](query-and-recovery.md#archive-fetch-error-handling) for the full contract.

---

## Reconciling `archive_state` With Reality

`archive_state` is a **rebuildable cache** over the self-describing archive
layout, not a fragile source of truth. If the registry and the files drift —
the index database was rebuilt (rows lost), or archived Parquet files were
pruned while their rows remained — `bintrail archive reconcile` re-syncs them:

```sh
# cron drift monitor: read-only, exits non-zero when drift exists
bintrail archive reconcile --index-dsn "$IDX" \
  --archive-dir /var/lib/bintrail/archives --archive-s3 s3://bkt/archives/

# rebuild the registry after an index loss
bintrail archive reconcile --index-dsn "$IDX" --archive-s3 s3://bkt/archives/ --repair

# also delete registrations whose files are gone from every referenced backend
bintrail archive reconcile --index-dsn "$IDX" \
  --archive-dir /var/lib/bintrail/archives --archive-s3 s3://bkt/archives/ \
  --repair --prune
```

It scans the given backends for `bintrail_id=<uuid>/event_date=<d>/event_hour=<h>/*.parquet`
files and diffs against `archive_state` in three buckets: **files without
rows** (`--repair` re-registers them — sizes from the listing/stat, row counts
from the Parquet footer for local files), **rows without files** (`--prune`
deletes the registry row; data files are never touched), and **metadata
drift** (`--repair` updates; row-count verification of existing rows costs a
footer read per file and is gated behind `--deep`).

Safety rules worth knowing:

- **Backend-scoped:** a row is only a prune candidate when *every* backend it
  references was scanned by this invocation and held no file. An S3-referenced
  row during an `--archive-dir`-only run is reported as *unverified*, never
  pruned — and repair never touches the columns of a backend it didn't scan.
- **Concurrency margin:** rows younger than `--prune-min-age` (default `1h`)
  are never pruned. A repair or prune waits for any rotation of the index to
  finish (see "One Rotation at a Time"); the margin also covers a rotation
  run by an older release that takes no lock.
- **Empty scans prove nothing:** a scanned backend whose scan finds *zero*
  layout files anywhere looks identical whether the path was mistyped or the
  backend was legitimately emptied, so its rows are reported *unverified* and
  never pruned. When the wipe is real (e.g. an S3 lifecycle rule expired the
  whole prefix), pass `--trust-empty-scan=local|s3` naming the emptied
  backend — the vouch is per-backend so it can never disarm the gate for the
  other one, and every prune it enabled is marked in the report's reason.
- **No phantom pending uploads:** when reconcile confirms an S3 object of
  the archive file, it stamps `s3_uploaded_at`. A row with `s3_bucket` set
  but no stamp reads as an upload still in flight, which makes `rotate`
  refuse to drop that partition. The stamp is written only if the row still
  records the file size reconcile read, so a partition archived again while
  reconcile ran is not stamped with the older object.
- **Only an upload of the file is stamped:** the S3 object must have the
  size of the archive file (the local file when it was scanned, and the size
  the row records), and the same row count when both footers were read
  (`--deep`). Otherwise:
  - with the local file present, an existing stamp is cleared (`--repair`)
    and, until the file is uploaded, the row is reported as
    `stamp-withheld`;
  - with no local copy and no stamp, it is reported as `stamp-withheld`: if
    the partition is still in the index, the next `rotate --retry` with
    `--archive-s3` archives and uploads it again;
  - with no local copy and a stamp, it is reported as `archive-short`: the
    object is not the archive the row describes. When it is smaller, the
    reason says how many rows the row recorded and how many the object
    holds (`--deep` reads that count); the difference is in no archive, and
    reconcile cannot bring it back. When it is bigger, the reason says so:
    it is likely a later archive of the partition. Under `--deep`,
    `--repair` records what the object holds, so the registry stops
    claiming rows the archive does not have (and rotation, if the partition
    is still in the index, archives it again because the counts no longer
    match).

  `stamp-withheld` keeps the exit code non-zero until the upload happens.
  `archive-short` makes the run that finds it exit non-zero, `--repair`
  included. After `--repair` has recorded the object, later runs are in sync
  and say nothing more, so **that run's report is the only record of the
  rows that are missing**: keep it (`--format json` carries the reason and
  the values `--repair` wrote under `changes`). Both are counted in
  `--format json` (`stamp_withheld`, `archive_short`).
- **Size is the only witness:** `rotate --retry` and `bintrail upload
  --retry` tell an upload of a file from another file by its size alone,
  and so does reconcile unless `--deep` reads the row counts too (only
  reconcile has `--deep`). Two archives of one partition with the same size
  and different rows are not told apart.

## Status Command

```sh
bintrail status --index-dsn "..."
```

It accepts `--format text` (default) or `--format json`, plus `--baseline-dir`
(to list baseline snapshots) and `--fail-on-gap` (see continuity below).

The status command produces a multi-section report. The sections, in order:

| Section | Shown when | Contents |
|---|---|---|
| **Servers** | `bintrail_servers` has rows | Registered source servers — `bintrail_id`, host/port, server UUID, status |
| **Stream** | `stream_state` has a checkpoint, **or** reading it failed | Replication position/GTID, events indexed, last event/checkpoint, and the **continuity** and **freshness** verdicts (below). On a read failure the block shows only an `unavailable` verdict |
| **Indexed Files** | always | Every row in `index_state`, with the `bintrail_id` that indexed each file |
| **Partitions** | always | Each partition's boundary and estimated row count |
| **Archives** | `archive_state` has data | Archived-file / S3-upload counts |
| **Restore Coverage** | best-effort (skipped on load error) | Earliest/latest event, live + archived totals, **index size**, schema-change count |
| **Summary** | `index_state` has rows | Files grouped by server identity, with aggregated counts (a pure-streaming index has none) |
| **Baselines** | `--baseline-dir` given **and** snapshots found | Baseline snapshots on disk, with their binlog anchors and size |

### Stream continuity ("no data lost")

The **Stream** section ends with an always-present continuity verdict — the cheap
"did I lose any events?" answer the gap detector already computes. It is strictly
about gap-**contiguity** of the captured range; it is **not** a liveness/lag check
(a contiguous stream may still be stopped or behind).

```
=== Stream ===
  Bintrail ID:     abc123de-0000-0000-0000-000000000001
  Mode:            gtid
  Position:        binlog.000042:99012
  Events indexed:  986655
  Last checkpoint: 2026-02-19 10:01:12
  Server ID:       100
  Continuity:      no gaps in the captured range (not a liveness check)
  Freshness:       current — newest indexed event is 3s old
  Capture health:  OK — no events skipped
```

The verdict is one of five states:

| Text | JSON `stream.continuity.status` | Meaning |
|---|---|---|
| `no gaps in the captured range` | `ok` | The changes the index still holds are contiguous: nothing in them was dropped. Also the verdict for an acknowledged loss older than those changes (see below) |
| `no gaps since the loss acknowledged below` | `gap_acknowledged` | A recorded loss has been acknowledged and the index or its archives still hold changes from that moment or earlier (see below): an `Acknowledged loss:` line follows with when it happened, and nothing was dropped since. Not `ok`: the events of that loss are still missing |
| `⚠ GAP LOST at <ts>` | `gap_lost` | An unfillable gap was stamped and nobody has acknowledged it; the index is valid only up to the gap. It stays `gap_lost` however old the loss is, until it is acknowledged |
| `not evaluated (legacy index …)` | `unknown` | A legacy index without the gap-detection columns — the state can't be confirmed (never a false "ok") |
| `⚠ unavailable (could not read stream state: <err>)` | `unavailable`, under top-level `stream_error` (not `stream`) | `stream_state` could not be **read** (e.g. transient timeout) — distinct from an empty table, which shows no Stream block. The verdict, and any permanent-loss banner, could not be evaluated; re-run `status` to retry |

When data was permanently lost, a loud banner follows the section:

```
=== ⚠ EVENTS PERMANENTLY LOST ===
  Detected:  2026-02-19 11:30:00
  Detail:    unfillable binlog gap detected; resume requires re-baseline
  The capture stream lost data it could not recover. The index up to the
  gap is still valid for recovery, but to resume capture you must re-baseline.
```

This banner is also how an index-only `status` surfaces a lost or invalidated
PostgreSQL replication slot (#532) after the capture process has exited.

**Acknowledging a loss.** Stopping the server in the web interface is the
acknowledgement. It records when the loss was acknowledged
(`stream_state.gap_acked_at`) and leaves the loss itself on record
(`gap_lost_at`, `gap_lost_detail`). From then on the verdict reads
`gap_acknowledged`, and not `ok`, for as long as the index still holds changes
from the hour of the loss. The alarms go quiet: the banner is not printed,
`--fail-on-gap` does not fail on it, the web interface does not show
`lost_position`, and the webhook and the Prometheus gauge stop firing. The web
interface shows the loss as on record, in neutral colour and not in green: the
Restore coverage card says `changes lost, on record`, and the Status page says
the same on its DBTrail station, with a box that reads "Changes were lost at
<time> and that was acknowledged at <time>. Updates of the copy and time travel
that start from a full read of the database older than that moment and cross it
are refused. A full read taken after it (Read database now, on the Snapshots
page) is not affected." The text is the same before and after that full read:
it states what is refused and asks for nothing. `status` prints this in place
of the banner:

```
  Continuity:      no gaps since the loss acknowledged below (not a liveness check)
  Acknowledged loss: capture permanently lost events at 2026-02-19 11:30:00 (acknowledged 2026-02-19 14:02:11).
  Snapshot updates and reconstructions whose window spans that moment are
  refused. A full snapshot taken after it is not affected. This is reported
  while the index or its archives still hold changes from it or earlier.
```

**When an acknowledged loss stops being reported.** The record in
`stream_state` is never erased, and the report follows the changes the index
and its archives still hold. The loss stays reported while any of them is from
that moment or earlier, because a query can then read changes from both sides
of it:

- an hour still in the index, from the hour of the loss on;
- an archived hour from the hour of the loss or before, even when a stretch
  that was never archived separates it from the hours still in the index;
- an event dated at or before the loss, in the index, or in an archived file
  that recorded its oldest event (`archive_state.min_event_ts`). The oldest
  partition of the index takes every event older than its name, so indexing an
  old binlog after rotation puts such events under a later hour. An archived
  file with no recorded oldest event (archived before that column existed, or
  registered by `upload` or `archive reconcile --repair` without reading the
  file) counts by its hour's name only, so such events in it are not seen.

Once none of them is, the report takes that moment as outside what is held:
`status` prints `no gaps in the captured range`, the JSON verdict is `ok` with
no `gap_acknowledged` object, and the web interface shows the green `no gaps`
and `continuity ok` again. `bintrail status`, `GET /api/status`, the Status
page and the Restore coverage card (`GET /api/coverage`) all apply this one
rule. The start of held changes it uses can be earlier than the `delta_from`
that `/api/coverage` reports, which is where snapshots can still be updated
from without a break, never later. The loss stays reported when that start
cannot be read, and on an index with archives that is shared by more than one
source, where it cannot be told whose archived hours reach further back. With
archiving on, that can be for as long as the archives are kept: an archived
hour that the index no longer holds stays on record until `archive reconcile
--prune` removes it, which it does only for a row whose files are gone. A loss nobody acknowledged is never
dropped from the report this way: it stays `gap_lost` until it is
acknowledged.

An acknowledgement does not bring the events back. `reconstruct`, a snapshot
update (`baseline refresh`, or a scheduled update on the Snapshots page),
`verify` and the recovery tools still refuse or degrade a window that spans
the loss. One full snapshot taken after the loss puts it behind the snapshot,
and updates from that snapshot are not refused for it. A later loss withdraws
the acknowledgement, so it alarms again. Capture adds the column when it
starts; on an index that does not have it yet, a recorded loss reads as not
acknowledged.

### Stream freshness ("is capture still keeping up?")

Continuity's sibling, and deliberately a different question. Continuity is about
gap-contiguity of what was captured; freshness is the **liveness** half. Both are
needed: a perfectly contiguous index can be three days stale, and a perfectly
fresh one can have a hole in the middle.

| Text | JSON `stream.freshness.status` | Meaning |
|---|---|---|
| `current — newest indexed event is Ns old` | `current` | Checkpointing **and** indexing recent events |
| `idle — checkpointing, newest indexed event is …` | `idle` | Checkpointing, but nothing recent indexed. **Not a fault, and not a clean bill of health** — see below |
| `⚠ STALLED — no checkpoint for …` | `stalled` | The checkpoint itself is stale. The alertable state |
| `not evaluated (a stream row with no checkpoint …)` | `unknown` | Nothing to judge; never a false `current` |
| *(no Stream block)* | `unavailable` / `none` | `stream_state` unreadable, or a file-mode index that ran no capture and makes no claim |

The **checkpoint** is the liveness signal, not the event time: the checkpoint
ticker runs with or **without** traffic, so a stale checkpoint means the daemon
is dead or wedged — never that the workload went quiet.

**What `idle` does and does not tell you.** From the index alone, a source
nobody wrote to and a capture running an hour behind are the *same
observation*: fresh checkpoint, old newest-event. Nothing in `stream_state`
separates them, so `status` reports the ambiguity instead of guessing. The
daemon *can* tell — that is exactly what
`bintrail_stream_index_commit_latency_seconds` measures (see
[observability.md](observability.md)).

**`--fail-on-lag <duration>` (for CI / cron).** The freshness equivalent of
`--fail-on-gap`, and a separate flag because the two failures are independent —
alert on one without the other. It exits non-zero on `stalled`, on any verdict
that is not a claim (**fails closed**), or when the newest indexed event is
older than the duration:

```bash
bintrail status --index-dsn "$IDX" --fail-on-lag 15m || alert "dbtrail capture is behind"
```

The age check is **traffic-sensitive by construction** (see `idle` above): on a
source with genuinely quiet periods it fires with nothing wrong. Pick a
threshold above your quiet windows. Unset, it never changes the exit code.

**`--fail-on-gap` (for CI / cron).** By default a gap **never** changes the exit
code — `status` is a report. Pass `--fail-on-gap` to exit non-zero when continuity
is `gap_lost` **or** `unknown`; it **fails closed**, so an un-migrated legacy index
or an unloadable stream state also trips it. It also exits non-zero when the
capture ledger records **any** dropped events — `statement_format_dml`,
`column_count_mismatch`, and the rest — those changes are permanently absent
from the index, the same loss class as `gap_lost`. A **NULL**
capture ledger does not trip it (the column post-dates the flag, and alerting on
its absence would fail every pre-existing deployment) — but a ledger that is
*present and unreadable* does fail closed: a skip-aware daemon wrote it, and it
may be hiding a loss count. If the daemon restarts while the ledger is
unreadable, it preserves that fact under the `unreadable_previous_ledger`
meta-reason instead of overwriting the evidence with a clean document — which
also fails closed until acknowledged (same runbook as below).

The drop counter is **monotonic for the life of the index** — fixing
`binlog_format` stops new drops but does not clear the count (the dropped
changes stay lost). To retire the alert after remediation, **acknowledge** it:

```sh
bintrail status --index-dsn "$IDX" --ack-capture-skips
```

or press **Mark as read** on the capture-health box in the web interface. Either
one records the count you saw and the moment you saw it in
`stream_state.capture_skips_ack`; nothing is erased, `status` keeps reporting
the tally, and `--fail-on-gap` stops failing on it.

Acknowledgement covers a **count**, not the problem: if anything is skipped
afterwards the tally rises above what was acknowledged and both the alert and
the web interface's alarm come back with no further action. That is what makes it
safe to press — it can retire a record, it cannot mute the next incident.

Do **not** clear `capture_skips` by hand. That was the old advice and it is
worse in both directions: the counts are the only evidence those events were
dropped, and clearing them with the daemon running is ineffective anyway (the
next checkpoint re-persists the in-memory tallies).

```sh
bintrail status --index-dsn "$IDX" --fail-on-gap || alert "dbtrail lost events"
```

Under `--format json` the verdict is **nested in the `stream` object** as
`stream.continuity` (`{"status": "ok|gap_lost|gap_acknowledged|unknown"}`), with a sibling
`stream.gap_lost` object carrying the detail when applicable. A loss that has
been acknowledged is reported as `stream.gap_acknowledged`
(`{"at", "acknowledged_at", "detail"}`) in place of `stream.gap_lost`, with
`stream.continuity.status` at `gap_acknowledged`, while the index still holds
changes from the hour of the loss; after that the object is omitted and the
status is `ok` (see "When an acknowledged loss stops being reported" above).
`stream.continuity` is present
whenever the `stream` object is — i.e. once a checkpoint exists — so a
CI check uses `jq -e '.stream.continuity.status == "ok"'` (a `null` from a
missing `stream` is itself a "can't confirm" signal). That check fails on an
acknowledged loss, where `--fail-on-gap` passes: use the flag for an alarm an
acknowledgement silences, and the `jq` check to require that nothing is known
to be missing from the changes the index still holds. The `jq` check passes
again once rotation has dropped the hour of the acknowledged loss, which takes
as long as the index's retention, or as long as the archives are kept when
archived hours still reach back to it. The green "no gaps" badge
in the [web interface](console.md) keys on `stream.continuity.status == "ok"`.

When `stream_state` could not be **read**, the JSON output instead carries a
top-level `stream_error` object — a **sibling** of `stream`, never a fake
`stream` — shaped `{"continuity": {"status": "unavailable"}, "error": "..."}`.
The jq check above stays fail-closed in this state: `.stream.continuity.status`
is `null` because `stream` is absent.

### Capture health (in-stream discards)

The continuity verdict answers "did the stream **lose** events it never
received?". Its sibling, the **`Capture health`** line right below it, answers
"did the stream **discard** events it *did* receive?" — events the daemon read
off the binlog and chose to skip, most often because the schema snapshot went
stale or corrupt and the column-count guard rejected every row. That failure
used to be invisible: the checkpoint stayed fresh and continuity honestly said
"no gaps" while 100% of rows were being dropped.

The daemon counts every skip by reason (monotonic, persisted with each
checkpoint, surviving restarts) and `status` renders the verdict:

```
  Continuity:      no gaps in the captured range (not a liveness check)
  Capture health:  ⚠ DEGRADED — 41,203 events skipped (column_count_mismatch), last 2026-07-17 12:24:12
  Skipped events were read from the stream but NOT indexed — a restore window
  over them is incomplete.
  shop.plugin_log changed on the source but is missing from the schema snapshot
  capture decodes against, so those row events could not be indexed. […]
  Fix: refresh the schema snapshot for this source — the record of each table's
  columns that capture decodes against (not a baseline, which is a full copy of
  the data). […]
  None of this recovers what was already skipped: those changes are absent from
  the index for good unless the source still has the binlogs covering that
  window […]
  Per-event detail is in the log of the process capturing this source […]
```

The block after the verdict is the same text the [web interface](console.md)
shows, built once in `internal/status` and shipped in the JSON as
`capture_health.explanation`, so the two surfaces cannot tell different
stories. It names the affected tables, distinguishes the ordinary cause (a new
table appeared and the stream's own auto-snapshot did not follow it) from the
one a re-snapshot can never fix (a table validation excluded — see below), and
says plainly that **a fresh snapshot fixes capture going forward only**: events
already skipped stay missing unless the source still has the binlogs covering
that window.

| Text | Meaning |
|---|---|
| `OK — no events skipped` | A skip-aware daemon has evaluated the stream and dropped nothing |
| `⚠ DEGRADED — N events skipped (<reasons>), last <ts>` | N events were read and discarded; the reasons and the most recent skip time follow |
| `⚠ ON RECORD — N events skipped (<reasons>), last <ts>` | The same loss, acknowledged by an operator: still reported, no longer alerting. A later skip returns it to `DEGRADED` |
| *(line absent)* | Unknown — a legacy index, or one no skip-aware daemon has written; `OK` is never asserted from absent data |

Skip reasons include `column_count_mismatch` (stale/corrupt snapshot),
`table_not_in_snapshot` (a table the snapshot never saw — fixed by a fresh
snapshot), `table_excluded_from_snapshot` (a table snapshot validation left out
because it has no explicit primary key or is not InnoDB — a fresh snapshot
excludes it again, so the fix is on the source's DDL), `no_resolver`,
`unhandled_row_event`, `row_map_failed` (a rows event with at least one row
that could not be mapped to the table's columns: a `CHAR`/`VARCHAR` value that
is not valid UTF-8 and cannot be converted, because the column's character set
is not one that is converted (only `latin1` is), or because an old schema
snapshot never recorded the column's character set; the other rows of the event are
indexed, the event is counted once however many of its rows were dropped, and
reading the binlogs again drops the same rows), and `statement_format_dml` (a STATEMENT/MIXED-format DML whose row image is not in
the binlog — requires `binlog_format=ROW`). Routine skips of system schemas
the snapshot deliberately excludes (e.g. RDS's `mysql.rds_heartbeat2`) are
**not** counted.

For `statement_format_dml` and the table-attributed reasons above the daemon
also stamps the most recent drop's
**attribution** — binlog file:pos, and for statement DML the statement keyword
and connection id, enough
to hunt the offending client without ever storing the statement text (it embeds
row values). The DEGRADED block then adds a `Last drop:` line, e.g.
`Last drop:       binlog.000042:99012 (UPDATE, connection id 55)`.

In the daemon log, each skip still emits its per-event `WARN`; after 100
**consecutive** skipped events one `ERROR` with remediation is emitted (once
per degraded episode — it re-arms when an event is captured again).

Under `--format json` the verdict is `stream.capture_health`:
`{"status": "ok"}` or `{"status": "degraded", "total_skipped": N,
"last_skip_at": "...", "skipped": {"<reason>": {"count": N, "last_at": "..."}}}`;
the key is omitted when the verdict is unknown. Attributed reasons additionally
carry `last_file`, `last_pos`, `last_statement_type`, `last_connection_id`
(omitted when absent). Table-attributed reasons also carry `tables` (capped, with
`tables_truncated` when more were skipped than are listed) and `last_detail`;
the verdict carries `explanation`, the rendered prose above. The
[web interface](console.md) serves the same payload from `GET /api/status`, with
one difference for a session whose data access is restricted (a data profile,
or per-role access rules): `tables` keeps only the names that session may read,
`tables_withheld` counts the rest, and the explanation is built from that
shorter list ("app.users and 2 tables outside your access"). The counts are
unchanged. The web interface's Overview screen shows an orange "Capture incomplete" box in
the same states, with a **Refresh schema snapshot** button for a monitored
server: it re-reads the source's column layout and restarts that server's
capture onto it (a schema snapshot is not a baseline — it records columns, not
data), reporting whether the stream actually reloaded.

An internal error inside that job is contained: the run is reported as failed
with the error, its stack goes to the daemon log, capture keeps running for
every other server, and the button works again rather than answering "already
running" forever. The report says which half broke, rather than hedging over
both. An error while reading the source's columns states that capture was not
touched, which is a fact and not a guess, because the restart is not reached
until after the columns are read. An error during the restart states that the
schema snapshot itself was taken and recorded, and that this server's capture
may now be stopped: open Manage servers and press Start if it is not running.
That second case is contained but not undone. While it lasts, that server can
also be missing from the daemon's list of active sources, so its index is not
archived or pruned on the rotation schedule until capture is started again.

### Sections in detail

**Indexed Files** — shows every row in `index_state`. The `BINTRAIL_ID` column identifies which DBTrail server instance indexed each file:

```
=== Indexed Files ===
FILE              STATUS     EVENTS  STARTED_AT           COMPLETED_AT         ERROR  BINTRAIL_ID
────              ──────     ──────  ──────────           ────────────         ─────  ───────────
binlog.000042     completed  12345   2026-02-19 10:00:00  2026-02-19 10:00:42  -      abc123de-0000-0000-0000-000000000001
binlog.000043     completed  8901    2026-02-19 10:00:43  2026-02-19 10:01:12  -      abc123de-0000-0000-0000-000000000001
binlog.000001     completed  999     2026-02-01 00:00:00  2026-02-01 00:05:00  -      -
```

Rows with `-` in `BINTRAIL_ID` were indexed before the server identity feature was introduced; their server of origin is unknown.

**Partitions** — shows each partition with its boundary and estimated row count:

```
=== Partitions ===
PARTITION     LESS_THAN           ROWS (est.)
─────────     ─────────           ───────────
p_2026021300    2026-02-13 01:00 UTC   142389
p_2026021301    2026-02-13 02:00 UTC   198234
...
p_future      MAXVALUE            0
Total events (est.): 987654
```

**Archives** (shown when `archive_state` contains data) — archive and S3 upload statistics:

```
=== Archives ===
  Total:  168 files (4.2 GB, 987654 rows)
  Local:  168
  S3:     168 (bucket: my-archive-bucket)
```

`S3: 0` means nothing has been uploaded yet. This section is loaded best-effort — if the `archive_state` table does not exist (older index databases created before the archiving feature), it is silently omitted.

**Restore Coverage** follows the Archives section: the earliest/latest indexed event, live + archived event totals, the **index size** on disk (`binlog_events`), and the schema-change count.

**Summary** (when `index_state` has rows) — groups files by server identity and aggregates counts:

```
=== Summary ===
Server abc123de-0000-0000-0000-000000000001
  Files:  12 completed, 0 in_progress, 0 failed
  Events: 986655 indexed

Server (unknown)
  Files:  1 completed, 0 in_progress, 0 failed
  Events: 999 indexed
```

Files with a NULL `bintrail_id` are grouped under `Server (unknown)`. This is common when a shared index database receives files from multiple DBTrail instances (e.g. one per replica), or when upgrading from a version predating the server identity feature.

The row counts in the partitions section are **estimates** from `information_schema.PARTITIONS.TABLE_ROWS`. InnoDB doesn't maintain exact row counts, so these are good approximations for capacity planning but not for exact totals. For turning these estimates into a disk forecast, see [Capacity Planning](./capacity.md).

**DuckDB extensions (this machine)** (printed by `bintrail status`, not by `bintrail-pg status`) says whether DuckDB's `spatial` extension file is on the machine where the command runs, and where it looked:

```
=== DuckDB extensions (this machine) ===
  spatial: not installed: looked for /home/dbtrail/.duckdb/extensions/v1.5.6/linux_arm64/spatial.duckdb_extension; folder from HOME
  The console's SQL page and the MCP sql tool load spatial for a statement that calls one of its ST_ functions, and the MySQL port for ST_Contains, ST_Within and ST_Intersects.
```

The folder is DuckDB's own layout, `<DuckDB version>/<platform>/`, under the first of these: the folder set by `duckdb-extension-dir` in `dbtrail.cnf` or `BINTRAIL_DUCKDB_EXTENSION_DIR` (an absolute path); `/var/lib/dbtrail-duckdb` on Linux, when that folder exists and is not a link (the installer for Linux servers makes it and puts the extension there; once it exists it is used even if the file is only in the home folder); `~/.duckdb/extensions` of the user running the command. The line ends by saying which one it used. The check reads only the last 512 bytes of the file, where DuckDB records the platform and the DuckDB version the extension was built for. It downloads nothing and loads nothing. A file built for another platform is reported as one that cannot be loaded, and so is one built for another DuckDB version, except for extensions on DuckDB's stable C API, whose version DuckDB compares by its own rules (the line says it was not compared). The JSON output carries the same result under `duckdb_extensions`. `bintrail doctor` prints the same finding as a line of its own (`DuckDB spatial extension`), as a pass when the file is there and a skipped line otherwise: the Passed or the Skipped count goes up by one, and the warning count and the exit code do not change. Both describe the machine and the user that ran the command, which is not always the machine that runs DBTrail.

---

## Full Lifecycle Diagram

```
bintrail init
    └── creates binlog_events (48 hourly partitions + p_future)
        creates schema_snapshots, index_state, stream_state

bintrail snapshot
    └── reads information_schema on source
        writes to schema_snapshots (snapshot_id N)

bintrail index / bintrail stream
    └── parses events → inserts into binlog_events partitions
        tracks progress in index_state / stream_state (with bintrail_id)

bintrail rotate --retain 7d [--archive-s3 s3://...]
    └── (optional) archives each partition to Parquet → uploads to S3
        records archive metadata in archive_state
        drops old partitions (instant metadata operation)
        auto-adds replacement future partitions (reorganize p_future)

bintrail status
    └── reads bintrail_servers, stream_state, index_state,
        information_schema.PARTITIONS, archive_state, schema_changes
        (and baseline Parquet with --baseline-dir)
        prints multi-section report incl. the stream-continuity verdict
        (--format json for machine-readable; --fail-on-gap to alert on loss,
        --fail-on-lag to alert on capture falling behind or stalling)

bintrail query [--archive-s3 s3://...]
    └── partition pruning: only reads relevant partitions
        pk_hash index: finds rows in microseconds
        merges with Parquet archives when --archive-s3 is given

bintrail recover
    └── generates reversal SQL from row_before / row_after
        → apply manually to source database
```

---

## Built-in Rotation in `bintrail up`

`bintrail up` runs a built-in rotation loop **by default**: every hour it drops index partitions older than 48 hours and keeps 3 future hourly partitions ready, so an unattended quickstart can never grow until the disk fills. The loop keeps at least `--rotate-add-future` future partitions, and never fewer than the hours until its next cycle (a `--rotate-interval` of 6h keeps 6). Unlike `bintrail rotate`, it does not add one back for every partition it drops. The settings are announced loudly at boot. Under `bintrail-console watch` (capture plus web interface in one daemon, with the same `--rotate-*` flags and env vars) the loop additionally covers every per-source database the control plane provisions (`bintrail_idx_<entry>`).

```sh
bintrail up ... --rotate-retain 90d        # keep more history
bintrail up ... --rotate-retain off        # disable entirely
BINTRAIL_ROTATE_RETAIN=7d bintrail up ...  # env form (also _INTERVAL, _ADD_FUTURE)
```

**Safety guards** (two, independent):

1. **Upgrade guard** — if you never set `--rotate-retain` (running on the implicit default) and the index holds history extending beyond *twice* its window that did **not** accumulate under that window, the loop refuses to drop it. Two shapes qualify: an index that records no window of its own (see below), which is one created before the record existed — the signature of a deployment that predates built-in rotation, holding more than 60 days — and an index that holds partitions older than its own record, which is one created empty and then filled from somewhere else (`restore-index` rebuilding it from the archives, `bintrail index` over old binlog files). Either way, an operator who never chose a retention must not lose that history to an upgrade or to the first cycle after a restore. It logs an Error each cycle until you choose: `--rotate-retain 48h` to confirm today's default, `30d` to keep the older one, a larger window to keep more, or `off`. An index that has simply been running under its own record never trips this guard, including after an outage longer than its window. While the guard holds, nothing is dropped and the index grows, and every surface that reports the window says so instead of presenting it as in force: the web interface's Index disk card (`rotation_paused`: no steady size, a warning with how long the free space lasts) and its Rotation card ("this server keeps everything"), the web interface's Checks report and the `up` / `watch` boot preflights (which say it as a fact, since they are the daemon), `bintrail doctor` without `--retain`, and `bintrail status` ("not dropped without a retention of your own", `retention.needs_explicit_retain` in JSON). The two commands run outside the daemon and cannot see its flags, so they state it as what a daemon with no retention of its own does; if yours runs with `--rotate-retain` or `BINTRAIL_ROTATE_RETAIN`, the guard is not consulted and `doctor --retain <that window>` grades the index over it. Saving a retention in the web interface is also a choice: it ends the guard, and the next cycle drops whatever is older.
2. **Archive guard**: whether the built-in loop archives depends on how each target was provisioned. When a target carries an S3 archive destination (the control plane sets this on the per-source databases it provisions), the loop itself archives each expired partition to S3 (and prunes the local staging copy after upload) before dropping it, the same as an explicit `rotate --archive-s3` run. When a target has **no** archive destination configured (the default boot index, or a BYO index with no archiving set by the control plane), the loop never archives on its own: it only drops-and-tops-up, and it defers to whatever *external* archiving flow it detects: if `archive_state` shows the index has *ever* been archived (e.g. your own `rotate --archive-dir` cron), the loop only drops partitions that are already archived, leaving partitions past retention but not yet archived for your cron (with a warning logged). An index with no archiving history at all (neither built-in nor external) rotates unconditionally (the bounded-volume quickstart behavior).

**Each index remembers the window it was created under.** When `init` (or `up`, `watch`, or the control plane provisioning a per-source database) creates an index, it records the built-in default in force at that moment (48 hours since the release that lowered it from 30 days) in the index's own `rotation_policy` table. While you set no retention yourself, the loop drops on **that** record, not on the running binary's default, so changing the default in a later release moves the indexes created from then on and never shortens the window an existing index has been running on.

An index created before this record existed carries none, and that absence is how the loop recognises it: it keeps 30 days, the default every such index ran under, and stays under the upgrade guard above. Whenever the window an index keeps differs from what a new index would start with, the daemon says so once per index, on that index's next rotation cycle (hourly by default).

The exemption from the upgrade guard is about the history, not about the record: an index created empty and then FILLED with older history (`restore-index` rebuilding it from the archives, or `bintrail index` over months of old binlog files) holds partitions older than its own record, so the guard still refuses to drop them until you choose a retention. Setting `--rotate-retain` (or `BINTRAIL_ROTATE_RETAIN`, or the web interface's rotation settings) overrides the record everywhere; an unreadable record falls back to the same 30 days and logs why.

If rotation makes no progress it should have — failing, deferring partitions to a stalled archiving flow, waiting on an S3 upload that does not complete, or any mix of these — for 3 consecutive cycles, the loop escalates to an explicit Error in the logs: the index is growing unbounded and needs attention. The explicit `bintrail rotate` command is unaffected by all of the above: it keeps its unguarded, operator-asked-for-it semantics.

### Early copies: the hours still in the index, copied to S3

Rotation archives an hour when it drops it, at the end of the retention. Until then the hour exists in one place: the index MySQL. If that volume is lost, the last 48 hours (by default) are lost with it, and the source may have purged the same binary logs by then.

So for a server with an archive destination in S3, each cycle of the built-in rotation under `bintrail-console watch` also copies every closed hour inside the retention to the same destination, soon after the hour closes. The hour stays in the index, and queries keep reading it from there. [`restore-index`](index-recovery.md) loads the copy of an hour that has no archive.

It is on by default. `--rotate-early-archive=false`, `BINTRAIL_ROTATE_EARLY_ARCHIVE=false` or `rotate-early-archive = false` in `dbtrail.cnf` turns it off. `bintrail up`, `bintrail-pg stream` and the `rotate` command do not write early copies.

**When an hour is copied.** Once capture is at least 10 minutes past the end of the hour: either the last change it indexed is that late, or it has since read everything its source had sent (so the last hour of a source with no writes is copied too). The clock alone decides nothing: a capture that is three hours behind copies the hours it has finished, not the ones it has yet to read. An index with no capture position (one filled by `bintrail index`) gets no early copies.

**Where it goes.** `early/source=<bintrail_id>/date=YYYY-MM-DD/hour=HH/events.parquet`, under the destination's prefix, beside the `bintrail_id=...` folders. The file has the same format as an archive. The different path is on purpose: an early copy is not an archive, `archive_state` does not record it, and no query, `archive reconcile` or `upload` reads it. The index records what each copy held in its own `early_archive_state` table, which the first cycle that writes a copy creates.

**A copy can fall behind its hour.** Rows reach an hour after it closes: a transaction that ran past the end of the hour commits, a capture that catches up writes old rows, a capture that restarts deletes what it indexed after its saved position and indexes it again. No waiting time covers a transaction that stays open for hours, so the copy is not delayed for it. Instead every cycle compares each copied hour with what its copy recorded, the row count and the highest event ID (the comparison [the drop makes](#a-partition-that-changes-after-it-was-archived), with the same blind spot), and writes the copy again when they differ. A copy is therefore behind by one cycle at most (one hour by default). An hour that no longer holds any row has its copy removed.

**At the retention** nothing changes: the hour is archived, uploaded and dropped as it is without early copies, and its early copy is then deleted. A copy left behind (a delete that failed, or early copies turned off while hours were copied) is removed when its hour is dropped, and `restore-index` ignores the early copy of an hour that has an archive.

**What it costs.** One more Parquet file per server per hour in the bucket for the length of the retention (about as much again as the archives of the last 48 hours), one upload per hour, one more for each hour that receives late rows, and one count of each partition inside the retention per cycle (about 0.25 seconds per million rows on the test machine named above). The first cycle after an upgrade has every hour inside the retention to copy: a cycle writes at most 12 copies, newest hour first, and the next ones write the rest.

**What a failure does.** A copy that cannot be written or uploaded is logged as a warning and tried again by the next cycle. It does not stop the drops or the new partitions, and it does not count toward the "no progress" error below, which is about an index that grows. The `rotation complete` line of each cycle carries `early_copies_written`, `early_copies_failed` and `early_copies_waiting`.

## One Rotation at a Time

Everything that rotates an index takes the same lock first, so two of them never work on one index at once: the built-in loop of `bintrail up`, `bintrail-console watch` and `bintrail-pg stream`, `bintrail rotate` (one-shot or `--daemon`), and `bintrail archive reconcile` with `--repair` or `--prune`. Without it, two rotations could archive the same partition into the same staging file, or one could drop a partition against an S3 copy the other had just replaced with a smaller one.

The lock covers one index database, whichever sources archive into it: a dropped partition belongs to the whole `binlog_events` table. Two index databases never wait for each other. It is a named lock on the index server (`GET_LOCK`), which needs no privilege. Its name is `bintrail_rotate_` followed by the first 40 hex characters of the SHA-256 of the lowercased database name, so an operator can find the holder with `SELECT IS_USED_LOCK('<name>')`. The index server frees it when the holder's connection closes, so a rotation that crashes leaves nothing to clean up.

When the lock is taken:

- the **built-in loop** skips that index for this cycle, logs a warning, and tries again on its next tick. The skip counts as a step left undone, so a lock that is never released reaches the loop's escalation after 3 cycles;
- **`bintrail rotate`** waits up to 2 minutes, then exits non-zero without changing anything. The message names the index connection that holds the lock, and its user and host when your account can see that session in the process list. Under `--daemon` the cycle logs that error and the next one tries again;
- **`archive reconcile --repair` / `--prune`** waits the same way. It takes the lock before it scans, so the files it reads and the rows it writes describe the same state; while it scans a large S3 archive, no rotation of that index runs (the loop skips its cycles, `rotate` waits). A dry run (neither flag) takes no lock.

A rotation checks that it still holds the lock before each `DROP PARTITION`, before discarding a stale archive, and before each S3 upload; a repair or prune checks before each row it writes. If its lock connection died, it stops there with an error. A step already running when the connection dies, such as an archive file being written or an upload, finishes.

The lock only protects an index whose rotators all run a release that takes it. A daemon from an older release next to a newer `bintrail rotate` still rotates without asking.

## Automating Rotation

In production, run `bintrail rotate` from an hourly cron job or systemd timer. A typical setup:

```sh
# Maintain a 30-day rolling window: drop old partitions and auto-add the same count back
bintrail rotate \
  --index-dsn "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --retain 720h
```

`--retain` automatically replaces every dropped partition with a new future hourly partition, keeping the total partition count constant. If you also want extra future partitions beyond the replacements (e.g. 48 hours of extra headroom), use `--add-future`:

```sh
bintrail rotate \
  --index-dsn "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --retain 720h \
  --add-future 48   # adds 720 replacements + 48 extras = 768 new partitions total
```

To archive partitions to S3 before dropping:

```sh
bintrail rotate \
  --index-dsn         "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --retain            720h \
  --archive-dir       /tmp/rotate-staging \
  --archive-s3        s3://my-bintrail-archives/events/ \
  --archive-s3-region us-east-1
```

To drop without adding anything back — useful when disk is critically full — use `--no-replace`:

```sh
bintrail rotate \
  --index-dsn "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --retain 720h \
  --no-replace
```

**Daemon mode** — instead of cron, `rotate` can run continuously and repeat on a schedule until `SIGINT`/`SIGTERM`:

```sh
bintrail rotate \
  --index-dsn "user:pass@tcp(127.0.0.1:3306)/binlog_index" \
  --retain 720h \
  --daemon \
  --interval 1h   # default 1h
```

This is the standalone equivalent of the rotation loop that `bintrail up` / `bintrail-console watch` run built-in — use it when you rotate a BYO index on a process separate from streaming.

Schedule the timer to run once per hour. The drop operation is instant, but `REORGANIZE PARTITION` on a partition containing data does a full table scan of `p_future` to redistribute rows — if your `p_future` is empty (because you add future partitions frequently), the reorganize is also instant.

## Baseline staleness

With `--baseline-dir`, `bintrail status` grades every baseline snapshot
against the oldest available delta coverage — the oldest **live partition**
hour (partition existence is coverage, even if the hour recorded no writes)
extended backwards by archives:
`ok`, `aging` (the snapshot is older than 80% of the coverage span — the
restore window is shrinking), `broken` (the anchor predates coverage —
full-table reconstruct through that window is impossible), or `unknown`
(the floor could not be evaluated — never reported as a false `ok`). A table whose
**newest** snapshot is broken trips a loud banner, and the JSON output
carries per-baseline `staleness` plus a top-level `baseline_staleness`.
The `watch` daemon's webhook channel sends a critical `baseline_stale`
event on the transition into broken (see
[Alerts](https://www.dbtrail.com/docs/monitoring/alerts/#webhook)). The fix is always the
same: take a fresh baseline (`bintrail dump` + `bintrail baseline`).

**Renamed tables**: retention never deletes a table's newest snapshot, so a
table that was renamed (or that an older build wrote under a made-up name)
keeps its last copy under the old name, and that copy turns `broken` once the
index no longer reaches back to it. That copy keeps its own `broken` row, but
it does not set the banner, the `baseline_staleness` field, the console's
Snapshots headline or the `baseline_stale` webhook alert. The old name counts
as replaced only when its last snapshot also held other tables of the same
database and the first newer snapshot that holds all of those other tables
also holds a table of that database the old snapshot did not have. A newer
snapshot of other databases only, or of just some of the tables, is not
enough: the table keeps being graded. So does a table dropped at the source
with no new table beside it in that snapshot (a table created later does not
count), because from the snapshots alone that looks the same as a snapshot
that left it out on purpose.

**How each snapshot was locked**: the `POINT_IN_TIME` column says whether the
table's rows were read at one point in time (`snapshot_lock` in JSON):
`consistent`, `unknown`, or `⚠ different points-in-time` (`torn` in JSON, a
read with no locks). `unknown` is a
snapshot that does not say, which is every snapshot taken before this was
recorded. A snapshot updated from the recorded changes inherits the answer of
the snapshot it was built from. Under the table, status counts the tables
whose newest snapshot was read with no locks, and the ones whose newest
snapshot does not say. See
[dump-and-baseline.md](dump-and-baseline.md#the-snapshot-records-how-it-was-locked).

**Tables with table deltas**: when backups are updated on a schedule, a
table's file is carried forward and its changes go into small files beside
it. A restore of that table reads events from where that chain of files
**started**, which is earlier than the snapshot folder's time, by up to a
day. The verdict is graded on that instant, the same one `reconstruct`
reads from. The `READS_FROM` column shows it (`-` when it is the snapshot's
own time), and the JSON output carries it as `reads_from`.

```
SNAPSHOT             DATABASE  TABLE   ...  READS_FROM           STALENESS
2026-09-27 12:00:00  shop      orders  ...  2026-09-27 02:00:00  ⚠ broken
2026-09-27 12:00:00  shop      users   ...  -                    ok
2026-09-27 12:00:00  shop      half    ...  unreadable           unknown
```

When the files beside a table are damaged or cannot be read, `READS_FROM`
says `unreadable` (`reads_from_unknown: true` in JSON) and the table grades
`unknown`, never `ok` and never `aging`: both of those say the window is
covered, and where the window starts is not known. One exception: a snapshot
folder that is already older than coverage is `broken` whatever its chain
says, because a chain never starts after its folder. A full snapshot of the
table replaces the damaged files. The `watch` daemon treats such a server
like one it cannot evaluate: it logs a warning, sends no alert on a guess,
and does not resolve a standing `baseline_stale` alert. A table that is
past coverage still alerts, whatever could not be read for the table beside
it.

A chain of deltas lives for up to 24 hours before the table is written whole
again. The `watch` daemon also writes a table whole when the start of its
chain comes close to the oldest hour the index keeps: inside the last fifth of
the retention, or less than an hour plus one refresh interval above it. The
second applies only once rotation is within that distance of dropping the
oldest hour, so not on an index younger than its retention. It does this on a
quiet server too, where nothing was indexed, so a snapshot the
daemon keeps up to date reads at most `aging`, and only until its next refresh.

A `bintrail baseline refresh` run by hand or from cron has only the 24 hour
rule. With it, the start of a chain can reach the oldest hour the index keeps
(a retention of 24 hours or less, or a server with no writes), and the verdict
then reads `aging` or `broken` until the table is next written whole.

**Indexes capturing more than one source**: live partitions are shared by
every source, so the live floor needs no attribution — but archived
partitions are per-source, and a baseline snapshot carries no source
identity. On a multi-source index the archives therefore do **not** extend
the floor, and any snapshot older than the oldest live partition grades
`unknown` instead of `ok` or `broken`: claiming one source's archive
coverage for another would hide a genuinely broken restore window, and
declaring it broken would page you over archives that are perfectly fine.
The `watch` daemon reports those servers as *cannot be evaluated* (rate
limited to one warning per day) and — deliberately — never resolves a
standing `baseline_stale` alert on that basis. The way to get a graded
verdict is to keep one source per index database.

Do **not** read reconstruct's gap check as the source-exact fallback: its
planner classifies an hour as covered when *any* source archived it
(`archive_state` is scanned unscoped), so on a multi-source index it can
pass a window the graded source does not actually have. The honest check
there is to restore into a scratch target and compare — see
[drill.md](drill.md).
