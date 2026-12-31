# Analytics with DuckDB

DBTrail keeps an analytical copy of your MySQL tables as plain Parquet, on disk
or in S3, a few minutes behind the source. You query it with DuckDB, or with
any engine that reads Parquet. The primary never sees those queries.

This page is the way in. It links to the reference pages for each step.

```
 your MySQL ──binlog──▶ bintrail ──▶ Parquet in your bucket ──▶ DuckDB · Athena · Spark · Trino
 (nothing installed)    (one daemon)  (snapshots + history)      (your process, your machine)
```

## Why a separate copy

Row stores answer "what is this order now" fast. Reports ask a different kind
of question: revenue by month over three years, churn after a price change.
Asked on the primary, those queries pay in the currency your application needs:

- a full scan pushes the working set out of the buffer pool,
- a long read holds back purge,
- a big `GROUP BY` spills temporary tables to disk.

A read replica keeps them off the primary. But it is one more MySQL to pay for
and patch, it answers at MySQL speed, and it only knows the present.

DBTrail's copy is files. Nothing to patch, columnar and compressed, and it keeps
every version of every row next to the current state.

## How the copy stays current

1. **One full copy.** The first snapshot is a mydumper dump converted to
   Parquet, one file per table. This is the only time the source's tables are
   read in full. It is point-consistent by default, and the lock modes and the
   privileges they need are in
   [Dump & Baseline](dump-and-baseline.md#cross-table-consistency).
2. **Then only the binary log.** DBTrail connects the way a replica does and
   records every row change, before and after, in its index. Nothing is
   installed on the database host, which is why RDS and Aurora work.
3. **Folds, on your schedule.** Each scheduled run takes the newest snapshot,
   applies the changes recorded since, and publishes the result as a new
   snapshot. It never connects to the source. A table that did not change is
   carried forward as it is. A table that changed keeps its file, and the run
   writes only the rows it changed beside it (see [Table deltas](#table-deltas)).

The schedule is set per server on the **Snapshots** page of the web interface.
It can be as often as every 5 minutes or as rare as once a day. A new server
gets every 5 minutes once its first snapshot is taken; one with an S3
location also sends a snapshot there every 24 hours. The interval is
the ceiling on how fresh a report can be: at `5m` a dashboard sees this
morning; at `1d` it sees yesterday. The SQL port answers from the same
snapshots in its fast mode. In its fresh mode, the default (each server's
choice is on its Snapshots page, `SQL_FRESH` decides for every server), it
also reads what capture has indexed since each table's snapshot, so it
answers about as far behind as capture, usually seconds, for some memory and
speed (see [No maximum copy age](time-travel-sql.md#no-maximum-copy-age)). From the
command line, the same fold is
`bintrail baseline refresh`, and `bintrail-console watch
--baseline-refresh-interval` runs it from the daemon. See
[Refreshing on a schedule](dump-and-baseline.md#refreshing-on-a-schedule).

Some changes cannot be folded. A column added, dropped, retyped or given another character set,
or a `TRUNCATE`, `DROP` or `RENAME` in the window, refuses the table, and so does a
capture gap. So does an `ALTER TABLE` that drops, truncates, exchanges or
converts a partition, or discards or imports a tablespace, and a MariaDB
`ALTER IGNORE TABLE` that adds a unique key or changes a column: it changes rows
without writing them to the binary log, and the columns stay the same
([#2632](https://github.com/dbtrail/dbtrail/issues/2632),
[#2640](https://github.com/dbtrail/dbtrail/issues/2640)). An `EXCHANGE
PARTITION` refuses both tables. On a server with a schedule on the Snapshots
page, such a refused table is read again alone from the source, and the next
snapshot holds every table at one point; when that cannot be done, or does
not work, the full read that cures it reads the whole server, at most once a
day ([When DBTrail reads your whole database](full-reads.md#every-case)). A
failed update falls back to that full read at the same slot when the daemon
may take one. A run publishes all of its
tables or none, so a snapshot never mixes two points in time.

## Querying with DuckDB

A `views.sql` file turns the snapshots into tables with plain names. There are
two ways to get one:

- **Web interface:** **Snapshots → Download**, open **Use it where it lives**, then **Download a DuckDB schema**.
- **Command line:**

  ```sh
  bintrail views --baseline-dir /data/baselines --out views.sql
  # or, for snapshots in S3:
  bintrail views --baseline-s3 s3://your-bucket/baselines/ --out views.sql
  ```

Then open it with your own DuckDB:

```sh
duckdb -init views.sql lake.db
```

```sql
SELECT status, count(*) FROM shop.orders GROUP BY 1;
```

Each table in the newest snapshot is a view with the table's own name, in a
schema with the source schema's name: `shop.orders`. A name DuckDB cannot read
bare is quoted: `demo."order.items"`.

**The views follow the newest snapshot.** A file generated once keeps up with
the schedule on its own: locally through the `current/` pointer, on S3 through
the `_NEWEST` object each upload writes at the root, which names the newest
snapshot (a root with no `_NEWEST` yet is listed for the newest `_SUCCESS`
marker instead, which is much slower). Nothing needs to be regenerated after
each refresh. Two forms stay pinned to one snapshot on purpose:

- a file generated with `--pin-snapshot`, for reproducible analysis at a fixed
  instant;
- the `views.sql` published next to each snapshot.

What does not follow is which views exist and how each `DECIMAL` column is
read. Both come from the snapshot named in the file's header, so generate the
file again after a table is added or dropped, or a column changes type.

**The file holds no credentials.** S3 is read through your AWS credential
chain, so the file is safe to share or commit. The S3 secret it creates lasts
one DuckDB session, so run the file again (`.read views.sql`) in each session
that reads S3.

**Opening it from outside AWS takes a few seconds on DuckDB 1.5 or newer.**
Creating the views reads a little of every file they name, and over the
internet each read is a round trip. The file reads them all at once: about 9 s
from a laptop for a 17-table snapshot (6 s for a file pinned with
`--pin-snapshot`). Older DuckDB versions read them one after another, close to
a minute. Details and numbers:
[Opening the file from outside AWS](parquet-debugging.md#opening-the-file-from-outside-aws).

**The web interface does not run the file.** Your DuckDB runs it, in your
process, on your machine: a laptop, a notebook, the box your BI tool runs on.
To put a reporting tool such as Metabase in front of the copy, see
[Dashboards](dashboards.md).

### The change history, too

With `--include-events` (or **Include the change log** in the web interface),
the file adds an `events` view over every archived row change. The table
views are the tables as of the newest snapshot. `events` is what happened to
them, row by row, with before and after images.

The change log is opt-in because defining that view opens one Parquet footer
per archived file, a cost that grows with the archive. If the first row takes
long to arrive, see the notes on `bintrail archive reconcile` in the
[DBA guide](guide.md#scenario-o-feed-a-reporting-engine-without-touching-production).

### Several servers in one session

Each file above puts its views in the session's own database, so a second
server's file would replace the first one's `shop.orders` without an error.
To read several servers in one DuckDB session, generate one file per server
with `--database` set to a name for that server:

```sh
bintrail views --baseline-dir /data/baselines/east --database east --output east.sql
bintrail views --baseline-dir /data/baselines/west --database west --output west.sql
```

`--baseline-dir` is each server's own snapshot folder (its **Local folder**
on the Snapshots page), or `--baseline-s3` for its S3 location. The name is
yours to choose: lowercase letters, digits and underscore. Load both files
and name each table with three parts, `<database>.<schema>.<table>`:

```sh
duckdb
```

```sql
.read east.sql
.read west.sql

-- a row of one server next to the same row of the other
SELECT e.id, e.total AS east_total, w.total AS west_total
FROM east.shop.orders e JOIN west.shop.orders w USING (id);

-- servers that hold the same table (shards): one total over all of them
SELECT server, count(*) AS orders, sum(total) AS total
FROM (
  SELECT 'east' AS server, * FROM east.shop.orders
  UNION ALL BY NAME
  SELECT 'west' AS server, * FROM west.shop.orders
)
GROUP BY 1;
```

What to know:

- **Each server's snapshot has its own age.** The servers are copied
  separately, so a join across them is not one instant. The header of each
  file names the snapshot it was generated from.
- **`UNION ALL BY NAME` does not stop on a difference between servers.** A
  column one server lacks is filled with `NULL`. A column whose type differs
  is read as a type that holds both: `INT` and `BIGINT` become `BIGINT`, and
  a `DECIMAL` beside a `VARCHAR` becomes text, with no error (DuckDB 1.5.6).
  Compare the tables' columns first when a total has to be exact.
- **With `--include-events`**, each server's change history is
  `<database>.events`.
- **This runs in your DuckDB, not through DBTrail's ports.** The MySQL and
  PostgreSQL ports answer a statement from one server's copy. The web
  interface's SQL page can read another server's tables in the same
  statement, with the same three-part names:
  [Tables of another server in the same statement](console.md#tables-of-another-server-in-the-same-statement).

Run on 2026-12-31 against two MySQL 8.4 servers with the same `shop` schema
and different rows, DuckDB 1.5.6: the statements above answered with each
server's own rows.

## The files

Everything DBTrail writes for analytics is plain Parquet: no catalog, no table
format, nothing that needs DBTrail running to be read.

Text in the files is UTF-8, whatever the column's character set on the source.
A `latin1` column is converted as MySQL converts it (MySQL's `latin1` is
Windows-1252), so `café` reads as `café` in any engine, and a restore with
`reconstruct --output-format mydumper` writes the `latin1` bytes back.
mydumper 1.0.3 with its stock `/etc/mydumper.cnf` heads every file with
`SET NAMES utf8mb4` on MySQL 8 and MariaDB 11 and 12, yet some of its threads
write a `latin1` table's rows as the stored bytes and others as UTF-8, so each
dump file is read by its rows, not by its header: a value that is not UTF-8,
or that holds a character `latin1` does not have, marks the file as stored
bytes. One case cannot be told from the bytes: a `latin1` column that already
holds UTF-8 bytes of `latin1` characters (`Ã©` stored as `C3 A9`), in a file
with no other value that settles it, is read as `é`. Other character sets that are not UTF-8 (`cp1250`, `sjis`,
`gbk`, ...) are not converted: a table that holds non-ASCII text in such a
column cannot be read from the copy (DuckDB refuses the file), and with Engine
Routing MySQL answers its statements. The full read says so when it writes such
a file, with a warning naming the table and the column.

**Snapshots**, one folder per moment, because a snapshot is read whole:

```
<baselines>/<timestamp>/<schema>/<table>.parquet
```

**Change history**, one Parquet file per archived hour, Hive-partitioned
(`key=value` folders by server, date and hour), so a filter on those keys skips
whole folders without opening a file:

```sql
SELECT count(*)
FROM read_parquet('s3://your-bucket/archive/**/*.parquet', hive_partitioning = true)
WHERE event_date = '2026-09-18' AND event_hour = 14;
```

The exact layout is in [Rotation & Status](rotation-and-status.md#archiving-partitions-to-parquet)
and the [Parquet reference](parquet-debugging.md).

### Table deltas

By default, a refresh does not rewrite a table that changed. It keeps the
table file and writes one small pair of files beside it, `.posdel` (the rows it
replaced or removed) and `.upserts` (the rows it changed or added):

```
<snapshot>/<schema>/<table>.parquet
<snapshot>/<schema>/<table>.000001.posdel
<snapshot>/<schema>/<table>.000001.upserts
```

This keeps each refresh proportional to what changed, not to the size of the
table. The table views apply the chain for you. **An engine reading the
table file by itself, without the views, sees the table as of the start of
the chain.** It has to apply the `.posdel` and `.upserts` files itself. The
merge rule is in [Dump & Baseline](dump-and-baseline.md#refreshing-on-a-schedule).

### Rows deleted at the source

A purge (`pt-archiver --purge`, a nightly `DELETE` of old rows) takes rows out
of the source, and the next refresh takes them out of the copy: the copy equals the
source. To keep answering reports over those rows, run the refresh with
`--keep-deleted-rows`:

```sh
bintrail baseline refresh --index-dsn "$INDEX_DSN" --baseline-dir /var/lib/bintrail/baselines \
  --keep-deleted-rows
```

Each run then also writes every row its window deleted, as it was when it was
deleted, to a Parquet file outside the snapshots:

```
<baseline-dir>/_kept/<schema>/<table>/<snapshot>.kept
```

The tables and their views do not change. `bintrail views` adds, for each table
that has kept rows, a table macro beside its view:

```sql
SELECT count(*), sum(total) FROM shop.orders;                      -- as MySQL has it now
SELECT count(*), sum(total) FROM shop.orders_since('2026-01-01');  -- nothing deleted since then is missing
```

`orders_since(X)` is the table as it was at X plus every row inserted or
changed since, with no delete applied. It holds one row per primary key: the
table's own row where the key is in the table now, otherwise the row as it was
when it was deleted. X is read in the session's time zone unless it carries its
own (`'2026-01-01 00:00:00+00'`).

What to know before relying on it:

- **It keeps what a refresh run with the option saw deleted.** With this
  command, rows deleted before the first such run are not there, so X reaches
  back to that run at most; the daemon, below, also brings the older ones. What was deleted between the last refresh and a full read of the table
  is taken from the history by the next refresh, if the history still has it.
- **Every delete counts, not only the purge's.** The binary log does not say
  which program deleted a row, so a row the application deleted after X shows
  too.
- **A purge run with binary logging off is invisible.** pt-archiver's DSN
  option `b` sets `SQL_LOG_BIN=0`; DBTrail never sees those deletes, the copy
  keeps the rows until the table's next full read, and nothing is kept.
- **A row whose primary key was changed** is in the table under its new key
  only.
- **The table needs a primary key**, as a refresh does.
- **A table whose columns changed keeps its deleted rows.** They are read with
  the columns the table has now. A renamed column has its new name in the rows
  deleted before the rename too, a column added later is NULL in the rows
  deleted before it existed, and a dropped one is gone. When a change makes
  DBTrail read the table in full instead (a type a refresh cannot convert), a
  column renamed by that same change is NULL in the rows deleted earlier.
- The kept rows are never removed by DBTrail on its own. The daemon erases rows
  [by request](#erase-a-kept-row-for-good).
- **Small files are joined.** Each refresh that sees a delete adds one file per
  table. Once a table has 24 files under 32 MB, the next refresh joins them
  into one named after the first and the last (`<first>_<last>.kept`).
- Generate the views file again after a table's first kept rows; a table with
  none has no macro there.
- **On PostgreSQL**, a column renamed in a time no refresh kept is followed by
  its number in the snapshots of that time. When those are gone, or the rows
  come from before the option was on, the value under the old name is NULL.

**In the daemon.** `bintrail-console watch --baseline-keep-deleted-rows` (or
`baseline-keep-deleted-rows = true` in `dbtrail.cnf`,
`BINTRAIL_BASELINE_KEEP_DELETED_ROWS=true`) does the same in every scheduled
refresh, for each server whose snapshots go to S3. The kept
rows are written beside the local snapshots and sent to the bucket after each
refresh, under the same names:

```
s3://<bucket>/<snapshots prefix>/_kept/<schema>/<table>/<snapshot>.kept
```

`bintrail views --baseline-s3 s3://<bucket>/<snapshots prefix>` writes the
`_since` macros over the bucket's files. The cleanup of old snapshots, local or
in the bucket, never removes kept rows.

- **A server with no S3 destination keeps nothing.** Its local snapshots are
  removed by age and go with the machine, and the rows a purge deleted are
  wanted for longer than that.
- **Rows deleted before the option was on are brought too**, as far back as
  the history goes: the index (48 hours by default) and, where the server has
  an [archive in S3](upload.md), the hours archived there. After the
  first refresh with the option on, the daemon reads the history beside the
  refreshes, one day back per step from the newest, and each step reaches the
  bucket as it ends, so `orders_since(X)` reaches further back while the work
  goes on. It stops at the first hour the history does not have, or where
  capture lost changes, and logs the time it got to and why it stopped there.
- **A new volume, or the machine that takes over capture, first brings the
  kept rows from the bucket.** Until it has, a refresh keeps none of the rows
  it deletes and logs a warning; those deletes are then missing from the kept
  rows.
- A refresh that cannot reach the bucket keeps its rows locally and the next
  one sends them.
- When a key is deleted, inserted again and deleted again, the earlier file
  that held it is written again without it under a new name
  (`<first snapshot>~<snapshot>.kept`), and the old one is removed from the
  folder and from the bucket. A joined file replaces its parts the same way.
  The new file is sent before the old ones are removed, so a views file that
  reads the bucket in the seconds between the two can see those rows twice.
  SQL on the copy, below, tells the old file from the new by its name.

**In SQL on the copy.** On such a server the same macro works in every place
that runs SQL on the copy, with no views file: the MySQL and PostgreSQL ports,
the SQL page of the web interface and MCP's `sql` tool.

```sql
SELECT count(*), sum(total) FROM shop.orders_since('2026-01-01');
```

- **It is answered by the copy, never by MySQL.** With Engine Routing on, a
  statement that calls it right after `FROM` or `JOIN` goes to the copy alone,
  and what the copy cannot answer is refused with the reason. After a comma in
  the `FROM` list, or in a prepared statement on a routed connection, the port
  does not see it and MySQL answers with a syntax error: write it with `JOIN`,
  or add the
  [copy hint](time-travel-sql.md#the-copy-for-one-statement-dbtrail_copy).
- **On the PostgreSQL port** the copy answers it too, after a comma and in a
  prepared statement as well, and inside a transaction block. Nothing of it is
  sent to PostgreSQL. After an `ALTER TABLE` it is refused until the table's
  next snapshot has the new columns.
- **It is as current as the connection's other answers.** In fast mode it reads
  the last snapshot. In fresh mode it also has the rows inserted and changed
  since. A row deleted since the last snapshot shows as that snapshot has it,
  so a purge that is running now takes nothing out of the report; a row both
  inserted and deleted since is not there until the next refresh, and the
  answer says so (`SHOW WARNINGS` on the port).
- **It says from when deleted rows are saved.** DBTrail records the snapshot
  from which every delete was kept. When X is before that, or X is not a plain
  date, the answer carries a note with that time. When a refresh
  could not keep a table's deletes (the option was off, the bucket could not be
  read, the table was read again in full), the next one takes them from the
  history, up to 48 hours back. When that fails, or the time is longer, the
  record starts again there for every table of the server, the daemon's log
  says so, and the daemon reads the time before from the history as above.
- A table with no deleted row yet is read as it is, and a server that saves
  none refuses the statement and says what it takes.
- What the server [hides](console.md) stays hidden: a hidden column is not in
  the deleted rows either, and a table whose key is hidden has no macro.
- **One server at a time.** It does not read the deleted rows of another server
  (`<server>.<schema>.<table>_since`) or of a server group.
- A router on another machine with
  [a copy of its own](time-travel-sql.md#a-router-on-another-machine-with-a-copy-of-its-own)
  does not bring the kept rows there yet, so it refuses the statement.

### Erase a kept row for good

A person who asks to be forgotten has to leave the kept rows too. On the
machine of the daemon, by primary key or by the value of a column:

```sh
bintrail-console snapshot erase-deleted-rows shop shop.customers --key 1042
bintrail-console snapshot erase-deleted-rows shop shop.orders --where customer_id=1042
```

It counts the rows, asks, and removes them from the folder and from the bucket
(`--yes` does not ask). Values are compared as text, and with several `--where`
every one has to match. A primary key of several columns is written with a `|`
between the values.

- **They do not come back.** The history still has the deletes, and a later
  refresh can read it again, so each erased key goes on a list beside the
  table's kept rows (`_erased`, the key's SHA-256 and the time) and no row of it
  deleted before that time is kept again. The same key inserted and deleted
  later is another row.
- **It erases the kept rows alone.** The change history has the row until the
  index's retention passes, and the archive in S3 for as long as you keep it;
  a snapshot taken while the row was in the table has it until that snapshot is
  removed. In a bucket with versioning on, S3 keeps the earlier version of a
  file that was replaced.
- A row that is still in the table at the source is not touched: delete it
  there first, wait for a refresh, then erase it.

On a 200,000-row table with 74,844 kept rows, `orders_since` over the whole
table took 0.04 s on a 4-core machine, against 0.02 s for the table alone
(median of 5 runs; a local disk).

## Other engines

Which files to point another engine at depends on the question.

- **The tables as they are now: the Iceberg export.** `bintrail export iceberg`
  writes each source table as an Apache Iceberg table and appends only what
  changed since its last run. With `--catalog glue` the tables are registered
  in the AWS Glue Data Catalog, where Athena, Spark, Trino and Snowflake find
  them by name. The recipes per engine are in
  [Iceberg export: Reading the tables](iceberg-export.md#reading-the-tables).
  The snapshot files are not a substitute: with table deltas on (the default),
  a table's file is the table as of the start of its chain, and an engine that
  reads it alone gets older rows without an error (see
  [Table deltas](#table-deltas) above).
- **What changed, and when: the change history.** Plain Parquet, one file per
  archived hour, read as it is written. The recipes below were checked with
  Athena engine version 3 and Spark 3.5.5. Each row is one change: the event
  type (`1` insert, `2` update, `3` delete), the key, and the row before and
  after as JSON text. The columns are listed in the
  [Parquet reference](parquet-debugging.md#parquet-column-schema).

### Change history in Athena

An external table over the archive prefix, with partition projection so
Athena works out the folders from the query instead of from a crawler or
`MSCK REPAIR TABLE`:

```sql
CREATE EXTERNAL TABLE bintrail_history.events (
  event_id bigint, binlog_file string, start_pos bigint, end_pos bigint,
  event_timestamp timestamp, gtid string, connection_id bigint,
  schema_name string, table_name string, event_type int, pk_values string,
  changed_columns string, row_before string, row_after string,
  schema_version int, query_text string, query_hash string, commit_ts_us bigint)
PARTITIONED BY (bintrail_id string, event_date string, event_hour int)
STORED AS PARQUET
LOCATION 's3://your-bucket/archive/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.bintrail_id.type' = 'injected',
  'projection.event_date.type' = 'date',
  'projection.event_date.format' = 'yyyy-MM-dd',
  'projection.event_date.range' = '2026-01-01,NOW',
  'projection.event_hour.type' = 'integer',
  'projection.event_hour.range' = '0,23',
  'projection.event_hour.digits' = '2',
  'storage.location.template' = 's3://your-bucket/archive/bintrail_id=${bintrail_id}/event_date=${event_date}/event_hour=${event_hour}/');

SELECT event_timestamp, event_type, pk_values,
       json_extract_scalar(row_after, '$.status') AS status
FROM bintrail_history.events
WHERE bintrail_id = '<server id>'
  AND event_date = '2026-10-25' AND event_hour = 22
  AND schema_name = 'shop' AND table_name = 'orders'
ORDER BY event_id;
```

- **`injected` makes the server id mandatory.** Every query has to say
  `bintrail_id = '...'`, and Athena refuses one that does not. To query every
  server at once, list them instead:
  `'projection.bintrail_id.type' = 'enum'` and
  `'projection.bintrail_id.values' = '<id 1>,<id 2>'`. An id in the list with no
  files yet is fine. A server added later needs the list updated.
- **Start the date range at your oldest archive**, not before it: Athena
  considers every date in the range that the query does not rule out.
- **Filter on `event_date` and `event_hour`** to read only those folders.
  `event_timestamp` alone does not narrow the folders read.
- `start_pos`, `end_pos` and `commit_ts_us` are unsigned in the files; declared
  `bigint`, they read correctly.

### Change history in Spark

```python
events = (spark.read
          .option("basePath", "s3a://your-bucket/archive/")
          .parquet("s3a://your-bucket/archive/"))
events.where("event_date = '2026-10-25' AND event_hour = 22").show()
```

Spark finds the three folder columns on its own: `bintrail_id` as text,
`event_date` as a date, `event_hour` as a number. The unsigned columns
(`start_pos`, `end_pos`, `commit_ts_us`) come back as `decimal(20,0)`.
Reading `s3a://` needs the `hadoop-aws` package that matches Spark's Hadoop.

**Turn off Spark's vectorized Parquet reader for these files:**

```
spark.sql.parquet.enableVectorizedReader=false
```

Without it, Spark reads text columns wrong, without an error, in the archive
files and the snapshot files alike. bintrail writes text with the
`DELTA_LENGTH_BYTE_ARRAY` Parquet encoding, and Spark's vectorized reader loses
its place in such a column after a NULL. The next value comes back
with the start of the one after it glued on, or empty. In the check, a
`row_after` read as `{"id": 5, ...}{"id": 1, "big"` and the next row's as an
empty string. Seen with Spark 3.5.5 and 4.0.0. A MySQL table's snapshot
file writes its CHAR, VARCHAR, ENUM and SET columns with a dictionary when
their values repeat, but every other text column, and every text column of
the archive files, still uses `DELTA_LENGTH_BYTE_ARRAY`, so the setting is
needed for these files either way. DuckDB, Athena and Spark with
this setting read the same files correctly. Reads are slower with it, so for
the tables as they are now, read the Iceberg export instead: its files are
written with a different library and Spark reads them correctly with the
default reader.

### Others

ClickHouse's `s3()`, Trino, pandas and anything else that reads Parquet read
these files too; they were not run against them. Check a text column that
holds NULLs before relying on one: the Spark failure above produces no error,
only wrong text. Keep the table-deltas note in mind for the snapshot files.

## What it is not

Said in the same voice as the strengths. A copy you can trust is one whose
edges you know.

- **Not high availability.** Nothing fails over to the copy. An application
  that only reads these files does not depend on DBTrail being up. One that
  connects to the MySQL port with Engine Routing on does: while the router is
  down it gets connection errors on that port, with MySQL up and untouched.
  See [When the router stops](time-travel-sql.md#when-the-router-stops).
- **Not your backup.** History starts the day you install it. Keep your
  physical backups.
- **Minutes behind, not seconds, for the files.** The snapshot interval is
  your setting, 5 minutes at the shortest from the web interface. The SQL
  port's fresh mode (per server on the Snapshots page) also reads what capture has indexed
  since, usually seconds behind.
- **Blind to rows a foreign key cascades to.** On MariaDB, and on MySQL before
  9.6, the server deletes or updates the child rows of an `ON DELETE CASCADE`
  (or `ON UPDATE CASCADE`) itself and writes nothing for them to the binary
  log. The copy keeps those rows as they were until its next full read, so a
  count over a child table can include rows the source no longer has. Capture
  warns at startup when the source has such keys, and when a DDL adds one. On that source, give the
  schedule a full read (**Full read every** on the Snapshots page), and the
  copy is exact again after each one. Every other case in which DBTrail reads
  the whole database again is in [When DBTrail reads your whole database](full-reads.md).
- **The price of entry.** `binlog_format=ROW` and `binlog_row_image=FULL` on
  the source, and a primary key on every table you want refreshed.
  `bintrail doctor` checks the binlog settings and prints the fix.
- **Yours to operate.** One daemon, one MySQL for the index, and a directory or
  bucket for the files. One source per index.
- **Not a lakehouse.** No catalog, no table format, one MySQL per copy. Plain
  Parquet in your bucket, and `bintrail export iceberg` for the day you need
  more.

## Next

- [Install](install.md) and the [start page](https://www.dbtrail.com/docs/quickstart/)
- [Dump & Baseline](dump-and-baseline.md): the first copy and the refreshes, in full
- [Upload to S3](upload.md) and the [S3 IAM policy](s3-iam-policy.md)
- [Web interface](console.md): the Snapshots and MCP Server pages
- [Time-Travel SQL](time-travel-sql.md) and [Query & Recovery](query-and-recovery.md): the same data, used to look back and undo
