# Capacity Planning

How much memory and CPU the machine needs, how much disk the index MySQL needs, how to estimate it before you deploy, and how to monitor it afterwards.

This page covers the math; the *operation* of the index MySQL — provisioning the disk, watching it, backing it up — is the operator's responsibility, as spelled out in [SUPPORT.md](./SUPPORT.md). It applies to whatever MySQL 8.0+ your `--index-dsn` points at. (Want the index sized, monitored, and operated for you? That is what [DBTrail](https://dbtrail.com) is.)

## Memory and CPU: 16 GB and 4 cores minimum, 32 GB and 8 cores recommended

The machine that runs the stack (capture, the index MySQL and the router that answers SQL) needs **at least 16 GB of memory and 4 physical cores; 32 GB and 8 physical cores are recommended** for a production database.

### CPU: count physical cores, not vCPUs

- **On many cloud instances a vCPU is one of the two hyperthreads of a core.** Intel instances, and AMD instances before the 7th generation, run two hardware threads per core, so 4 vCPUs are 2 cores. On those, 4 cores means 8 vCPUs. On AWS Graviton and on the AMD c7a, c8a, m7a and r7a families one vCPU is one core.
- **SQL on the copy runs on cores, and the two hyperthreads of one core do not add up to two cores.** On Intel, with 3 reports at once, 8 vCPUs on 8 different cores answered 42 reports a minute, and 8 vCPUs that were 4 cores with both hyperthreads answered 27.4: each hyperthread did 0.61 to 0.65 of a core's work. For SQL on the copy, count a vCPU that is a hyperthread as about 0.6 of a core.
- **4 physical cores** is the smallest machine we support, and **8** are recommended. Capture and the snapshot refresh use the cores too, and they come first: the router runs below capture's CPU priority, so when cores run short it is the reports that slow down. How many cores for how many reports is [below](#cores-for-each-heavy-report); how the router shares the cores with capture is in [Docker](docker.md#the-router-the-service-that-answers-the-mysql-port).

### Memory

- **32 GB** is what we recommend for a database of tens of GB under constant writes: capture, the index MySQL and the SQL statements each get room, and the router can keep the fresh mode's newest changes in memory beside its statements.
- **16 GB** is the smallest amount we support. Give the router's statements less memory there, and save Fast for the servers whose reports can be minutes old: fresh mode, the default, takes a fifth of the router's memory while any server uses it.
- **8 GB is for evaluation on a small database only.** With a database of tens of GB under constant writes, an 8 GB machine runs out of memory: capture is the first process to stop, and a stopped capture is a gap in what you can recover. Below 16 GB, a problem caused by memory is not something we tune for.

The machine's memory is shared: the index MySQL's buffer pool, capture, and the router's statements all come out of it. How the router splits its part is in [Docker](docker.md) (`ROUTER_MEMORY`, `SQL_MEMORY`, `ROUTER_MEMORY_SHARE`).

### CPU for reports on the copy

CPU and memory do different jobs for SQL on the copy. The CPU decides how fast reports come back, and whether the short queries a router passes to your database wait behind them. Memory decides whether a report fits: one that does not fit in its memory spills to disk or stops.

Almost all of that CPU is the SQL engine. In a profile of an 8 vCPU machine running the PostgreSQL router under a CH-benCHmark load (0.152.0, [#3321](https://github.com/dbtrail/dbtrail/issues/3321)), the processes that run SQL on the copy took 94 % of the CPU. About 25 % of the machine went to turning the copy's text columns back into numbers, dates and times, and 23 % to joining tables. DBTrail's own code, the network and the hop through the router took under 3 % together.

A PostgreSQL snapshot now stores whole number, `date`, `uuid` and `numeric(p,s)` columns as their type instead of as text (of the primary key, only its whole number columns), so reports on them skip that conversion ([postgres.md](postgres.md#columns-a-snapshot-stores-as-their-type)). In a test on a 6-million-row table, one report went from about 220 ms to about 115 ms. The measurements below were taken before this change, on a copy where every column is text.

#### Which machine

The 22 CH-benCHmark reports, 3 at once for 5 minutes, on seven AWS instances. Prices are us-west-2, on-demand, Linux, as of 2026-11-28.

| Instance | CPU | vCPU | Physical cores | USD an hour | Reports a minute | Median per report | Reports per dollar |
|---|---|---|---|---|---|---|---|
| c8a.2xlarge | AMD EPYC 9R45 | 8 | 8 | 0.43108 | 59.4 | 2.4 s | 8,268 |
| c8g.2xlarge | Graviton4 | 8 | 8 | 0.31904 | 38.2 | 3.8 s | 7,184 |
| c7g.2xlarge | Graviton3 | 8 | 8 | 0.29000 | 32.0 | 4.6 s | 6,621 |
| c7a.2xlarge | AMD EPYC 9R14 | 8 | 8 | 0.41056 | 40.8 | 3.6 s | 5,963 |
| c8i.2xlarge | Xeon 6975P-C | 8 | 4 | 0.37484 | 33.2 | 4.2 s | 5,314 |
| c7i.2xlarge | Xeon Platinum 8488C | 8 | 4 | 0.35700 | 30.6 | 4.6 s | 5,143 |
| c7i.4xlarge | Xeon Platinum 8488C | 16 | 8 | 0.71400 | 52.4 | 2.7 s | 4,403 |

Reports per dollar is reports a minute × 60 ÷ USD an hour.

- **c8a** answered the most reports a minute and the most for each dollar. Start there.
- **c8g** costs the least an hour and comes second per report. Take it when the hourly bill matters more than how fast reports come back.
- **Intel costs more per report for this work.** An 8 vCPU Intel instance has 4 cores. c7i.4xlarge, with 8 cores, answered fewer reports a minute than c8a.2xlarge with 8, at 1.7 times the price an hour.

What was measured: DuckDB 1.5.6, the engine 0.152.0 runs SQL on the copy with, over one frozen copy of a PostgreSQL server under a CH-benCHmark load, about 8.5 GB of Parquet in 15 tables. Each report had 2 GB of memory (the default `SQL_MEMORY`) and vCPUs ÷ 3 threads, rounded up. Every machine returned the same rows, and the same rows the PostgreSQL router returned for the 22 reports.

What was not measured: the rest of DBTrail. Capture, the index MySQL and the router itself were not running on these machines, and on a real install they share the CPU. One size of data, one memory limit, one 5-minute run for each setup.

#### Cores for each heavy report

On the 8-core machines, 3 reports at once kept every core busy. Plan about **2.7 physical cores for each heavy report you want running at once** at the speeds above (8 ÷ 3), and cores of their own on top for capture and the index MySQL, which this test did not measure. That is the shape of the test, not a minimum found by trying fewer cores.

A hyperthread is not worthless: the second hyperthread of a busy core added 22 to 28 % more work. So buy by physical cores, and let DBTrail give work to every vCPU, which it does by itself (next section).

#### Threads and CPU priority

Each statement on the copy runs in a worker process of its own, with some number of SQL engine threads. Both routers work their numbers out from the vCPUs the process may use, as the Go runtime counts them (`GOMAXPROCS`): the CPUs it may run on, and a container's CPU limit. Both aim to give every vCPU they count some work, and they divide them differently:

| | MySQL router (`router`) | PostgreSQL router (`pg-router`) |
|---|---|---|
| Statements at once | One per two vCPUs, fewer when the memory the router may use does not hold that many at `SQL_MEMORY` plus a quarter each. Then up to twice that many run while the machine has the memory free, unless the router has a memory ceiling or share of its own, or runs on Kubernetes | `PG_ROUTER_WORKERS` (4 unless set), plus one kept for short statements |
| Threads for each | vCPUs ÷ statements at once, at least 2. A statement that starts while the extra ones run gets its share of the same threads, at least 2 | `auto` (the default): vCPUs ÷ `PG_ROUTER_WORKERS`, rounded up, at most 16. The one kept for short statements gets as many |
| Set it yourself | `ROUTER_CONCURRENCY` (`--concurrency`): statements at once; the threads follow, down to 1 | `PG_ROUTER_WORKERS` (`--workers`) and `PG_ROUTER_THREADS` (`--threads`, 1 to 16 or `auto`). A number you set is used as it is |

- **The MySQL router counts all the vCPUs** in the Docker stack and the Linux packages, because it runs below capture's CPU priority there. With neither a CPU limit nor a lower priority of its own, and on Kubernetes, it takes half and leaves the rest to capture. Its startup lines say which ([time-travel-sql.md](time-travel-sql.md#the-router-the-process-that-serves-the-port)).
- **On the PostgreSQL router, `auto`** gives 2 threads on 8 vCPUs and 4 on 16 with the default 4 workers, and 4 on 8 vCPUs with `PG_ROUTER_WORKERS=2`. The worker kept for short statements is not counted: it is almost never busy, and counting it left vCPUs idle (with 2 workers on 8 vCPUs and two reports running all the time, 3 threads each left the machine about 30 % idle and the median report took 4.7 s instead of 3.8 s at 4). In the measurement above, vCPUs ÷ reports at once, rounded up, did as well as or better than every other number of threads tried, on all seven machines. Counting physical cores instead lost 10 to 11 % on the 8 vCPU Intel instances and 18 % on c7i.4xlarge. More threads for a statement also let it use more of its memory, so on a large machine a large join can spill or fail where it fit with 2. To keep 2 whatever the machine, set `PG_ROUTER_THREADS=2`.
- **The workers run 10 nice steps below the process that starts them** (the router, or capture in `watch`). While cores are idle nothing changes. When reports fill every core, the short statements a router passes to your database, and capture, get a core first. On a test machine with 8 cores full of reports, the median short statement went from 1.3 ms to 0.6 ms, and the reports kept their pace. `SQL_WORKER_NICE` in `.env` (`BINTRAIL_SQL_WORKER_NICE` with the packages) sets the step, 0 to 19, and `off` runs the workers at the router's priority. Changing it needs the current `docker-compose.yml` (version 14). Linux only. More in [Docker](docker.md#the-postgresql-router-the-service-that-answers-the-postgresql-port).

#### Statements a second against clients at once

Two runs measured how many statements a second the copy answers as clients are added, with every statement answered by the copy (the `<server>@copy` entry on the MySQL port; `PG_ROUTER_COST_THRESHOLD=1` on the PostgreSQL port). Factory settings otherwise, fast mode, an idle source, `shop` with 20 million orders. Each client holds one connection and sends its next statement as soon as the last one returns. A short statement reads one row by key or one customer's orders; a report is an aggregate over the 20 million rows.

| Machine, port | Statements running at once | Short statements, ceiling | Reports, ceiling | Ceiling reached at |
|---|---|---|---|---|
| 8 vCPU, 16 GiB (`c7g.2xlarge`), MySQL port | 2, with 4 threads each, up to 2 more while memory is free | 31 a second | 3.5 a second | 2 to 4 clients |
| 64 cores, 128 GiB (`c7g.metal`), MySQL port | 24, with 2 threads each, more while memory is free | 207 a second | 24.8 a second | 32 clients |
| 64 cores, 128 GiB (`c7g.metal`), PostgreSQL port | 4, with 16 threads each, plus 1 for short statements | 97 a second | 25.7 a second | 8 clients |

- **Past the ceiling the MySQL port queues.** Throughput stays flat up to 256 clients and no statement fails. The time a client waits is about clients ÷ ceiling: with 256 clients on the 64-core machine, 1.2 s for a short statement and 10 s for a report; on 8 vCPU, 8 s and 74 s.
- **The limit on the MySQL port is CPU.** Eight times the cores gave 6.7 times the short statements and 7.1 times the reports.
- **One client alone is slower on the larger machine** (a report took 0.87 s there and 0.56 s on 8 vCPU), because each statement gets 2 threads there and 4 on 8 vCPU. `ROUTER_CONCURRENCY` trades one for the other.
- **The PostgreSQL port answers one report faster** (0.18 s, on 16 threads) and stops growing sooner. Its ceiling for short statements came with the machine at 37 % CPU: the limit is `PG_ROUTER_WORKERS`, not the cores.
- **Every statement on the copy pays a fixed cost.** One row by key took 28 ms through the MySQL port and 45 ms through the PostgreSQL port; a `COUNT(*)` of a small table 15 and 33 ms. Sent straight to MySQL and to PostgreSQL, the same statements took 0.2 to 0.3 ms and 4 to 10 ms. Lookups by key belong on your database, which is where [Engine Routing](time-travel-sql.md#engine-routing-mysql-answers-the-copy-takes-the-heavy-reads) and the PostgreSQL port's cost threshold send them.
- **A report is faster on the copy.** On the same 64-core machine type as the copy, with the same data, MySQL 8.4 took 38 s for one of these reports and answered at most 0.34 a second. PostgreSQL 16 took 15 s and reached 2.8 a second with 64 clients.

With 256 clients sending reports, the PostgreSQL port fell below its ceiling, to about 4 reports a second. It also dropped connections and sent part of the load to the source (#3804). Up to 64 clients it answered everything from the copy with no errors.

Measured on 0.175.0 (8 vCPU) and on main one commit later (64 cores), one run of each. Your statements and tables give other numbers; the shape is what carries over.

## What one event costs

Every row change becomes one row in `binlog_events`. Its size has two parts:

1. **A fixed floor** (~0.8 KB measured) — the event metadata (binlog coordinates, GTID, schema/table names, `pk_values`) plus the secondary indexes (~0.5 KB of the floor is index entries alone). The largest single contributor is `pk_hash`, a 64-character SHA-256 hex string stored twice: once in the row, once in the PK-lookup index. This floor is the same whether the source row is 3 columns or 40.
2. **The row image(s)** — JSON copies of the row, stored in `row_before` / `row_after`. Because DBTrail requires `binlog_row_image=FULL`, every image contains **all** columns, with **column names as JSON keys**. Numeric values are nearly free (they inline into the JSON binary format); strings cost their byte length; long column names tax every single event.

The event type decides how many images are stored:

| Event type | `row_before` | `row_after` | Cost |
|---|---|---|---|
| INSERT | — | full image | floor + 1 image |
| DELETE | full image | — | floor + 1 image |
| UPDATE | full image | full image | floor + **2 images** + `changed_columns` |

**An UPDATE costs roughly twice the image payload of an INSERT or DELETE on the same table** — even if it changed a single column. A flat per-event figure hides up to a 2× error on update-heavy workloads, which is why the table below splits by type.

### Measured per-event sizes (live index, InnoDB)

Measured against the real `binlog_events` schema on MySQL 8.0 (InnoDB defaults, 10,000 rows per combination, `data_length + index_length` from `information_schema`). Figures **include** the clustered row, the three secondary indexes the schema had then, and page overhead — there is no separate "InnoDB overhead" to add on top. Add **~40 B per event** for the fourth, `idx_type_lookup` (event type, schema, table, time), which makes event-type filters seekable: measured at 41 B per event on a 3M-event index, about +6% on narrow rows and less on wider ones.

| Source row shape | INSERT / DELETE | UPDATE |
|---|---|---|
| Narrow — ~4 columns, short values (~60 B image) | ~0.85 KB | ~1.0 KB |
| Typical OLTP — ~15 columns (~380 B image) | ~1.2 KB | ~1.6 KB |
| Wide — ~40 columns incl. a ~1.5 KB text value | ~3.8 KB | ~8.7 KB |

Two practical notes:

- **Statement capture** (`binlog_rows_query_log_events=ON` / MariaDB
  `binlog_annotate_row_events`, see
  [query-and-recovery.md](query-and-recovery.md)) stores the originating SQL
  statement on **every row event it produced** — a 500-row bulk `DELETE`
  stores the same text 500 times (capped at 16 KB per copy, plus a 64-byte
  digest). For hand-written/ORM statements this adds roughly the statement's
  length per event; for bulk-statement-heavy workloads it can dominate, which
  is one reason capture is opt-in at the source.
- **Rows with very large TEXT/JSON values** (image > ~8 KB) move off-page in InnoDB: each image is stored in whole 16 KB chunks, and an UPDATE stores two of them. A table with a 20 KB JSON blob costs ~40 KB *per UPDATE event*. If you have such a table and it's hot, it will dominate your index — consider excluding it with `--schemas`/`--tables` filters.
- **Sparse partitions have a fixed floor.** Each hourly partition is its own `.ibd` file with its own B-trees (a few hundred KB even when nearly empty). For low-traffic deployments the per-partition floor, not the per-event cost, can dominate — don't multiply a per-row number across near-empty hours.

## The sizing formula

```
live_index_GB = events_per_day × retain_days × avg_event_bytes / 1e9
```

- `retain_days` is your **rotation window** (`bintrail rotate --retain`), not your total history. History older than the window lives in Parquet archives (see below), which are dramatically cheaper. See [Rotation and Status](./rotation-and-status.md).
- `avg_event_bytes` is the mix-weighted figure from the table above:

```
avg_event_bytes = f_insert × I + f_update × U + f_delete × D
```

where `f_*` are your workload fractions and `I`/`U`/`D` come from the row-shape table.

On top of `live_index_GB`, provision **~30% free-space headroom** on the volume — for redo/undo logs, temporary space during partition operations, and growth spikes. A volume sized exactly to the formula is a volume that fills on the first traffic surge.

### If you watch multiple servers, multiply

The control plane provisions a **separate index database per source** (each "+ Add server" in the web interface). Total capacity is the **sum over all watched sources**:

```
total_GB = Σ over sources ( events_per_day × retain_days × avg_event_bytes ) / 1e9
```

Adding a server from the web interface is a disk decision, not just a connection. Budget for it.

**Baselines are separate storage.** A `bintrail baseline` snapshot (used for full-table time-travel and [`verify`](verify.md)) is Parquet, written to disk or S3 *outside* the index MySQL — so it is **not** part of `total_GB` above. Size it like an archive (≈30–60× smaller than the live index per the table above), one snapshot per dump; local snapshots can be pruned automatically once a durable S3 copy exists (`--baseline-retain`, see [Dump & Baseline](./dump-and-baseline.md)). `bintrail status` reports the live index size and per-snapshot baseline sizes directly.

### Estimating `events_per_day` before you have history

If DBTrail isn't streaming yet, ask the source itself. On the production MySQL:

```sql
SHOW GLOBAL STATUS LIKE 'Innodb_rows_%';
-- note Innodb_rows_inserted / _updated / _deleted, wait exactly 1 hour, repeat
```

The deltas × 24 approximate daily row events (and give you the insert/update/delete mix for `avg_event_bytes` too). After 24 hours of streaming you can replace the estimate with reality: `bintrail status` shows real per-partition row counts.

## Worked examples

**Typical OLTP source** — 1M events/day (60% INSERT / 30% UPDATE / 10% DELETE), 30-day retention:

```
avg_event_bytes = 0.7 × 1200 (INSERT+DELETE) + 0.3 × 1600 (UPDATE) ≈ 1320 B
live_index      = 1,000,000 × 30 × 1320 / 1e9 ≈ 40 GB
volume size     ≈ 40 × 1.3 ≈ 52 GB
```

**Update-heavy wide table** — 10M events/day (70% UPDATE / 30% INSERT+DELETE) on a ~40-column table, 7-day retention:

```
avg_event_bytes = 0.7 × 8700 (UPDATE) + 0.3 × 3800 (INSERT+DELETE) ≈ 7230 B
live_index      = 10,000,000 × 7 × 7230 / 1e9 ≈ 506 GB
volume size     ≈ 506 × 1.3 ≈ 660 GB
```

Same product, ~13× the per-event cost: **row width and update ratio dominate everything else**. If the second example's budget hurts, the levers are (in order): shorten `--retain` and lean on archives, filter out the offending table, or reduce its row width at the source.

## Archives are ~30–60× smaller

When `rotate` archives a partition to Parquet before dropping it, the same events shrink dramatically — the secondary indexes disappear, the layout becomes columnar, and zstd compresses the repetitive JSON keys:

| Source row shape | Live InnoDB (per event) | Parquet+zstd (per event) |
|---|---|---|
| Narrow | ~850–1000 B | ~15–19 B |
| Typical OLTP | ~1.2–1.6 KB | ~27–43 B |
| Wide | ~3.8–8.7 KB | ~107–203 B |

(Measured on the same datasets as above. The ratio is the combined effect of dropping indexes + columnar layout + zstd — not "zstd compression" alone — and varies with data entropy; treat it as a range.)

This is the economic core of the retention design: **keep days hot in MySQL, keep years cold in Parquet.** A year of the typical-OLTP example above is ~365M events ≈ **11 GB of Parquet** on S3 or local disk — versus ~480 GB if you tried to keep it live. Queries read both tiers transparently.

> **If `bintrail init --s3-bucket` created your archive bucket, it silently caps this at one year.** `init --s3-bucket` provisions the bucket with a lifecycle rule (`bintrail-1yr-expiry`, `Expiration: {Days: 365}` over the whole bucket) that deletes every object (archived partitions **and baselines**) once it turns 365 days old, regardless of how long you intended to retain history. `archive_state`/your baseline listing keep pointing at the now-deleted objects: a `reconstruct`/`_snapshot` read fails loud (`SourceEmptyError`, with an `archive reconcile` hint), but `recover` under `--allow-gaps` degrades to warn-and-continue, silently producing a partial reversal script. If you want to "keep years cold," either bring your own bucket with your own lifecycle policy (`--s3-arn`), or remove/widen the `bintrail-1yr-expiry` rule after `init` creates the bucket (`aws s3api put-bucket-lifecycle-configuration` / delete the rule via the AWS console). There is currently no flag to change the expiry at `init` time.

```
required = live window (MySQL, expensive)  +  archive history (Parquet, cheap)
```

## The failure mode: the index volume is a forensic gap, whether it is full or slow

This is not a performance footnote. If the index volume fills:

1. Index writes fail and **the stream stalls**.
2. The source keeps purging its binlogs on its own retention schedule.
3. If the stall outlives the source's binlog retention, the missed events are **gone — a permanent gap in the forensic record**, which is the product's entire value.

**A volume that is merely too slow arrives at the same place by a quieter route.** Writes still succeed, so nothing errors and nothing crosses a free-space threshold, but they complete slower than events arrive. Capture falls further behind every second, and steps 2 and 3 then follow unchanged: once the lag exceeds the source's binlog retention, the events the stream has not reached yet are purged before it gets to them.

The two cases need different alarms, because free disk catches the first and is blind to the second. The signal for the second is `bintrail_stream_replication_lag_seconds`, which `stream` already exports on `--metrics-addr`; ready-made alert rules are in [deployment.md §7](./deployment.md) as `BintrailReplicationLagHigh` and `BintrailReplicationLagCritical`. Pair them with `BintrailNothingBecomingRecoverable` from the same section, because that lag gauge only moves when an event is processed: a stream that has stalled outright stops updating it, and a frozen value reads on a dashboard as the healthiest number there is. The stalled case is caught by `time() - bintrail_stream_last_flush_timestamp_seconds` instead. Set the threshold against the source's **actual** binlog retention (`SHOW VARIABLES LIKE 'binlog_expire_logs_seconds'`, or `CALL mysql.rds_show_configuration()` and read `binlog retention hours` on RDS), because that retention is the deadline the lag is racing. An empty result means no retention is configured, not unlimited: RDS ships `binlog retention hours` unset, and on MariaDB or older MySQL the variable is `expire_logs_days` instead, so a blank answer is the loudest finding rather than a reason to skip the alarm. [Streaming](./streaming.md) covers setting it on each flavour. A lag alert at 5 minutes protects nothing if the source keeps 30 minutes of binlog and the stream needs an hour to recover.

Sustained write throughput on the index is a configuration question before it is a hardware one. The InnoDB settings in [deployment.md §3](./deployment.md) are not polish. `innodb_redo_log_capacity` is the one to check first: it defaults to 100 MB, and an index left there forces a checkpoint flush every 100 MB of redo, which on a busy source is minutes, not hours. A BYO index that skips that section can fall behind a source that the same hardware would otherwise keep up with, and the symptom is growing lag rather than any error.

Prevention is rotation: without a scheduled `rotate`, `binlog_events` grows **unbounded** — the design is explicit lifecycle, not implicit GC. Run `rotate --retain <window>` on a schedule (cron, systemd timer, or `--daemon`) from day one, not after the first scare. If you are already near full, the emergency recipe is in [deployment.md §12](./deployment.md) — `DROP PARTITION` is a metadata operation and reclaims space immediately.

## Disk for a full read: the dump is on disk before it is Parquet

A full read (the web interface's **Read database now**, or a scheduled full read) writes the whole database as an uncompressed dump into the **working folder** and converts it to Parquet. On a host with 8 CPUs or more the conversion starts while mydumper is still dumping (#3822), so the folder holds less than the whole dump at once; on a smaller host it starts when the dump ends. Either way that folder has to have the room, and the check below still asks for room for the whole dump.

**The rule.** Free space at the working folder ≥ the size of the dumped tables (data + indexes), and about 1.8× that when the Parquet goes to the same disk and the data is mostly binary or random. This is disk on the DBTrail host, not on the database server. It is transient, but it has to fit, and a full disk also hurts anything else on that disk, the index included if it lives there.

**Where the working folder is, and how to move it.** It is the folder DBTrail's messages call the working folder (the staging folder, in versions before this name). With nothing set it is `baseline-staging` beside DBTrail's own data: in the folder that holds the servers file (`~/.config/bintrail`, or wherever `BINTRAIL_CONSOLE_SERVERS` points; `/var/lib/bintrail/baseline-staging` in the compose stack, which sets it itself). Three cases keep the folder DBTrail used before, `bintrail-baseline-staging` under the system temp folder (`$TMPDIR`, usually `/tmp`): when DBTrail's data is on network storage such as EFS or NFS, where a dump would be slow and the disk check could not tell whether it fits; when that data is itself held in memory; and when the folder beside the data cannot be created or written. In those cases the startup log names the folder in use and says why. The temp folder is on many hosts a small filesystem, which the check before each read measures, or memory, which it cannot make safe: when the folder is memory on this host the startup log carries a warning, because a full read would write the whole database into RAM. When the folder in use changes between two starts (an upgrade from a version whose default was the temp folder, for one), a `.sql` build the previous process left in the other default is removed once nothing in it has been written for a day: DBTrail looks at startup and every hour after. It removes only `.sql` builds there, and only inside folders that belong to its own user and that no other user can write into, because that folder may be in use by another DBTrail on the host and the system temp folder is open to every user. Where it will not remove one, the log names the folder so it can be removed by hand. Dump and staged-snapshot folders there are not touched by this; a dead job's are reclaimed at startup as before. Whichever folder is in use, a full read's dump now shares a disk with whatever else is there, DBTrail's own data included: give it room. Point it at a disk with room with `BINTRAIL_CONSOLE_BASELINE_STAGING=/path`, or with `console-baseline-staging = /path` in the [option file](option-file.md), then restart DBTrail. It is read once at startup. The web interface has had no row for it since 0.89.0. A folder saved there by 0.85 to 0.88 is still in the servers file and wins over both: `dbtrail config check` names a `console-baseline-staging` line that loses to it, and `PUT /api/backup-settings/daemon/staging_dir` with `{"use_startup":true}` removes the saved folder (restart DBTrail after that).

**What DBTrail checks.** Before mydumper starts, a full read of a MySQL or MariaDB server reads the size of every table it is about to dump and compares it with the free space at the working folder. It reads two sums. `DATA_LENGTH + INDEX_LENGTH` is used as an upper bound for the dump itself (secondary indexes are not dumped, and rows that were deleted still count), so the warnings use it. It is not a strict one: the one real table measured dumped to 1.3% more than that sum ([below](#one-real-table-of-480-gb)). `DATA_LENGTH` alone is what a dump is closest to, and the refusal uses that, so a table that is mostly indexes is never a reason to refuse. The check refuses only when a dump clearly cannot fit, and otherwise warns:

- Less free than **half the size of the data**, not counting indexes: the read is **refused** before anything is dumped. No measured dump came to less than that (the smallest, apart from a table with most of its rows deleted, was 0.89× its data).
- Less free than the data plus the indexes: the read runs, with a loud warning that the dump may not fit.
- Below 1.8× the data plus the indexes, with the Parquet on the same disk (the server's Local folder on the same filesystem as the working folder): the read runs, with a warning that the dump plus its Parquet may not fit. **On a host with 16 CPUs or more that converts while mydumper dumps, this line is 1.0×, not 1.8×**, so with room for the data plus the indexes there is no warning. That is every such host with mydumper 1.0.3 or newer unless `BINTRAIL_CONSOLE_BASELINE_EARLY_CONVERT=false`. The two [real tables](#one-real-table-of-1-tb-with-every-change-in) read that way used 0.10× and at most 0.77×. What the lower line gives up: data that Parquet cannot compress (images, encrypted or random bytes), dumped from a source faster than the host converts it, can pass 1.0×, and such a read now starts without this warning and can stop on a full disk. Hosts of 8 to 15 CPUs keep 1.8×, because nothing was measured there.
- The sizes cannot be read, or the free space cannot be measured: the read runs, and says the check did not run. A guess never refuses a backup.

**Compressed tables.** A table with `ROW_FORMAT=COMPRESSED`, or one in MyRocks, reports its compressed size, and a full read writes it uncompressed. For those the sizes above are not a bound. The check counts them, names the two largest, and when the free space covers the reported sizes its note opens with "Disk check cannot tell whether this read fits" instead of saying there is room. InnoDB page compression (`COMPRESSION=`, MariaDB's `PAGE_COMPRESSED`) is not treated this way: whether its reported size is the compressed one has not been measured (#2256).

The size query runs on a session that asks for current sizes and tells the server to stop the query itself after 12 seconds (`max_execution_time` on MySQL; on a server that does not know it, MariaDB's `max_statement_time`), so a source with a very large number of tables is not left working on it after DBTrail has stopped waiting.

**What you see.** A warning is written before the read, about that read. Once the read has written its snapshot the same note says "This read fit. The next one may not.", and the web interface shows it as a warning about the next read, in the snapshot's detail and on the schedule card, not as a failure. A full read recorded before this change keeps the note it was given. Every refusal and warning names the folder, the estimate, what is free, and how to move the folder. They show in the snapshot's status, its run history, its detail, the schedule card, and the message after a read you started yourself.

**If the folder fills anyway.** The check works from an estimate, and other reads, exports or anything else on that disk can take the room while the dump runs. When mydumper stops because the working folder has no space left, the read fails and is recorded as a disk failure: the message says the folder filled, how much it had free at that moment, that no new snapshot was made and earlier ones are unchanged, and how to move the folder. The partial dump is deleted. DBTrail calls it this folder's failure only when mydumper reported a full disk **and** the folder measures as full; a source server whose own disk is full says the same words, and that failure keeps mydumper's message. So does the second of two full reads that fill the folder together: the first to stop deletes its dump, and by the time the second is measured the folder usually has room again. A failed scheduled full read is tried again at its next time; it is not retried sooner.

A disk can also fill later, while the dump is being converted to Parquet. A full read that fails there removes the snapshot folder it had started in the server's Local folder, so a failed read leaves nothing behind on the disk that was full. It removes only a folder that was empty or absent when the read started, and never a finished snapshot. That includes a read that wrote every table and failed only at the last step (the integrity manifest or the completion marker): its folder is marked incomplete, nothing could publish it, and it is removed like the rest.

**Another disk.** When the local snapshot folder is on another disk, the working folder only has to hold the dump, and a small snapshot folder is a warning, never a refusal. "Another disk" means another filesystem: btrfs subvolumes, ZFS datasets and thin LVM volumes look separate but draw from one pool, so on those the 1.8× margin is yours to keep. When DBTrail cannot tell whether the two folders share a disk, it asks for the larger margin and measures both.

**Several reads at once.** Full reads of several servers that run at the same time share one working folder, and each check sees the whole free space, not what is left after the others: size the folder for the reads you let overlap.

**Before the first read, from the command line.** `bintrail doctor --source-dsn … --staging-dir <folder>` reads the same table sizes with the same query and compares them with the free space of that folder: a warning under half the data (what the web interface would refuse) and under the data plus the indexes (the dump may not fit), and "cannot tell" when a table is stored compressed, has no size reported, or when the user sees no tables at all (a missing privilege or a misspelled schema look the same as an empty database). It is advisory and never changes doctor's exit code, because it knows less than the check before a real read. It measures the folder **on the machine doctor runs on**, which is the working folder only when that is the DBTrail host and the same path. It sizes the tables `--schemas` selects, not what a server saved in the web interface reads. And it does not know where the snapshot is written, so the 1.8× case is stated as a condition and not graded. Without `--staging-dir`, doctor prints one line saying the check exists and runs before every full read.

**What is not checked.** A dump you run yourself with `bintrail dump`. A PostgreSQL snapshot writes Parquet directly, with no dump in between, and has its own check: the next section.

**Why both are on disk at once.** A full read (the web interface's **Read database now**, or a scheduled full read) runs mydumper, which writes the **whole dump, uncompressed**, into the working folder. The dump is converted to Parquet, and what is left of it is deleted when the run ends. So for a while both are on disk at once:

```
peak = the uncompressed dump  +  the Parquet being written
```

A full read started by DBTrail (the web interface's **Read database now**, or a schedule) lowers that peak: as soon as a table's Parquet file is written, that table's part of the dump is deleted, so what is on disk is the whole dump at the start and less of it as the conversion goes, plus the Parquet written so far. The dump on its own still has to fit. How much the peak drops depends on the data: tables are converted as many at once as the host has CPUs and a table's dump goes only when that table is done, so a database that is mostly one table, or one with fewer tables than CPUs, gains little. When the snapshot folder is on another disk the working folder only ever held the dump, and that does not change. On a host with 8 CPUs or more the conversion also starts while mydumper is still dumping, and each dump file is emptied once it is converted (#3822; [Dump and baseline](./dump-and-baseline.md) says how), so there even a database that is one table never has its whole dump on disk. The synthetic numbers below were measured **before** both, with the whole dump kept to the end, and the check still uses them: it warns earlier than it now needs to. The [real table](#one-real-table-of-480-gb) after them was measured with the per-table delete, with and without the early conversion. `bintrail baseline`, which converts a dump you made, never deletes any of it.

**The measurement behind those numbers.** It is synthetic (MySQL 8.4, mydumper 1.0.5 with the flags DBTrail passes, five tables of different shapes, one machine; two real datasets have been measured since, [below](#one-real-table-of-480-gb), and it was not repeated on mydumper 1.0.3-1, the version the DBTrail images ship). Ratios are against `DATA_LENGTH + INDEX_LENGTH`, the number DBTrail reads before a full read:

| Table shape | Dump ÷ (data + indexes) | Peak (dump + Parquet) ÷ (data + indexes) |
|---|---|---|
| Random strings, 1 secondary index | 0.82 | 1.21 |
| Numbers and dates, 3 secondary indexes | 0.60 | 0.75 |
| Repetitive text and JSON | 0.98 | 1.02 |
| Random binary | 0.95 | 1.80 |
| 90% of rows deleted | stale sizes | stale sizes |

In every one of these synthetic cases the dump alone stayed below `DATA_LENGTH + INDEX_LENGTH`; the real table below came out 1.3% above it. `DATA_LENGTH` alone is not a safe bound: numbers and dates are written as text, and one table dumped to 1.6× its `DATA_LENGTH`. With the Parquet copy on the same disk, data that does not compress (random strings, binary) peaked above the tables' size, up to 1.8×. Compressible data stayed near or below it. The table with 90% of its rows deleted kept its file size and reported sizes from before the delete, while its dump held only the live rows (0.08× the file): sizes that lag make the estimate too high, not too low. Compressed storage was not measured: `ROW_FORMAT=COMPRESSED` and MyRocks report their compressed size, so their dump can be larger than the estimate (see "Compressed tables" above, which also says what is not known about InnoDB page compression).

### How many whole copies to leave room for

One snapshot is not the most a server's folder holds. **Leave room for two whole snapshots**, and for the working folder beside them when it is on the same disk.

- **While a second full read runs**, the snapshot before it is still there, whole: the new one shares no file with it. The folder holds both until the new one is finished and the old one is past the server's count.
- **The count is the newest 3 snapshots** for a server added from the web interface or with `server add` (**Keep by count**). An update, every 5 minutes by default, is a snapshot too, but it shares every unchanged table's file with the one before it, so it costs only what changed. With updates running, the snapshot from before a full read is past the count once two updates have followed the new full read, and its files go then. With no update running (the source is unreachable, the schedule is off), the older whole snapshot stays.
- **A table that is no longer read** keeps the last snapshot that held it, whatever the count: for every table, the newest snapshot holding it is never removed. That snapshot's folder stays as it was, so the files of its other tables that have since been written again are held by it alone.
- **Once a day**, or when a table's recorded changes outgrow it, that table's file is written again, and the earlier file stays until the snapshots holding it are past the count.

This is read from the rule and its tests, and seen on one run where no update followed the second read ([below](#one-real-table-of-1-tb-with-every-change-in)): the moment the older copy goes, with updates running, has not been timed on a large source.

### One real table of 480 GB

The first measurement on a public dataset ([#3820](https://github.com/dbtrail/dbtrail/issues/3820)). It is **one dataset of one shape**, and its reads ran on builds older than today's; a second dataset, twice the size and read on a build with every change since, is [after it](#one-real-table-of-1-tb-with-every-change-in). Sources above 1 TB, and sources of many tables or JSON, have not been measured, so nothing here is a rule for 5 TB; [an estimate for that size](#an-estimate-for-a-5-tb-source) comes after both.

**The source.** NYC TLC yellow-taxi trip records, all 214 monthly files as the ClickHouse public mirror held them in December 2026 (32.5 GB of Parquet), loaded into one InnoDB table on MySQL 8.4: 43 columns of numbers and dates with little text, an auto-increment primary key and two secondary indexes.

| | |
|---|---|
| Rows | 1,864,906,135 (counted) |
| `DATA_LENGTH` | 353.8 GB |
| `INDEX_LENGTH` | 126.4 GB (26%) |
| `DATA_LENGTH + INDEX_LENGTH` | 480.2 GB (447.3 GiB) |
| The table's file on disk | 485.1 GB |

**The machines.** Source and DBTrail each on their own AWS `m7i.4xlarge` (16 vCPUs, which are 8 cores, and 64 GiB). On the DBTrail host one gp3 volume of 1,300 GB (16,000 IOPS, 1,000 MiB/s) held both the working folder and the snapshot folder. mydumper 1.0.3-1, the version the images ship, with the flags DBTrail passes. Every read was started with `dbtrail snapshot run` and **ran once**: there are no repeats, so small differences between columns mean nothing.

**Which build each number is from.** None of these reads ran on a released version after 0.175.0, and none ran on a build that has all of today's changes together:

- **0.175.0**: the released version, where one table is converted on one CPU. Its read was stopped on purpose 60% into the conversion, so its totals are projections.
- **`8bfe465`**: a commit after 0.175.0 that converts one large table on several CPUs (#3861).
- **`a10fea1`**: `8bfe465` plus a test build of the conversion that starts while mydumper dumps (#3822). The form that was merged differs slightly: while the dump runs it parses on one CPU fewer.

| | 0.175.0 | `8bfe465`, first read | `8bfe465`, second read | `a10fea1` (third read) |
|---|---|---|---|---|
| Whole read | about 4.5 h (projected) | 1 h 24 min 54 s | 1 h 24 min 55 s | 1 h 4 min 36 s |
| Dump step | 23 min 37 s | about 25 min | about 23.5 min | 24 min 17 s |
| After the dump | about 248 min (projected) | about 59 min | about 61 min | 40 min 19 s |
| Dump at its largest (working folder) | 486.4 GB | 486.4 GB | 486.4 GB | 298.2 GB |
| Snapshot written (Parquet and its key index) | not reached | 70.92 GB | 70.92 GB | 71.01 GB |
| Snapshot folder at its largest | not reached | 70.9 GB | 141.8 GB | 212.8 GB |
| Process memory at its largest | 1.1 GB at the stop | 32.9 GB | 33.2 GB | 33.8 GB |
| Oldest transaction on the source | 1,408 s | 1,397 s | 1,401 s | 1,454 s |

The row count of every finished read matched the source.

**What it says about disk.**

- **The dump was 1.01× `DATA_LENGTH + INDEX_LENGTH`** (486.4 GB against 480.2 GB) and 1.37× `DATA_LENGTH`. The columns are numbers and dates, which a dump writes as text. Before the read the check said `a full read needs about 447.3 GiB free at /data/dbtrail-work (up to 805.1 GiB with the Parquet copy); 1.2 TiB free`: its figure for the dump was 1.3% low, and its figure with the copy was well above what the read used.
- **The snapshot was 0.15× `DATA_LENGTH + INDEX_LENGTH`**: 70.9 GB, of which 41.1 GB is the Parquet file and 29.8 GB its key index.
- **First read, dump kept until its table is converted (`8bfe465`): 557 GB at the peak, 1.16×** the table's data plus indexes, as the dump plus the finished snapshot. The volume as a whole peaked at 586 GB (1.22×); the 29 GB between the two were not broken down, and temporary files of the key index build are the likely cause. This is one table, so the per-table delete could not lower the peak, as said above.
- **With the conversion started during the dump (`a10fea1`) the working folder peaked at 298 GB, 0.62×**, instead of 486 GB. 38.6% of the dump was already converted when mydumper ended. The peak of working folder plus snapshot together was not recorded for this read.
- **A second read needed the room of the first plus the snapshot already there.** The earlier snapshot was still on disk when the second read ended (141.8 GB of snapshots, the volume peaking at 657 GB, 1.37×), and three were there after the third. Why they stayed was not looked into: a server keeps a set number of snapshots, and these may have been within it. A cleanup that ran too late after a refresh has been fixed since (#3874); whether that changes anything for full reads has not been measured.

**What it says about memory.** The process stayed near 2 GB for almost the whole read, then rose to 33 GB for about five minutes at the end, while the key index was built. That is fixed since (#3871): measured on the same table and machine, the key index build alone peaked at 6.4 GB with the fix where it peaked at 34.7 GB without it. A whole read with the fix has not been measured.

**What has changed since and is not in these numbers.** The merged form of #3822, the row groups encoded on several CPUs (#3852), the key index fix (#3871) and the snapshot cleanup (#3874) are all in the code after these reads. Of those, only two pieces were measured on this table, each alone: the key index build above, and the conversion of the whole 486 GB dump with an earlier form of #3852, which took 44 min 10 s where `8bfe465` took 65 min 10 s. No full read of this table has been run with all of them together; the next table was read that way.

### One real table of 1 TB, with every change in

The second public dataset, read twice on commit `2de1164`, which has the merged form of #3822, #3852, #3871 and #3874 together. It is unreleased code after 0.175.0. **Each read ran once.**

**The source.** The first 1,326,000,000 rows of the GitHub events file on the ClickHouse public mirror (`github_events_v3.tsv.xz`, last modified 2022-12-15; events from February 2011 to November 2022), loaded into one InnoDB table on MySQL 8.4: 54 columns of short text with many repeated values and some long text, an auto-increment primary key and two secondary indexes.

| | |
|---|---|
| Rows | 1,326,000,000 (counted) |
| `DATA_LENGTH` | 908.2 GB |
| `INDEX_LENGTH` | 94.9 GB (9.5%) |
| `DATA_LENGTH + INDEX_LENGTH` | 1,003.1 GB (934.2 GiB) |
| The table's file on disk | 1,013.3 GB |

**The machines.** As for the taxi table: source and DBTrail each on an `m7i.4xlarge` (16 vCPUs, 64 GiB), the working folder and the snapshot folder on one gp3 volume (2,000 GB, 16,000 IOPS, 1,000 MiB/s), mydumper 1.0.3-1, every setting at its default, reads started with `dbtrail snapshot run`.

| | First read | Second read (first snapshot on disk) |
|---|---|---|
| Whole read | 2 h 07 min 28 s | 2 h 07 min 06 s |
| Dump step | 1 h 56 min 38 s | 1 h 55 min 57 s |
| After the dump | 10 min 49 s | 11 min 09 s |
| Working folder at its largest | 1.5 GB | 0.9 GB |
| Snapshot written (Parquet and its key index) | 96.3 GB (75.1 + 21.2) | 96.3 GB (75.0 + 21.2) |
| Snapshot folder at its largest | 96.3 GB | 192.5 GB |
| Both folders together at their largest | 96.3 GB | 192.5 GB |
| Process memory at its largest | 19.4 GB | 17.3 GB |
| Oldest transaction on the source | 6,992 s | 6,952 s |

The row count of both snapshots matched the source.

**What it says about disk.**

- **The first read used 0.10× `DATA_LENGTH + INDEX_LENGTH`**, and almost all of it was the snapshot. The working folder never held more than 1.5 GB: each dump file was converted and emptied as mydumper finished it, and 99.6% of the Parquet was written when mydumper ended.
- **The check asked for ten times that.** Before the read it said `a full read needs about 934.2 GiB free at /data/dbtrail-work (up to 1.6 TiB with the Parquet copy); 1.9 TiB free`. It sizes for a whole dump on disk. Since this measurement a host like this one is no longer warned below 1.6 TiB, only below the 934.2 GiB ([What DBTrail checks](#disk-for-a-full-read-the-dump-is-on-disk-before-it-is-parquet)); the figure it asks for the dump itself is unchanged.
- **How full the working folder gets depends on the source's speed, not only on its size.** Here mydumper wrote about 7.2 GiB a minute, held back by the source's own volume, and the conversion kept up. The taxi table was dumped at about 20 GB a minute, the conversion fell behind, and the working folder reached 298 GB (0.62×). A source that can be dumped faster than the DBTrail host converts fills the folder more, and how much at this size has not been measured. On a host with fewer than 8 CPUs the conversion starts when the dump ends, so the whole dump is on disk first.
- **The snapshot was 0.096×** (0.075× Parquet, 0.021× key index), against 0.15× for the taxi table.
- **A second read needed the room of the first snapshot too**: 192.5 GB with both. Neither was removed when the read ended, nor in the 68 minutes after it, which included one hourly cleanup. That is the rule and not a leftover: a server keeps its newest 3 snapshots (**Keep by count**), there were 3 folders, and the source had been shut down by then, so no update came to push the oldest out. [How many whole copies to leave room for](#how-many-whole-copies-to-leave-room-for) says what this means for sizing.
- **The key index build wrote its temporary files outside the working folder.** The root disk grew by 16.5 GB for about five minutes during each build: the build's sort and its sorted working file went under the system temp folder (read in the code; the folder was not looked up on the machine). Since #3913 a full read keeps them in the working folder, in a directory named `bintrail-duckdb-spill-…`, so the room they need is there: about 12 GB for every billion rows of the largest table with an integer key, from this one table. The key index a snapshot update builds still uses the system temp folder.

**What it says about memory.** The peak was again during the key index build, at 17 to 19 GB where the taxi reads before #3871 reached 33 GB. The process held 13 to 14 GB when the dump ended.

**Not measured.** The total size of the dump, because its files lived for seconds. A host of 8 to 15 CPUs. A database of many tables. Any source above 1 TB.

### An estimate for a 5 TB source

**This is arithmetic, not a measurement.** The largest source read in full so far is 1 TB. The figures below multiply the ratios of the [480 GB](#one-real-table-of-480-gb) and [1 TB](#one-real-table-of-1-tb-with-every-change-in) tables by 5 TB of `DATA_LENGTH + INDEX_LENGTH`, and assume the ratios stay the same at that size, which nobody has checked.

| Disk on the DBTrail host | Ratio measured | At 5 TB (estimated) |
|---|---|---|
| One snapshot (Parquet and its key index) | 0.096× to 0.15× | 0.5 to 0.75 TB |
| Two snapshots, as during a second full read | twice that | 1.0 to 1.5 TB |
| Working folder, on a 16-vCPU host that converts while mydumper dumps | 0.002× to 0.62× | 0.01 to 3.1 TB |
| Working folder, when the whole dump is on disk first (fewer than 8 CPUs) | 1.01× | 5.1 TB |

**On a host with 16 CPUs or more**, what a read would use and what the check asks for are two different figures:

| 16 CPUs or more, everything on one volume | Ratio | At 5 TB (estimated) |
|---|---|---|
| Used by a first read, as the GitHub table (slow source) | 0.10× | 0.5 TB |
| Used by a first read, as the taxi table (fast source) | at most 0.77× | 3.8 TB |
| Used by a second read, with the first snapshot still there | 0.19× to at most 0.92× | 1.0 to 4.6 TB |
| Free space the check wants, or it warns | 1.0× | 5 TB |

The gap between 0.5 and 3.8 TB is speed, not size: when the source is dumped slower than the host converts, the working folder stays almost empty, and when it is dumped faster, the folder fills. DBTrail cannot know which it will be before the read, nor how well the data compresses, so **the 5 TB is a safety figure, not what the read is expected to use**. With less than that the read still runs, with a warning; it is refused only when less is free than half the data, not counting indexes. By these ratios a 5 TB volume holds a first and a second read, though the second one starts with a warning because the first snapshot takes part of the room. The two taxi figures add up peaks that were not recorded together, so they are upper limits.

**On a host with fewer than 8 CPUs** the whole dump is on disk before the conversion, so a read really uses more than the size of the tables: about 6.1 TB for a first read and 6.8 TB for a second (1.22× and 1.37×, what the whole volume reached on the taxi table with the full dump kept, on a 16-vCPU host). The check warns there below 9 TB free (1.8×). Hosts of 8 to 15 CPUs were not measured.

**When it can be more.** Data that Parquet cannot compress (images, encrypted or random bytes) makes a snapshot close to the size of the data (the synthetic random binary table above peaked at 1.8×), and none of these figures cover it. Neither do they cover a database of many tables, or a source that is dumped faster than the taxi table was.

## Disk for a PostgreSQL snapshot: the snapshot folder is the one that fills

A snapshot of a PostgreSQL server has no dump. Each table is copied straight into a Parquet file in the server's **Local folder**, so the working folder is not involved and the snapshot folder is the only one that has to have the room.

**What DBTrail checks.** Before a snapshot starts (the first copy after `server add`, **Read database now**, `snapshot run`, a scheduled full read), DBTrail reads `pg_table_size` of every table the snapshot copies: the publication's tables, in the schemas the server records. That is the heap and its TOAST without indexes, which a snapshot does not hold, and a partitioned table published through its root counts by its partitions. PostgreSQL reads those sizes from the files as they are, so they are current. It compares the sum with the free space of the Local folder, measured where the folder will be created when it does not exist yet:

- Less than **1 GiB free** in the snapshot folder: the snapshot is **refused** before anything is read, and before the replication slot is created. This is the room DBTrail keeps free when it writes a snapshot update, so below it no update would be written afterwards either. The message gives what is free, the 1 GiB, and the size of the tables.
- Less free than **1.3× the tables' size**: the snapshot runs, with a warning that it may fail with a full disk. Once it has written its snapshot the note says "This read fit. The next one may not."
- The sizes cannot be read, or the free space cannot be measured: the snapshot runs, and says the check did not run. A guess never refuses a snapshot.

**Why the size of the tables does not refuse.** A snapshot is compressed (zstd), and how much depends on the data. Measured on PostgreSQL 16, as the snapshot's size over `pg_table_size`:

| Table | Snapshot / table size |
|---|---|
| The same text in every row | 0.007× |
| Order rows (numbers, a status, dates, short text) | 0.22× |
| Long text PostgreSQL already compressed in TOAST | 0.20× |
| Random hex text, half the rows deleted | 0.31× |
| Random UUIDs and numbers | 0.65× |
| Random hex text | 0.69× |
| Random `bytea` (written as hex) | 1.22× |

No fraction of the tables' size is a line every real snapshot stays above, so refusing by it would turn away snapshots that fit. The warning uses the highest ratio measured, rounded up: it comes early for ordinary data and was not late for any of these. For a MySQL or MariaDB server the same holds for the folder the Parquet goes to: a small one is a warning, never a refusal.

**Tables the sizes say little about.** Three kinds of table have rows the reported size does not cover: one kept by a table access method other than PostgreSQL's own heap (a columnar or compressed store), which can report a compressed size; one with child tables by inheritance (`INHERITS`, or a TimescaleDB hypertable), whose rows are read with it and stored elsewhere; and a foreign table among a partitioned table's partitions. The check counts those tables and names the two largest, and when the free space covers the reported sizes its note opens with "Disk check cannot tell whether this snapshot fits" instead of saying there is room. The same goes for a table the server gave no size for.

**What you see.** The same places as for a MySQL full read: the snapshot's status, its run history and detail, the schedule card, and the message after a snapshot you started yourself. A refusal is recorded as a disk failure, so the schedule does not answer it with another full read into the same disk.

**More room.** Free space in the snapshot folder, or give the server a Local folder on a bigger disk (Snapshots page, under Where and how often).

**From the command line.** `bintrail-pg baseline` writes where `--output` says and does not run this check, as `bintrail baseline` does not for MySQL: the check belongs to the snapshots DBTrail takes for a server it manages. `bintrail-pg doctor` does not report it either: it does not know the snapshot folder, and may run on another machine.

## Kubernetes: three sizes measured on EKS

Both Helm charts (`deploy/helm/dbtrail` and `deploy/helm/dbtrail-postgres`)
ship `values-small.yaml`, `values-medium.yaml` and `values-large.yaml`, one for
each node size. Install with `-f deploy/helm/<chart>/values-medium.yaml`, or
copy the numbers into your own values file. Without a file the chart takes the
16 GB machine of [Memory](#memory).

| | Small | Medium | Large |
|---|---|---|---|
| Node | 8 GB (t3a.large) | 16 GB (m7a.xlarge) | 32 GB (m7a.2xlarge) |
| console / router / history store | 2400M / 2000M / 1600M | 5000M / 4800M / 3600M | 10000M / 11000M / 7000M |
| `SQL_MEMORY` (console and router) | 512MB | 2GB | 3GB |
| Volumes: state / history | 20Gi / 20Gi | 120Gi / 50Gi | 160Gi / 100Gi |
| A source of 5 GB | yes | yes | yes |
| A source of 50 GB | no | from 0.169.0 | yes |
| USD an hour, the node alone | 0.075 | 0.232 | 0.464 |

Prices are us-west-2, on demand, Linux, as of 2026-12-07, without the EKS
control plane (0.10 an hour) or the volumes.

What was measured, on EKS 1.37 with gp3 volumes and DBTrail 0.168.0: one
install on each node, a MySQL 8.4 and a PostgreSQL 17 in the same cluster as
the sources, 50 and then 1,000 new rows a second for 8 minutes each, and two
heavy reports at a time on the port the whole time.

With a source of 5 GB, the files as shipped:

| | Small | Medium | Large |
|---|---|---|---|
| First copy, MySQL / PostgreSQL | 313 s / 173 s | 126 s / 54 s | 108 s / 57 s |
| Heavy reports a minute, MySQL, at 50 / 1,000 rows a second | 5.3 / 3.8 | 16.7 / 16.0 | 33.2 / 31.9 |
| Heavy reports a minute, PostgreSQL, at 50 / 1,000 rows a second | 13.1 / 11.3 | 34.4 / 30.1 | 103 / 89 |
| Reports sent to the source for lack of memory | PostgreSQL: 30 of 205 | none | none |
| Capture caught up after the writes stopped | 2 to 7 s | 5 to 14 s | 9 to 18 s |
| Containers stopped or restarted | none | none | none |

The reports were the same three joins and groupings over the orders table on
both ports; the two sources do not hold the same rows, so do not compare a
MySQL column with a PostgreSQL one. The copy was refreshed every 5 minutes,
and a report read a copy 2 to 3 minutes old in the median. With the router of
an earlier small file, 1200M, the PostgreSQL port was stopped for memory 4
times in the same test and 90 of 162 reports failed; 2000M with `SQL_MEMORY`
512MB is what fixed it.

- **The first copy is the largest single need for memory.** It sorts each
  table's key index after reading it. Up to 0.168.0 that sort took 4 GB whatever
  the container's limit, so at 50 GB only the large size finished its first copy
  (PostgreSQL in 715 s, MySQL in 1,403 s); the console of the small and medium
  sizes was stopped for memory each time. From 0.169.0 the sort takes the
  snapshot's share of the container: medium then finished the same first copy
  in 741 s (PostgreSQL) and 1,298 s (MySQL). Small still did not: its
  PostgreSQL console was stopped for memory twice, a minute into the largest
  table's key index. Plan small for sources up to about 5 GB. These runs are from
  before #3871: until then the key index build also held every record of the
  table in memory, outside that share, about 32 MB per million rows. They were
  not repeated after it.
- **At 50 GB, large answered** 13.0 / 11.7 heavy reports a minute on
  PostgreSQL and 4.1 / 4.0 on MySQL (50 / 1,000 rows a second), all from the
  copy, with no restart.
- **After the first copy, memory is mostly file cache.** Kubernetes counts it
  against the limit but takes it back when needed, so a container at its limit
  is not about to be stopped. `memory.stat` in the container (`anon` against
  `file`) tells the two apart.
- **Disk.** After the first copy the state volume held up to about 1 GB for each
  GB of the source (3.2 to 4.6 GB for 5 GB; 27 GB for a 51 GB MySQL and 43 to
  46 GB for a 50 GB PostgreSQL), and a full read needs about
  the size of the source again while it runs ([above](#disk-for-a-full-read-the-dump-is-on-disk-before-it-is-parquet)).
  The history volume grows with the rows written, not with the size of the
  source (see [the sizing formula](#the-sizing-formula)).
- **Small refuses a 50 GB source before reading it.** Its 20Gi state volume is
  too small for the full read, and the snapshot says so ("not enough free disk
  space for this snapshot: the full read was not started") without touching
  the source.
- **Two installs copying one MySQL at the same time can wait on each other.** In
  the test, a full read's table flush waited behind another install's long
  read for 40 minutes. Take first copies one after the other.

## Monitoring

The index is a regular MySQL table — every tool you already have works. The primitives DBTrail exposes:

- **`bintrail doctor --retain <window>`** — runs this page's math for you: it measures events/day and bytes/event from the last 24 hours of partition statistics and projects the steady-state size over the retention window. When it can also measure the index's free disk space — FAIL when the projection exceeds it, WARN above 70%. Two ways it measures that: when the index MySQL is on the same host (loopback/socket DSN) and its `@@hostname` matches this host's; or, on the bundled `docker-compose.yml` stack, via a dedicated read-only mount of the index's datadir volume into the daemon container (the index runs in its own container there, reachable only over TCP, so the loopback check alone could never fire — see [docker.md](./docker.md)). BYO index deployments that hit neither path get a SKIP, with the projection and the ≥30% headroom guidance instead of a hard number — it never goes silent-green without saying so, and it names which path was missing (no read-only datadir mount, a mount it cannot read, an index at another address, or an index on a local address whose server it cannot confirm is this host) instead of assuming where your index runs. The same check runs in `bintrail up`'s preflight with your actual `--rotate-retain`.
- **The web interface's Status page** shows the same check for the selected server, as an **Index disk** card (index size, write rate, the size it settles at for the configured retention, free space and how long it lasts at the current rate) plus a warning box on the doctor's warn and fail grades. Under `bintrail-console watch` the retention is what the selected server's index actually rotates on: the retention saved in the web interface when there is one; otherwise the retention the daemon was started with (`--rotate-retain` or `BINTRAIL_ROTATE_RETAIN`), which applies to every index; otherwise the window that index records (each index keeps the retention it was created under, so an index older than the 48-hour default keeps its own). The card names which of the three it used. One case is not a window in force: when that index holds history more than twice as old as the window it records and no retention was ever chosen, the rotation loop refuses to delete it (the upgrade guard, see [rotation-and-status.md](./rotation-and-status.md)) and deletes nothing at all. The card then says the server keeps everything, shows no steady size, and warns that the index grows without limit until a retention is chosen, with how long the free space lasts. Rotation off grades as unbounded growth, since that daemon is the one that would rotate. The standalone `bintrail-console serve` runs no rotation, so it reports the window as not known and projects no steady-state size; only the free-space floor (under 3 days of writes) still warns there. Free space follows the same two measurement paths as `doctor`; when neither applies the card says "not measurable from here" rather than showing a number, and names which path was missing: no read-only mount of the index data directory (the fix is `BINTRAIL_INDEX_DATADIR_RO` plus the mount, as the bundled `docker-compose.yml` wires them), a mount configured at a path the daemon cannot read, an index reached at another address, where it suggests no local mount at all because that would measure the wrong volume, or an index on a local address whose server it cannot confirm is this machine (what a port-forward or a tunnel looks like), where the mount is suggested with the warning to point it at the index's own data directory and nothing else. See [console.md](./console.md).
- **Reading the free-space figure.** "Free space lasts N days" (the API's `free_space_days_at_write_rate`) is the free space divided by the gross write rate, with nothing subtracted for what rotation frees. Under a retention window it is not when the disk fills: an index at its steady size is not growing. It is how long the volume lasts if rotation stops, and the check warns when that is under 3 days, whatever the window. The 3 days do not shrink with a short window because a stalled rotation fills the disk at the same gross rate either way; they are the time to notice and act. `GET /api/capacity` returns `days_until_full` only for an index with no retention window, where the same number is a forecast. The verdict is `status` and `reason`.
- **`bintrail status --index-dsn …`** — per-partition row counts (InnoDB *estimates*, fine for capacity planning), per-file indexing progress, and archive totals (`Total size: X GB`) from `archive_state`.
- **Per-partition size over time**, straight from SQL — this is your growth trend:

```sql
SELECT PARTITION_NAME,
       ROUND((DATA_LENGTH + INDEX_LENGTH) / 1024 / 1024) AS size_mb,
       TABLE_ROWS AS rows_estimate
FROM information_schema.PARTITIONS
WHERE TABLE_NAME = 'binlog_events' AND PARTITION_NAME IS NOT NULL
ORDER BY PARTITION_NAME;
```

- **`archive_state`** — `file_size_bytes` and `row_count` per archived partition, queryable with plain SQL for the cold-tier trend.

Alert on three things:

1. **Free disk on the index volume** below your headroom margin (the standard node alert — but pointed at this volume specifically, because here disk-full means data loss, not just downtime).
2. **Rows landing in `p_future`** (visible in the query above) — it means partition pre-creation/rotation isn't running, the first symptom of unbounded growth.
3. **Capture keeping up**, which the first two cannot see. A volume that is slow rather than full reaches the same permanent gap with plenty of free space and no `p_future` rows, as described above. Alert on `bintrail_stream_replication_lag_seconds` for a stream falling behind and on `time() - bintrail_stream_last_flush_timestamp_seconds` for one that has stopped, since the lag gauge freezes when nothing is being processed. Both rules ship in [deployment.md §7](./deployment.md). Without a metrics stack, `bintrail status --fail-on-lag <duration>` is the equivalent exit-code check for cron.

For InnoDB server tuning (buffer pool, redo log, flush settings — RAM and throughput concerns, not disk footprint), see [deployment.md §3](./deployment.md); for the rotation/archive mechanics and `--retain` semantics, see [Rotation and Status](./rotation-and-status.md).
