# bintrail-console

`bintrail-console serve` serves an embedded, **read-only, single-operator** web
UI over an existing index. It is the MCP server with a web face: the same query,
recovery, and status engines, reached from a browser. Browse indexed row events
with full before/after diffs, and generate recovery (undo) SQL — all without
leaving the terminal that started it.

The web interface ships as its own binary (and Docker image,
`ghcr.io/dbtrail/bintrail-console`), separate from the core `bintrail` CLI —
install it only where an operator wants the UI.

The web interface **never executes SQL**. Recover produces a transaction-wrapped
script you copy or download and apply yourself after review, exactly like
`bintrail recover --dry-run`.

> **Scope:** event browsing, recovery-SQL generation, index status, and — when a
> baseline is configured — **single-row point-in-time reconstruct** (a row's full
> state "as of T" plus its history). Full-*table* reconstruction (mydumper output)
> stays in the offline `bintrail reconstruct` CLI.

## Usage

```sh
bintrail-console serve --index-dsn "user:pass@tcp(127.0.0.1:3306)/binlog_index"
```

On start it prints the URL to open. On a fresh install the first visit is a
**"create your password"** screen (see [Password login](#password-login));
after that, you sign in:

```
The DBTrail web interface (read-only) is running. Open:

    http://127.0.0.1:8090/

First run: open the URL and create your username and password.
```

Or serve it **alongside a live stream** in one process with
`bintrail-console watch` (the daemon formerly known as `bintrail up
--console`: `up`'s preflight + init + stream plus the web interface and the
multi-server control plane):

```sh
bintrail-console watch --source-dsn "$SRC" --index-dsn "$IDX"
```

`--console-listen` / `--console-token` (or `BINTRAIL_CONSOLE_LISTEN` /
`BINTRAIL_CONSOLE_TOKEN`) customize the bind and token; a single Ctrl-C drains
both the stream and the web interface. Passing `--baseline-dir` or `--baseline-s3`
(or `BINTRAIL_CONSOLE_BASELINE_DIR` / `BINTRAIL_CONSOLE_BASELINE_S3`) enables
the baseline-gated Time-travel surface here too, so one process serves the live
stream **and** point-in-time reconstruct:

```sh
bintrail-console watch --source-dsn "$SRC" --index-dsn "$IDX" --baseline-dir /var/bintrail/baselines
```

With an S3 baseline (`--baseline-s3`), the `watch` process reads S3 at request
time using the ambient AWS credential chain, same as standalone `serve`,
but note the plain stream daemon didn't need AWS credentials before.

For a TLS-requiring source (RDS, Aurora, Cloud SQL), `watch`'s own stream
accepts `--ssl-mode` / `--ssl-ca` / `--ssl-cert` / `--ssl-key` (env
`BINTRAIL_SSL_MODE` / `BINTRAIL_SSL_CA` / `BINTRAIL_SSL_CERT` /
`BINTRAIL_SSL_KEY`), same semantics as `bintrail stream` — see
[streaming.md → TLS/SSL for managed MySQL](streaming.md#tlsssl-for-managed-mysql-rds-aurora-cloud-sql).
The default stays `--ssl-mode preferred` (opportunistic, no certificate
verification).

> **Scope of `--ssl-mode` under `watch`.** The flag encrypts `watch`'s own
> **stream** connections: the source replication and the index *write*. It does
> **not** currently cover the web interface's own index *reads* (the connections the
> multi-server manager opens to serve the web UI). Encrypt those index
> connections by adding a `tls=` parameter to their DSN (`...?tls=true`, or
> `?tls=skip-verify` for self-signed dev certs), the same knob the offline read
> commands use. If your index MySQL is reached over loopback or a
> private network this is moot; over an untrusted network, set `tls=` on the
> index DSN in addition to `--ssl-mode`. The MySQL port is served by another
> process, the router: see
> [time-travel-sql.md](time-travel-sql.md#the-router-the-process-that-serves-the-port).

Open that URL in a browser. A left **sidebar** groups the views (Time-travel
appears only when a baseline is configured), with a **server switcher** at the
top (see [Managing servers](#managing-servers)) and a **⌘K command palette**
(also reachable from the "Search & commands" button) for jumping between views
and searching events:

1. **Overview** (landing) — what changed recently and where. It keeps
   itself current: every five seconds it asks whether the index gained a
   change (`GET /api/events/head`, which carries no row data), and re-reads
   the recent changes only when it did. The two
   expensive reads, the all-time count and the coverage card, are limited to
   once a minute while changes keep arriving and run every five minutes when
   none are. Each request carries a deadline of its own, so a locked table or
   a host that went away ends as a refusal the page reports rather than a
   page that sits there looking healthy. A hidden tab asks nothing and
   catches up the moment it is shown again; a refresh that keeps failing says
   on the page since when it has not updated, one the server refuses says it
   stopped, and figures whose own read failed say they are the ones from
   before. Nothing is repainted: the cards fill in place, an unchanged list
   is left alone, the address does not change, and a
   keyboard focus on an Undo button survives a newer change landing above
   it.

   One small line sits under the drawing, for what the drawing does not say:
   **Running for** (how long this process has been up, with the instant it
   started) and **Disk** (free space on the index volume, the size of the
   change history and how much it grows a day). The running version is in
   the sidebar's foot. Only the disk item takes a
   colour, a dot before it, and it is the doctor's own verdict from
   `GET /api/capacity`: green when it fits, amber or red with the reason in
   words when it does not. A disk that could not be measured is never green,
   and a read that failed says so instead of showing a figure. The disk item
   opens Status, where the full reading is. Both reads are made again on the
   page's slow refresh (once a minute while changes arrive, every five
   minutes when none do). While the page cannot reach the daemon both
   items say they could not be read, and they are read again on the first
   request that succeeds, so a restart shows as one. "Running for" is counted
   on the browser's clock from the daemon's start time, so a browser clock
   that is off by an hour is off by an hour here too; the "since" line under
   it is the daemon's own.

   While the selected server (on `bintrail-console watch`) has no backup yet,
   a **Getting started** list at the top shows each step from adding
   it: create the index database, connect to the source, read the table
   structure (not for PostgreSQL, whose stream saves it when changes arrive),
   start capturing changes, capture the first change, and take the first
   backup. When DBTrail cannot create that backup, the step still shows,
   waiting, with the reason: creating backups is turned off for the daemon
   (see `BINTRAIL_CONSOLE_BASELINE_TRIGGER` below), or the server has no
   backup location of its own. It is left out only for a PostgreSQL server
   with no replication slot or publication (the server form refuses to save
   one), which cannot capture either, so its capture steps are the ones to fix
   first. Each step is waiting, running, done or failed;
   a failure shows the error and what to do, and capture with no change on the
   source yet is shown as running, not stuck. The list goes away once a backup
   exists. What keeps it up is a backup step that FAILED, which is not a done
   one, so a backup that failed last night on a server backed up last week
   says so instead of vanishing. A capture step that failed does not: this is
   a list of setup steps, not a health indicator, and the Overview already
   says on its own when it has stopped updating, which is where a dead stream
   belongs. Capture failing before any backup exists still keeps the list, by
   the same plain rule. A backup counts whoever made it,
   since the server reads that server's own backup locations, so one taken
   before a restart or from the command line ends the step; a location that
   cannot be read is said on the step rather than taken for "no backup". Each
   server's locations are read at most once a minute for a sequence of asks,
   because reading an S3 one is a listing over the network. It is a reuse
   window and not a lock, so two tabs asking at the same instant can both
   miss it and both read.
   Then a **Restore
   coverage** card answering "to when can I restore, right now?" — any point
   between the delta-coverage floor and the last *indexed* event (never the
   wall clock; the **last change** chip says how long ago that edge is, in
   plain hours and minutes, red while capture is stalled, green while it
   keeps up and neutral on a server nobody is writing to), the
   continuity verdict, and — with a baseline source configured — the
   full-table restore window plus any table whose newest baseline predates
   coverage. It degrades loudly on `gap_lost`/`unavailable`/`unknown`/an
   empty index; a gap that was acknowledged (`gap_acknowledged`) shows a
   neutral `changes lost, on record` chip with a line saying when, never the
   green `continuity ok`, for as long as that moment is inside the window of
   changes still held (once the oldest hour held is after it, the card says
   `continuity ok` again), and full-table coverage that could not be evaluated says so
   instead of rendering as "nothing broken".
   The drawing of the path from your database to its copy gives the copy's
   age as the age of its **data**, from the newest change the copy holds,
   with "data as of HH:MM" under it, and "written HH:MM" beside that when the
   copy's files are a minute or more younger than its data ([#2201](https://github.com/dbtrail/dbtrail/issues/2201)).
   An update made while capture is an hour behind writes a copy whose data is
   an hour old, however recently it was written. Each update records the
   newest change it folded (the later of what the snapshot it started from
   held and the index's newest row when it started, which is at most the
   newest change and never past it: indexing an older binlog while capture
   runs makes it read older until the next live batch); a full read
   holds the database as of its own time. A snapshot with no such record (made
   by the command line, or before this record existed) is shown as at least
   as old as capture's lag, since a copy cannot hold a change capture has not
   read. The age is never negative; an update's
   record is on the source's clock, so a source clock running ahead of this
   machine makes the age read short by that much. When the gap between the source and
   the index keeps widening for several minutes (see `lag_growth` below)
   while capture still indexes new changes, only slower than the source
   writes them, or while the source says capture is behind, the binlog arrow
   says **falling behind** and a card names the
   first things to check: the `doctor` check "Index buffer pool" (an index
   MySQL still on the 128 MB default cannot keep up with a busy source) and
   the source's write rate. On a database nobody writes to the same gap
   widens by itself, and so does a capture that indexes nothing at all; only
   the source can tell those two apart, so without one of those two signals
   nothing is said.
   Below it: a **Recent changes** list (each row opens Events, with an
   inline **Undo**) and, under **Restore window and figures**, the restore
   window, the table-coverage check and two tiles: **changes indexed** (an
   all-time estimate the index already keeps, so reading it costs nothing)
   and **most recent change**. The page does not count changes over the live
   window: that count had to read every retained event, which on a large
   index took minutes for a few figures. The page paints progressively: the
   frame and per-card placeholders appear immediately, and each card fills as
   its own fetch lands, so one slow read cannot hold the whole page. The
   starting point for "what happened?". For history older than the live
   retention, use Events with time filters or `bintrail query`.
2. **Events** — a smart search box (free text plus `type:`, `pk:`, `col:`, and
   `schema.table` tokens) with an expandable **Filters** panel. Each row expands
   in place to a before→after diff; `j`/`k` move the cursor, `↵` expands, `u`
   jumps to Recover. Results are **paged**: `‹ Newer` / `Older ›` walk the
   stream a page at a time, and the header states where you are
   (`showing 1–100 of more`, or `showing 201–247 of 247 (end)` once you reach
   the bottom) rather than restating the page size. Paging is keyset-based —
   the cost of page 40 is the cost of page 1 — and each page is still bound by
   the same result cap; editing any filter returns you to page 1.
   **Export JSON / Export CSV** export *every match of the current search*, up
   to the endpoint's 1000-event cap, not just the page on screen; if the search
   has more than that, the web interface says so instead of handing you a silent
   prefix. Rows and exports include `connection_id` (the transaction's
   originating thread number) but never `query_text`/`query_hash`.
3. **Schema changes** lists every CREATE, ALTER, DROP, RENAME and TRUNCATE
   the stream recorded for this server, newest first: time, table, type, the
   statement and its binlog position. Filter by schema, table, type and time
   range; the same result cap as Events applies, and the page says when more
   exist. Changes detected in the same second list in binlog order. Under an
   access policy, rows are scoped by the table the index attributed each
   statement to (a statement naming several tables is attributed to the
   first), and the statement text itself is withheld, because it can carry
   values and name other tables; time, table, type and binlog position stay,
   and the page says what it left out.
4. **Time-travel** — single-row point-in-time reconstruct, drawn as a timeline
   (baseline snapshot → each change, with a **Restore to this state** jump to
   Recover). Appears **only when a baseline is configured**
   (`--baseline-dir`/`--baseline-s3`); otherwise it is hidden, never shown
   empty. See [Time-travel](#time-travel-reconstruct).
5. **Recover** — filter schema / table / PK / time, preview the affected rows
   with before→after diffs, then **Generate undo SQL** and copy/download the
   script. Arriving via an **Undo** action scopes it to that row and shows a
   context banner; it fills in **Until** from the event you clicked and leaves
   **Since** open. Timestamps are second-granular and the bound is inclusive,
   so the window closes at the **end of that event's second**: every change to
   the row up to there is reversed — including events that happened *after*
   the one you clicked, inside the same second — not only the event you
   clicked. **Since** narrows the window but cannot split events within a
   single second; use `--limit-per-pk` for that.
   When you undo a `DELETE` on a foreign-key **parent** whose
   children InnoDB cascade-deleted *below* the binlog (MySQL ≤ 8.x / MariaDB) —
   or an `UPDATE` of a referenced key whose `ON UPDATE` cascade rewrote them just
   as invisibly —
   Recover **auto-detects** it and folds the invisible children into the same
   script — no separate tab, no extra step. **Nothing is ever executed.** See
   [Recover and cascade](#cascade-recovery).
6. **Status** — index health: partitions, coverage, stream lag, archives, and a
   first-class **stream-continuity** signal — a green "✓ No gaps in captured
   stream" badge when the captured range is contiguous, or a red "⚠ Events
   permanently lost" record when an unfillable gap (or a lost PostgreSQL slot)
   was detected. Both fire for any source family. See
   [the continuity signal](rotation-and-status.md#stream-continuity-no-data-lost).
   A **Running with** panel gathers what this DBTrail is running with for
   the selected server, in four columns, each led by its one figure (the
   server, the schedule, the memory per statement, how long history is
   kept). The size and the free space are in the Disk panel, so they are
   not repeated here. The four groups: the source
   (address, schemas, position), the copy for SQL (the saved schedule and
   whether it can run, how the next run will be made, and the keep count
   where this machine applies one), SQL on the copy (memory per statement,
   statements at once, disk past that memory, how many unmerged changes a
   statement's tables may carry) and the index (how long change history is
   kept, how often rotation runs, size and growth, free disk). A value says
   where it came from: the default, saved in the web interface, or set where
   DBTrail starts. The list is read-only, a summary of settings that are
   changed on their own pages, and it repeats what each read states without
   concluding from it: a server with no saved schedule reads "none saved",
   not "never updated", and the keep count is shown only where one applies.
   A value that could not be read says so. The reads behind it that a
   session may not make (`GET /api/servers` without `servers:read`,
   `GET /api/sql-settings` and `GET /api/rotation` without `settings:read`)
   are not made, and read "not available to this session".
   A **Disk** panel draws the projection `bintrail doctor` computes for the
   selected server. The free space on the index volume is its one large
   figure. A bar shows the volume as the index sees it: the change history
   now, the growth still ahead of it until rotation holds it steady
   (striped), and what stays free. One line under it gives the write rate
   and how long history is kept; how long the free space lasts at that rate
   is added for every grade but a passing one, where it is not a forecast.
   The grade is the doctor's, on a chip and in the colour of the growth
   segment; a warn or fail grade also renders a box above the panel saying
   what fills the disk and what fixes it. Free space that was not measured
   draws no figure and no bar. Two things it says rather than
   guesses: free space that this process cannot measure reads "not
   measurable from here", never a number, and the card names why it could
   not measure it plus the fix when there is one (mount the index data
   directory into the `bintrail-console` container read-only and set `BINTRAIL_INDEX_DATADIR_RO`
   to the mount point, the way the bundled `docker-compose.yml` does; an
   index reached at another address gets no such suggestion, because a
   mount that is not the index's would report the wrong volume's free
   space, and an index on a local address whose server the daemon cannot
   confirm is this machine, which is what a port-forward or a tunnel looks
   like, gets the suggestion with that warning attached); and the
   standalone read-only `serve`, which runs no rotation of
   its own, reports the retention as "not known here" instead of grading an
   index another process rotates as unbounded. See
   [capacity planning](capacity.md#monitoring).
7. **Protect** — **Snapshots**, one page for the copies, the checks and the
   settings (#1573; on a standalone `serve` the parts only the watch daemon
   can run are left out). Its top half is the selected server's
   snapshot listing; each row expands to its tables, sizes and how long the
   backup took; for a backup in a local directory, how each table was made
   (read from the database, built from the recorded changes, or reused
   unchanged; with table deltas this is read from the newest file of the
   chain beside the table, since the table file itself is carried forward
   on every update) and one line saying when the database was last really
   read under this backup, how long before it, and how many updates were
   built on that read since, because a backup that looks recent can rest on
   a read days older ([#1570](https://github.com/dbtrail/dbtrail/issues/1570));
   and a **Download (.tar.gz)** of the whole snapshot — the
   archive includes a `views.sql` with relative paths, so unpacking it and
   running `duckdb -init views.sql` from inside the folder opens every table
   ([#1583](https://github.com/dbtrail/dbtrail/issues/1583)); plus
   **Read database now** and — for a server with its own local backup directory —
   **Restore to a moment**, which folds a chosen past instant into a NEW
   discoverable snapshot in the same store, and **Build a .sql backup for
   any moment**, which folds a chosen instant into a mydumper-format dump
   downloaded as one `.tar.gz` — load it with `myloader`, nothing from
   bintrail needed on the restore side; to look at it beside the live
   tables, load it into a scratch database with `-s <database> -B scratch`
   ([query-and-recovery.md](./query-and-recovery.md#loading-the-output)
   has both ways, and the restore over the original) (for a PostgreSQL server the archive
   holds one `<schema>.<table>.sql` file per table instead, each loaded with
   `psql -v ON_ERROR_STOP=1 -f <file>`; [postgres.md](./postgres.md#full-table-snapshots)
   says what such a file makes and what it leaves out); the build is a full plaintext copy
   of every row, staged on the daemon's disk in the working folder, which
   is beside DBTrail's own data unless `BINTRAIL_CONSOLE_BASELINE_STAGING`
   or a folder saved in the web interface by 0.85 to 0.88 says otherwise; [capacity.md](./capacity.md) has
   the cases where it stays under the system temp folder). Its
   **Checks** section (`watch` only) runs
   `bintrail verify` and shows past runs, and **Where and how often** holds
   every setting that shapes a backup. The first two produce and validate the
   artifacts a restore depends on, so they are operations rather than
   settings; they lived on the old Storage page until they outgrew it, then
   on two pages of their own until #1573 put the whole job on one.
   A staged `.sql` build does not stay on disk: it is removed as soon as a
   download completes, 4 hours after the build finished if nobody
   downloaded it (the Ready line shows the deadline and the size), when a
   new build for the same server starts, or when the daemon restarts (every
   build a previous process left behind, finished or interrupted, is removed
   at startup). If a removal fails, the build keeps its state, the card says
   why, and the daemon retries every minute. If a new build starts and the
   previous one cannot be removed, the new build still runs and stays
   downloadable; its status names the previous build's directory until that
   removal succeeds. The .sql lane on Snapshots shows what is staged on
   the machine while it exists, previous builds that could not be removed
   included (#1867; it was on the This daemon page).
8. **Settings** — the backup settings live in the **Snapshots** page's
   "Where and how often" section (every parameter that shapes a
   backup or a snapshot, with its provenance — see
   [Where and how often](#where-and-how-often-snapshotssetup);
   on `serve` only the editable per-server half renders, since it is
   the one editor of a server's backup location), and under `watch` only:
   **Retention** (rotation policy and
   per-source S3 archiving — see
   [The Retention page](#the-retention-page))
   and **Rotation** (opens the rotation dialog). The **This daemon** page
   was dissolved in #1867: its usage-telemetry card is on **Status**, its
   AWS credential signals sit under the S3 field of a server's snapshot
   setup, and its staged .sql downloads under the .sql lane on Snapshots;
   `/daemon` still works and lands on Status.

Every view whose subject has a page on www.dbtrail.com/docs (Events, Restore,
Snapshots, Storage, MCP Server, MySQL clients) shows a small **Docs** link beside
its title. It opens that page in a new tab and is a plain link: the web interface
makes no request for it, so it costs nothing on an air-gapped host. Views with
no page of their own show no link.

## Managing servers

The header has a server switcher and a **Servers** button: add, edit, and
remove named connections to DBTrail index databases, and switch every view
between them. The registry is a **local YAML file on the host that runs `bintrail-console`**
(`~/.config/bintrail/console-servers.yaml` by default, override with
`--servers-file` / `BINTRAIL_CONSOLE_SERVERS`) — adding a server registers a
connection for browsing; it does **not** start monitoring. Monitoring still
starts with `bintrail up` / `stream` against that server (or from the UI
under `watch` — see the control plane below).

How it behaves:

- **The command-line entry.** `--index-dsn` (or `watch`'s stream index)
  appears as an ephemeral entry labeled by its database name, e.g.
  `bintrail_index (cli)`: it is never written to the registry file and cannot
  be edited or deleted from the UI. With at least one saved server,
  `--index-dsn` becomes optional: the daemon can start registry-only.
  **It is a connection to the daemon's own index database, not a monitored
  source** — under source-less `watch` nothing ever streams into it (each
  added source gets its own per-source database). For that reason a
  source-less `watch` daemon **hides it entirely**: a fresh install lists no
  servers (the switcher shows "no servers yet" and the Servers dialog is
  empty), and the views render against the internal index underneath until
  the first server is added (a note under the switcher says so — the
  internal index is not guaranteed empty, e.g. after restarting without a
  previous `SOURCE_DSN`); the default selection is then the first server
  with a source configured (or the first saved one). The cli entry remains
  visible where it actually carries data — `serve`, and `watch` with
  `--source-dsn` (the main stream writes into it) — labeled by its database
  name and sorted last in the switcher.
- **Lazy connections.** Saved servers connect on first selection (with an
  eager ping, so a dead server fails the moment you switch to it, not on your
  first query). Editing a server's connection details closes and reopens its
  connection; editing only its baseline/archive settings keeps it.
- **Per-server selection is per-tab.** The selection rides an
  `X-Bintrail-Server` header on each request — there is no server-side "active
  server" — so two browser tabs can watch two different servers.
- **Per-server Time-travel.** The reconstruct gate (baseline configured, no
  RBAC profile, archives enabled) is evaluated per server; the Time-travel view
  appears and disappears as you switch. A server's snapshot location is its
  own, or it has none: the process-wide `--baseline-dir`/`--baseline-s3` is
  the command-line server's location only. A server added from the UI gets a
  folder of its own. On the first start of a version with this rule, every
  saved server that had no location and read the process-wide one is given
  that value as its own, once, so it keeps reading what it read before. If
  the server file cannot be saved (written by a newer version, or not
  writable), the servers keep it for that run and the Snapshots page says
  the file was not updated. Several servers given the same location share
  it, and the Snapshots page warns once their snapshots mix there.
- **Test connection.** Each server (saved or being typed) has a write-free
  test. On a new server you are typing, it runs the source half of the startup
  checks Save runs (connection, binlog settings, grants, tables without a
  primary key or not on InnoDB) on the database as typed, and saves and starts nothing, so Test
  cannot pass a database that Save would refuse. A table without a primary key, or not on InnoDB,
  is a warning: Save starts capture for the other tables and leaves that one out until it is
  fixed. It refuses only when no table in the database can be captured. The index checks are left to
  Save, because one of them creates a probe database. On a saved server it
  probes the index: ping, MySQL version, latency, whether the database looks
  like a DBTrail index, and whether its schema is current. Testing a saved server
  reuses its stored password only for the stored host, port and user; testing
  a different host, port or user requires the password to be re-entered, so
  the saved credential is never sent to a destination the operator did not
  configure. When the server has an
  [S3 store](upload.md#a-store-per-server-from-the-web-interface), it also sends a
  `HeadBucket` for each of its buckets through that store.

Security notes specific to the registry:

- The registry file stores full DSNs **including passwords** (`0600`, directory
  `0700`) — the same secret-at-rest class as `shim.yaml` and `dump.key`.
- Passwords never travel to the browser. List/get responses carry parsed
  non-secret fields plus `has_password`; leaving the password blank on an edit
  keeps the stored one.
- The registry file also stores each server's S3 secret key, when one is set.
  Responses carry the access key and `has_s3_secret_access_key` only, and a
  blank secret on an edit keeps the stored one. A user who can only read
  servers can run `Test connection`, so it signs with a stored secret, or
  with the daemon's own credentials, only for the saved server's buckets at
  the saved server's endpoint.
- **The web interface never migrates the servers added in it.** The one schema
  migration (`EnsureSchema`, an idempotent ALTER) runs at startup on the DSN
  you typed on the command line — never on a DSN typed into a browser form. A
  registry index that predates the `connection_id` column returns an
  actionable `422` (run a writer command against it once) instead of being
  silently ALTERed.
- The registry file, the [auth file](#password-login) (written by
  set-password), and the [managed MCP token file](#mcp-endpoint)
  (`~/.config/bintrail/console-mcp-token.yaml`, SHA-256 only) are the only
  things `bintrail-console` ever writes. Each has a path override
  (`--servers-file`, `--auth-file`, `--mcp-token-file`, or the matching
  `BINTRAIL_CONSOLE_*` variable); in a container, point all three at a mounted
  volume or they are lost when the container is recreated. Their write
  endpoints sit behind the same bearer token and Host-header guard as
  everything else.

The registry file is versioned and forward-compatible: fields written by a
newer DBTrail survive load→edit→save round-trips on an older binary, and a
file written by a newer *schema* version loads read-only rather than being
rewritten lossily.

### From the terminal

Everything "+ Add server" does, as commands. They ask the DBTrail that is
already running, over the API the web interface uses, so a server added here
goes through the same checks and is saved in the same place.

```
dbtrail server add -h db1.example.com -P 3306 -u dbtrail -p
dbtrail server list
dbtrail server remove shop
```

`dbtrail` is the program the service runs, `bintrail-console`, under the name
people type. Both names take the same commands, and each says its own name in
its help and in the commands it suggests.

- **Linux packages:** `dbtrail` is in `/usr/bin`. It reads a file only the
  service's account can read, so run it with `sudo`.
- **Docker Compose:** the installer leaves `dbtrail` beside
  `docker-compose.yml`. It runs the command inside the container, and sends a
  `--defaults-file` of this machine along with it. Run it as `./dbtrail` from
  that folder, or link it once to type `dbtrail` anywhere:

  ```
  sudo ln -s "$PWD/dbtrail" /usr/local/bin/dbtrail
  ```

  An install made before this command existed gets it with one download,
  from the folder of `docker-compose.yml`:

  ```
  curl -fsSL -o dbtrail https://raw.githubusercontent.com/dbtrail/dbtrail/main/dbtrail.sh && chmod +x dbtrail
  ```

**`server add`** takes the mysql client's options. On a terminal, what you
leave out is asked for.

| Option | |
|---|---|
| `-h`, `--host` | Host of the database |
| `-P`, `--port` | Its port (default 3306; 5432 for a PostgreSQL) |
| `-u`, `--user` | The user DBTrail logs in as |
| `-p`, `--password` | Ask for the password. It takes no value: a password on the command line stays in the shell history and in `ps` |
| `--password-stdin` | Read the password from the first line of stdin, for scripts |
| `--defaults-file` | Read host, port, user and password from a MySQL option file. `-` reads it from standard input |
| `--name` | What to call the server (default: made from its address). SQL clients give it to DBTrail's port: `psql` as the database, `mysql` as the user. It cannot hold a control character (a line break, a tab), an invisible format character (a zero-width space, a text-direction override) or a line or paragraph separator; letters of any script are fine |
| `--schemas` | Comma-separated schemas to record (default: the ones DBTrail's user can read; see below) |
| `--flavor` | `mysql`, `mariadb` or `postgres` (default: asked of the server; a PostgreSQL has to be named) |
| `-d`, `--database` | PostgreSQL: the database to record |
| `--publication` | PostgreSQL: the publication that names the tables to record. You create it; DBTrail checks it |
| `--slot` | PostgreSQL: the replication slot, which DBTrail creates (default: `bintrail_<database>`) |
| `--forward-user` | The forwarding user: what the MySQL port, or the PostgreSQL port, runs statements as on this database when the copy cannot answer (default: asked for on a terminal for a MySQL, never for a PostgreSQL, which is asked about the capture account instead; or `[dbtrail-forward]` in `--defaults-file`) |
| `--no-forward` | Forward nothing: no forwarding user is asked for, and a PostgreSQL is not asked about the capture account |
| `--capture-account` | PostgreSQL: yes, the port may forward read-only with the user DBTrail connects with, only a `SELECT` whose every table is a table of the copy (default: asked on a terminal, no without one) |
| `--no-capture-account` | PostgreSQL: no, the port does not forward with the user DBTrail connects with |
| `-v`, `--verbose` | Also print how to turn on each optional improvement |

**Without `--schemas`**, a MySQL or MariaDB is recorded and copied for the
databases DBTrail's user can read, as the server itself answers it (roles
active on login, patterns such as `` `sh%` `` and partial revokes included).
The Connect screen (which has no **Schemas** field), the **+ Add server**
form with **Schemas** left empty and `CHANGE REPLICATION SOURCE TO` on the
MySQL port do the same. Two cases:

- The user has `SELECT` on `*.*` (granted to it, or on MySQL through a role
  active on login), and no partial revoke takes `SELECT` back from a
  database DBTrail records (`REVOKE SELECT ON mysql.*` is fine): every
  database is recorded, those created later too, as before. The server is
  saved with no list. On MariaDB, `SELECT` on `*.*` through a role gets a
  list of every database there is.
- Any other user: the databases it can read now are saved as the server's
  list, and `server add` and the Connect screen say it. A database created later, or granted
  later, is not recorded until you add it to the list:
  `dbtrail server edit shop --schemas shop,billing`. With more than 20,
  `server add` names 20 and says how to see them all
  (`server list --format json`); `server edit --schemas` refuses a value that
  still holds `<its list>` or `<database>`. It is the same with a
  pattern grant such as `` `sh%` ``: a new `shop2` is not recorded by itself.

A user that can read no whole database (`SELECT` on single tables only, a
role that is not active on login, no `SELECT` at all) is refused with the
`Readable databases` check, and nothing is saved. So is a source whose
databases cannot be asked: saved with no list, it would record every one. A
database whose name holds a comma, or a space at either end, cannot be in a
list; it is left out, and `server add` names it. Servers added before this
keep what they were saved with, and `server edit --schemas ""` still means
every database.

`--defaults-file` reads the format of `~/.my.cnf`. It reads `[client]`, then
`[dbtrail]`, which wins, so one file can hold your own login and DBTrail's:

```ini
[client]
host=db1.example.com
user=root
password=...

[dbtrail]
user=dbtrail
password="a password with a # in it"
```

The forwarding user goes in a group of its own, `[dbtrail-forward]`. Only
that group is read for it, never `[client]` or `[dbtrail]`, whose user is the
one DBTrail records changes with:

```ini
[dbtrail-forward]
user=shop_fwd
password=...
```

Only the file you name is read: never `/etc/my.cnf` or `~/.my.cnf` by
themselves, and `!include` lines are not followed. An option on the command
line wins over the file. A file that connects through a `socket` and names no
host is refused: DBTrail connects over the network.

Each check is printed as it would be on the Connect screen. One that fails
comes with its fix, nothing is saved, and the command exits 1 (a PostgreSQL with
a block to paste gets [a shorter answer](postgres.md), and `-v` prints every
check):

```
Checking db1.example.com:3306 as dbtrail ...
  FAIL  Source MySQL connection
        failed to ping MySQL: Error 1045 (28000): Access denied for user 'dbtrail'@'10.0.0.7' (using password: YES)
        Check that your MySQL answers from the machine DBTrail runs on:
          mysql -h <host> -P <port> -u <user> -p
        On RDS or Aurora, its security group must allow inbound connections from that machine on the database's port.
the database was not added: 1 check failed. Fix it and run the command again
```

`tip` marks something optional, which DBTrail works without.

**`server list`** prints each server's name, address, user and whether its
changes are being recorded (`running`, `pending`, `stopped`, `failed`, ...;
`set at startup` for the one DBTrail was started with, which is not removed
here); `--format json` for scripts. **`server remove <name>`** stops recording a
server and takes it off the list, after asking (`--yes` does not ask). What
was already recorded and copied is kept.

**The first copy and the MySQL port.** `server add` leaves the MySQL port on:
adding the first server when nobody chose whether the port is on or off turns
it on, with Engine Routing on, and prints the port's password, which is shown
only then. It also saves that password on DBTrail's machine, so the client
opens there with nothing to type: `server add` prints the `port connect` line
first, and the `mysql` line for other machines second. After it, one more
command reaches a query answered on port 3309, with no web interface:

```
dbtrail snapshot run shop                   # read every table once, and wait
sudo dbtrail port connect shop              # the mysql client, logged in
```

A new server usually updates its copy every 5 minutes from that first read on,
from the recorded changes (see [The schedule a new server starts with](full-reads.md#the-schedule-a-new-server-starts-with)).
`snapshot run` ends by saying whether this one does, and how often.

Only the first server does it, and only when nobody turned the port on or
off before. A port that was turned off stays off when a server is added,
and an installation that already had servers keeps a port it never turned on
off when it adds one more after an upgrade.

What was saved about the port before the first server, without turning it on
or off, is kept, and the port still turns on: a
[monitor login](time-travel-sql.md#monitor-login), a password made with
`dbtrail port new-password` (the command then says the port takes that
password, and shows none), and Engine Routing turned off with
`dbtrail port routing off`, which stays off. Until someone turns the port on
or off, its settings file says so (`port_not_chosen: true`). A settings file
(`console-mysql-port.yaml`) written by 0.137.0 or older does not say whether
the port was turned off or only never turned on, so it is read as turned off:
after an upgrade, turn the port on with `dbtrail port on`.
 A session that may not
change settings, or that has a data access policy, adds its server and the
port is left as it was; the command says so. The one exception is the
[registration token](#registration-token): its first server turns the port
on, and it is never shown the password. The web interface's Connect
screen does the same and shows the same password. Its step 2 has an optional
**Forwarding user**, folded, saved with the server; the capture user is
refused there too. The web interface's long
form (**Add server**, all fields) and `POST /api/servers` do not turn the port
on: turn it on afterwards with `dbtrail port on` or on the MySQL clients
page.

- `snapshot run <server>` starts the full read and waits until the copy is
  ready, or says why it failed and exits 1. Ctrl-C stops the waiting, not the
  read; `--no-wait` starts it and returns. Once a minute it says how far the
  read has got, the same line `snapshot status` and the Snapshots page show:

  ```
  still reading: 40 of 167 tables, 52.0 GiB of about 180.0 GiB (about 1.1 GiB/min), about 2 hours left
  ```

  The line comes from what the read has written so far, never from new
  questions to the database. The total is an estimate: the sizes the database
  reports for the tables it reads (`DATA_LENGTH + INDEX_LENGTH` on MySQL and
  MariaDB, `pg_table_size` on PostgreSQL). A table counts as done once its file
  in the snapshot is written and closed. A MySQL or MariaDB read has two parts,
  and the line says which one runs: first mydumper reads the tables into the
  working folder (`reading the tables: 52.0 GiB of about 180.0 GiB read`,
  usually ending below the estimate, since indexes are not copied), then the
  copy is written from that folder (`writing the copy: 40 of 167 tables`).
  While less than a tenth of the read is counted, no pace or time left is
  given: a big table still in progress would make them meaningless. Before the
  first snapshot, `server add` prints the size and a rough range of time
  (`shop: 167 tables, about 180.0 GiB by the sizes the source reports, an
  estimate. The first snapshot reads all of it once; at 100 down to 15 MiB/s
  that takes between about 31 minutes and 3.5 hours, longer on a busy
  server.`). The slow end is the slowest full read measured on AWS (503 MiB
  of MySQL in 34 seconds). Under what 15 MiB/s reads in a minute (900 MiB) it
  gives no time and calls the read short; with a table the source gave no
  size for, it does not call it short. When the sizes cannot be
  read, it says nothing about them and the server is added all the same. For
  a MySQL or MariaDB server it then says to run DBTrail on a different
  machine from the source: on the same machine, the first snapshot takes
  processors from the application. The read does not ask the source to
  compress what it sends, since that compression runs on the source's
  processors too; `BINTRAIL_CONSOLE_BASELINE_COMPRESS=1` asks for it on a
  slow link. When the copy is ready it says how
  it is kept current: the interval of the server's update schedule, or that it
  has none and the command that gives it one. A read whose copy is complete on
  this machine and whose copy to S3 failed is reported as that, not as "no
  copy".
- `snapshot status <server>` says how the last read of every table ended, and
  whether the copy is being updated: how often (or that it is not updated by
  itself), the last scheduled update (when, from the recorded changes or a
  full read, and whether it ended well, failed or was skipped, with the
  reason) and the next one. This is how to see from the terminal that the copy
  is current. The daemon's log says the same, one line per scheduled update:
  `docker compose logs bintrail | grep "snapshot schedule"`, or
  `journalctl -u bintrail-console | grep "snapshot schedule"` on an install
  without Docker.
- `snapshot schedule <server> --every 1h` changes how often the copy is
  updated from the recorded changes, without reading the database again;
  `--off` stops the updates. A new server already has one every 5m: lengthen
  it only to update less often. `--full-reads-between 02:00-05:00` (UTC)
  keeps the full reads DBTrail starts on its own to that window, and
  `--full-reads-any-time` removes it; see
  [When DBTrail reads your whole database](full-reads.md#keeping-these-full-reads-to-a-window).
- `port connect <server>` opens the `mysql` client (or `mariadb`, whichever
  is installed) on the MySQL port, logged in as the server, with no password
  to type. `port connect <server>@copy` is a connection only the copy answers.
  What follows the server goes to the client as it is: `port connect shop -e
  "SELECT COUNT(*) FROM orders" --table`, or a database name. When the server
  records exactly one database, the client opens on it, so a table needs no
  database in front of it; with several, name one (`port connect shop crm`),
  or a table named without its database gets MySQL's answer, `ERROR 1046
  (3D000): No database selected`. The `dbtrail` command of the Docker install
  opens the client on no database. Run it on
  DBTrail's machine, with `sudo` on an install without Docker: it reads the
  port's password from the port's saved setting each time, so a password
  replaced in the web interface needs nothing more. It checks that file before
  reading it (beside the file DBTrail writes for commands on its machine, not a
  link, owned by DBTrail's account and writable by it alone), writes the
  client's option file in a new folder only the caller can open, runs the
  client with `--defaults-file` and a short environment, and removes the folder
  when the client ends. The password is never on a command line, and no
  `~/.my.cnf` or saved login path takes its place. `server add`, `port on`,
  `port new-password` and `port connect` also keep a copy of that option file
  in the caller's `~/.config/dbtrail/port.cnf` (`/root/...` under `sudo`, mode
  `0600`), for a client run by hand:
  `mysql --defaults-file=/root/.config/dbtrail/port.cnf -u shop`. When no
  client package is installed it uses the `mysql` of the history store, and
  with neither it names the package to install. With Docker, `./dbtrail port
  connect shop` runs the client of the machine Docker runs on, which needs a
  `mysql` or `mariadb` client there: DBTrail's container has none. It reaches
  the port where Docker publishes it, and keeps the password in a private
  temporary folder for as long as the client runs. A `dbtrail` command from an
  older install runs it inside the container instead, which says so: run
  `install.sh` again to replace it. Right after `server add`, the router takes
  a few seconds to open the port. For a PostgreSQL server it opens
  `psql` instead.
- With a PostgreSQL server, `port connect <server>` opens `psql` on the
  PostgreSQL port, logged in, with no password to type, and what follows the
  server goes to `psql`: `port connect shop -c "SELECT count(*) FROM orders"`.
  `psql` must be installed on DBTrail's machine (with Docker, on the machine
  Docker runs on); without it, the command names the package. There is no
  `<server>@copy`. The address is the one the PostgreSQL router listens on,
  which DBTrail asks it; when it is not known, nothing is guessed and the
  `psql` line is printed. No `PG*` variable of the terminal, no `~/.pgpass` and
  no `~/.psqlrc` is used, so the exports of the quick start, which are your
  PostgreSQL's, change nothing. The password is in a `0600` file of the run,
  good for the port's own host and port, and goes with it (a `kill -9` of the
  command leaves the file behind): it is never on a
  command line nor in a variable, and no copy is kept. `psql` is told to
  require channel binding, so it logs in only to a server that has the
  password too (`psql` 12 and older do not know that setting). With an Ed25519
  certificate on the port, which has no channel binding, use the `psql` line of
  `port status`.
- `port on` turns the MySQL port on by hand: for an installation whose port
  was never on, or was turned off. The first time, it starts with Engine
  Routing on and prints the port's password, which is shown only then, with
  the `mysql` line to connect. Run again it does not print the
  password: `port new-password` makes another, and the old one stops working
  within a few seconds. `port status`, `port off`, and `port routing on|off`
  for Engine Routing complete it. `port mode <server>` says whether a
  server's answers are fresh or fast, and what the router applies; `port mode
  <server> fresh|fast` saves the choice (what the Snapshots page saves).
  `port max-behind <server> 5m` gives a server a lag limit: past 5 minutes
  behind its source, MySQL answers its statements instead of the copy (see
  [A lag limit per server](time-travel-sql.md#lag-limit)); `off` removes it,
  and with no value it says the limit saved. `port status` lists each
  server's limit. A port saved as on that is not answering
  (the router is not running) exits 1 and says so.
- `views [server] > views.sql` writes the server's DuckDB views file to
  standard output: the file **Download views.sql** saves (see *Download a
  DuckDB schema* below), byte for byte, because it asks the same route
  (`GET /api/views.sql`). With one server the name can be left out; with
  several it is asked for, since the route alone would answer for the default
  one. The defaults are the button's: one view per table of the newest
  snapshot. `--include-events` is **Include the change log**, and
  `--portable` is **Works on another machine** (only for a server that keeps
  its snapshots both on DBTrail's machine and in S3; on any other it is
  refused and says to leave it out). Nothing is written to standard output
  unless the whole file was read; a refusal goes to standard error with what
  to do: no snapshot yet (`snapshot run <server>`), DBTrail not answering, a
  token or permission refused (the file needs `settings:read`). Then, in
  DuckDB: `.read views.sql`. With Docker: `./dbtrail views shop > views.sql`.
- `recover <server> --schema <schema> [filters]` writes the SQL that undoes
  recorded changes: the script the **Undo** of the web interface gives, made
  by the same route (`POST /api/recover`) and recorded in the audit trail the
  same way (`recover.generate`). It runs nothing. The filters are the route's:
  `--table`, `--pk` (needs `--table`), `--event-type`, `--gtid`, `--since`,
  `--until` (UTC unless the time carries an offset), `--changed-column`,
  `--limit` (the newest changes of the window, 1000 by default, at most
  10000) and `--limit-per-pk`. `--schema` is required; for a PostgreSQL
  server it is usually `public`. The script goes to standard output, or to
  the file `--output` names (a new file is readable by its owner alone).
  What it undoes, and every warning that makes it partial, goes to standard
  error. On any failure nothing is written, and a file that was not written
  whole is removed. With Docker, save it with `>`, since `--output` would write inside
  the container:

  ```sh
  sudo dbtrail recover shop --schema shop --table orders --event-type DELETE \
    --since "2026-12-07 09:00:00" > undo.sql
  ```

**The forwarding user.** With Engine Routing on, a statement the copy cannot
answer runs on your MySQL, as a user you name per server. Without one the copy
answers every statement of that server alone, and a statement it cannot run
(an `INSERT`, an `UPDATE`, a `SELECT ... FOR UPDATE`) gets error 1290 saying
the server has no forwarding user and how to set it. The port never forwards
as the user DBTrail records changes with.

`server add` asks for it once the server is added, on a terminal, after it
printed the port's password: Enter skips it. Without a terminal it is taken
from `--forward-user` and `[dbtrail-forward]`, and never asked for; with the
Docker command, which sends the option file on standard input, that group is
the way. What can be checked without the server is checked before it is
saved: the capture user is refused, and so is a user with no password and
nobody to ask. If DBTrail refuses the user when it saves it (the capture user,
an empty password, a source the account cannot be built on), the server stays
added and recording, the command says so and exits 1, and
`server forward-user` sets it once that is fixed. On a MySQL or MariaDB the
login is tried before it is saved, by `server add` and by
`server forward-user`, from the machine DBTrail runs on and with the TLS the
port uses, so not from a router on another machine: for a user that may log
in only from there, save it in the web interface (edit the server), which does
not try the login. One that fails (a wrong password, a user that does not exist, an
address it may not come from) is refused the same way, and a user set before
stays. Grants are not checked: a user that logs in and lacks one shows with
the first statement that needs it. On a PostgreSQL no login is tried. In the
web interface, Test connection on the server's form tries the login of a MySQL
or MariaDB server's forwarding user.

A PostgreSQL added with `--flavor postgres` is asked another question: may the
PostgreSQL port forward, read-only and only to the copy's tables, as the user
DBTrail connects with? Enter is yes. Without a terminal it is no unless
`--capture-account`, or `capture-account = yes` under `[dbtrail-forward]`,
says yes, and the command says that nothing was asked
([docs/postgres.md](postgres.md#forwarding-with-the-capture-account)). A
forwarding user of its own is taken with the same two options and the same
group in the option file, and refused the same way when it is saved; the
question is then not asked. What its port does with it is in
[docs/postgres.md](postgres.md#transactions-on-the-source-the-forwarding-user).

To set or change it later:

```
dbtrail server forward-user shop -u shop_fwd -p
dbtrail server forward-user shop --remove
dbtrail server forward-user shop --capture-account
dbtrail server forward-user shop --no-capture-account
```

`--capture-account` lets the port forward with the user DBTrail records
changes with, so no second user is needed. It is a yes or no saved on the
server, off until somebody says yes, and a forwarding user set with `-u` is
used instead while there is one. The PostgreSQL port acts on it: read-only,
and only a `SELECT` whose every table is a table of the copy
([docs/postgres.md](postgres.md#forwarding-with-the-capture-account));
anything else is refused and not sent. The MySQL port does not yet: it saves
the answer, keeps forwarding only as a user set with `-u`, and says so in
`SHOW ROUTER STATUS`. An edit that points the server's source at another user
or another host takes the answer back; a new password keeps it. In the web
interface the answer is a box on a PostgreSQL server's form, ticked on a new
server, with the forwarding user's two fields behind **Advanced:
use a separate forwarding user**; a MySQL or MariaDB server's form has no such
box and keeps its two forwarding fields. The API is
`PUT /api/servers/{id}/route` with `{"capture_account": true}` (or `false`),
sent alone.

Give that user the grants of the application that connects to the port, and
no more. `server list` shows it under FORWARDS AS, and `port routing on` names
each server that has none. The command changes this one setting; the API
behind it is `PUT` and `DELETE /api/servers/{id}/route` (`{"user": ...,
"password": ...}`).

Use that route in scripts, not `PUT /api/servers/{id}` with a few fields. That
one is the edit form's: it replaces the server, so a field the body leaves out
is cleared, the schema filter and the S3 store among them.

**The status log.** Once a minute each service writes one line per server to
its own log, of what it did in that minute:

```
journalctl -u bintrail-router -f | grep msg=status      # Linux packages
docker compose logs -f router | grep msg=status         # Docker Compose
journalctl -u bintrail-pg-router -f | grep msg=status   # the PostgreSQL port, Linux packages
docker compose logs -f pg-router | grep msg=status      # the PostgreSQL port, Docker Compose
```

```
msg=status service=port server=shop interval=1m0s queries=124 dbtrail=110 mysql=12 refused=2 errors=2 dbtrail_avg_ms=420 mysql_avg_ms=30 copy_behind_s=45
msg=status service=capture server=shop interval=1m0s changes=321 errors=2 behind_s=2 since_last_save_s=60
msg=status service=pg-port server=shop interval=1m0s queries=124 dbtrail=110 postgresql=12 refused=2 errors=2 dbtrail_avg_ms=420 postgresql_avg_ms=30 copy_behind_s=45
```

- `service=port` is written by the router (`bintrail-router`, the `router`
  container). `queries` is every statement the port finished or refused in
  the interval; `dbtrail` were answered by the copy, `mysql` by your MySQL.
  `errors` counts the ones a client got an error for. The averages are per
  statement, in milliseconds, and are left out of a minute with none.
  `copy_behind_s` is how far the copy was behind your MySQL at its last
  answer, left out when that is not known.
- `service=capture` is written by the service that records changes
  (`bintrail-console`, the `bintrail` container). `changes` is the row changes
  saved in the interval. `behind_s` is the time from a commit on your MySQL to
  that change being readable here, at the last save. `since_last_save_s`
  keeps growing when capture stops, which `behind_s` does not: watch that one.
  When a run of a server's capture failed, its line is written at WARN with
  `state=failed`, `retrying` and `reason`, the error that run ended with;
  `errors` then also counts the runs that failed in the interval. `retrying`
  is `true` while capture tries again, and `false` when it does not: it gave
  up, or the server could not be started. The line stays that way through the
  retries, until capture saves progress again, and is written even when the
  run failed before capture published any number (`behind_s` and
  `since_last_save_s` are then left out). A server stopped on purpose says `state=stopped`.
  A MySQL or MariaDB capture that has received nothing from its source for a
  minute (two heartbeat periods: the source down, unreachable, or refusing
  the capture user) says `state=failed` and `retrying=true` too, with how long,
  since when and why in `reason`, while it reconnects by itself; `errors`
  counts each such outage once. It is healthy again once it receives from the
  source and saves progress. In the web interface the server reads failed
  and retrying for that time, not stalled, and its row still offers Stop:
  capture is running and reconnecting, so Start has nothing to do. To point
  it at a new address, press Stop, then Edit, then Start. The main source of
  `bintrail-console watch --source-dsn` (the compose stack's `SOURCE_DSN`),
  which is not in the server list, says the same: `state=failed` while its
  source is lost or while its stream restarts after an index write deadline,
  and the usual line again once it saves progress. For example:

  ```
  level=WARN msg=status service=capture server=shop interval=1m0s state=failed changes=0 errors=1 behind_s=2588 since_last_save_s=78 retrying=true reason="... (retrying)"
  ```
- `service=pg-port` is written by the PostgreSQL router (`bintrail-pg-router`,
  the `pg-router` container), one line per PostgreSQL server, whether or not a
  statement reached it in the interval. The fields are those of
  `service=port`; `postgresql` and `postgresql_avg_ms` are the statements your
  PostgreSQL answered. `copy_behind_s` is how old the data of the copy's last
  answer was, left out when that is not known (in fast mode, among others).
- The numbers are per interval, not since the service started. A minute with
  nothing to say still writes a line, so silence means the service stopped.
- `BINTRAIL_STATUS_LOG_INTERVAL` sets the interval (`30s`, `5m`); `off` writes
  none. With Docker Compose it is `STATUS_LOG_INTERVAL` in `.env`; with the
  Linux packages, a line of `/etc/bintrail/bintrail-console.env`. With
  `--log-format json` the same fields are JSON.

Errors are in the same logs, at their own level:

```
journalctl -u bintrail-console -u bintrail-router -f | grep -E 'level=(ERROR|WARN)'
docker compose logs -f bintrail router | grep -E 'level=(ERROR|WARN)'
```

**Changing a server.** `server edit` changes what you name and leaves the
rest as it is:

```
dbtrail server edit shop -p                       # a new password for DBTrail's user
dbtrail server edit shop -h db2.example.com       # the database moved
dbtrail server edit shop --name store             # rename it
dbtrail server edit shop --schemas shop,billing   # record these schemas only
dbtrail server edit shop --schemas ""             # every schema again
```

A change of address, user or password stops recording, saves, runs the checks
against the new login and starts again. If a check fails the change stays
saved and recording stays stopped, with the fix printed; `dbtrail server start
shop` starts it once fixed. `server stop` and `server start` do just that. The
name is also what SQL clients give DBTrail's port (`psql` as the database,
`mysql` as the user), so a rename changes how they connect.

A change of `--schemas` on a MySQL or MariaDB server being recorded restarts
the recording from where it was, with the new list: the changes of a database
added are recorded from then on, not the ones before. The command, and the
web form when the change is made there, name an added database that is not
recorded and why: there is none of that name (names are compared with their
case), or DBTrail's user cannot see or read it. After a GRANT, `server stop`
and then `server start` picks it up; stopping also marks a recorded capture
loss as read. A database created later is recorded from its first table, if
the user can read it. A PostgreSQL server keeps recording the list from before
until it is stopped and started, and the command says so.

**S3.** Two places, each optional:

```
dbtrail snapshot location shop                                   # where they are kept now
dbtrail snapshot location shop --s3 s3://bucket/snapshots/       # also send snapshots there
dbtrail snapshot location shop --s3 s3://bucket/snapshots/ --s3-delete-after 30d
dbtrail snapshot location shop --dir /data/snapshots --keep-newest 3
dbtrail server edit shop --archive-s3 s3://bucket/archive/       # the hours that leave the index
```

DBTrail signs with the machine's own AWS credentials (an instance role, or
`AWS_*` in its settings). Give a server others, or an S3-compatible store,
for its own buckets:

```
echo "$SECRET" | dbtrail server edit shop --s3-access-key AKIA... --s3-secret-stdin
dbtrail server edit shop --s3-endpoint https://minio.example.com --s3-region us-east-1
```

Those apply to a server that has a bucket set, so set the bucket first, and
clear them before removing the last one. A snapshot that is complete on the
machine and could not be sent says so, and the next one sends it.

Behind `server edit` is `PATCH /api/servers/{id}`: only the fields in the body
change. `PUT` on the same address replaces the server, which is what the edit
form needs and not what a script wants.

**How a command is let in.** Once its port is open, DBTrail writes
`console-cli.json` beside its login file (`~/.config/bintrail/`, or
`/var/lib/bintrail/` in the Docker image and the Linux packages): its address
and a token made for that run, readable only by the account DBTrail runs as
(mode 0600). It removes the file when it stops. A command reads it, so there
is nothing to configure, and with the Linux packages it needs `sudo`. The
file gives nothing its reader did not have: the same folder holds the login
file and the saved database passwords. On the API the token is as strong as
`BINTRAIL_CONSOLE_TOKEN`: full access, outside any session policy. It is
accepted there as a Bearer only, never as a browser session, on `/mcp` or on
the MySQL port, and it does not close first-run setup. In the audit trail its
actor is `local-cli`, apart from `token`. With no file, `BINTRAIL_CONSOLE_TOKEN` is used, with the address from
`BINTRAIL_CONSOLE_LISTEN`. `--access-file` names the file when DBTrail keeps
its login file somewhere a command would not look.

These commands send a database password, so they are strict about where:

- They read the environment of the shell they run in and
  [`/etc/dbtrail/dbtrail.cnf`](./option-file.md), and not `.bintrail.env` or
  `~/.config/bintrail/config.env`, which every other command loads. A file in
  the folder you happen to be in does not get to say where DBTrail is.
- Without `--url` they only talk to this machine.
- `--url` reaches a DBTrail on another machine, with `BINTRAIL_CONSOLE_TOKEN`
  as its token. The token in `console-cli.json` belongs to the DBTrail of this
  machine and is never sent to another address.

What that does not cover: an `--access-file` you name yourself is believed.
When DBTrail serves HTTPS, give the name on its certificate:
`--url https://dbtrail.example.com`.

### Monitoring a source from the UI (the control plane)

Under **`bintrail-console watch`**, and only there, the web interface is also a
control plane: "+ Add server" with a **source MySQL** (host/user/password,
optional schema filter) runs the `bintrail doctor` preflight inline
(failures come back as remediation cards), provisions a dedicated index
database for that source (`bintrail_idx_<id>` on the daemon's index server:
`CREATE DATABASE` + tables + schema migration, done by the daemon; the
web interface's request handlers still never migrate anything), and starts a
supervised binlog stream. Auto-start: a green preflight starts streaming
immediately; warnings (e.g. short binlog retention) show but don't block.

The **source user** you paste into the form needs `REPLICATION SLAVE,
REPLICATION CLIENT` on the source MySQL for capture, and `SELECT` on each
database to record (`ON *.*` would also let it read the `mysql` schema); the form
spells out the exact `CREATE USER` / `GRANT` to copy. DBTrail never writes to
the source, and capture never locks it. The first copy of your tables
(**Read database now**) and every later full read need more, so the form's SQL
grants it too: `RELOAD` plus `BACKUP_ADMIN` on MySQL/Percona 8.0+ and
`SHOW VIEW` for views, because a baseline is point-consistent by default. Without the lock privileges
capture keeps running and only the baseline is refused, naming the exact
`GRANT`; without `SHOW VIEW` the dump itself stops at the first view with
mydumper's `SHOW VIEW command denied`. On
managed MySQL (RDS, Aurora, Cloud SQL) the default lock mode is not available
(`ftwrl` needs `BACKUP_ADMIN`, which managed MySQL will not grant): grant
`LOCK TABLES` instead. There is nothing to set: snapshots use
`lock-all` on their own for an Amazon RDS or Aurora host name, and retry once
with `lock-all` when the default is refused (an IP, a CNAME, Cloud SQL). Full
per-privilege breakdown, and what granting every database costs:
[streaming.md](streaming.md#the-source-mysql-user).

- Each monitored source gets **its own index database** — per-source state
  (checkpoints, snapshots) stays structurally isolated, and the server
  switcher lists it like any other connection.
- The supervisor reconciles **desired state** (`monitor_desired` in the
  registry) at boot: restart the daemon and monitoring resumes from each
  stream's saved checkpoint.
- A per-entry **capture lock** (`GET_LOCK`) on the index server makes a
  second daemon wait instead of double-streaming the same entry: it shows
  **WAITING FOR OTHER DBTRAIL** and captures once the first one stops. The
  holder checks the lock every second and stops writing without it. One slow
  answer from the index is not a lost lock; the lock is given up when two
  answers in a row do not fit in 10 seconds, so an index that takes more than
  about 5 seconds for every answer still loses it
  ([deployment.md](deployment.md#when-the-host-dies)).
  A holder whose machine is gone without closing its connection (a lost
  node, a cut network) never tells the index, which would keep its session
  and the lock for hours. So a daemon that waits looks at the holder's
  session, and ends it once it has asked the index nothing for 15 seconds:
  by then a holder that is still alive has given the lock up itself. The
  waiting daemon then captures about 30 seconds after the holder went
  silent. This needs both daemons to log in to the index with the same user,
  or the waiting one's user to have `PROCESS` and `CONNECTION_ADMIN`.
  It ends the holder's other sessions on the index too, so that a batch the
  holder had sent into a cut network does not commit when the network is
  back, beside the rows the new capture indexed. For that the index needs
  `performance_schema` on (MySQL's default; some small managed instances
  turn it off): every DBTrail connection carries a `_dbtrail_process`
  connection attribute, which is how one process's sessions are told from
  another's. Without it only the lock's session is ended, and the log line
  says so.
- **Two `watch` daemons that take turns**
  ([#3888](https://github.com/dbtrail/dbtrail/issues/3888)): the lock above
  is per stream, and a second daemon that waits on it still runs everything
  else (the snapshots, the web interface). With `BINTRAIL_CONSOLE_STANDBY=1`
  in two daemons that share an index, each on a machine and a state folder of
  its own, the whole daemon takes a turn instead: one lock per index
  database, taken before anything else. The one that finds it taken runs
  nothing; it brings the other's state folder and snapshots to its own
  (`BINTRAIL_FOLLOW_FROM`, with the token and certificate the `follow`
  command takes; the daemon that has the turn serves them on
  `BINTRAIL_CONSOLE_FOLLOW_LISTEN`), answers `/api/healthz` with
  `{"status":"standby"}` and 503 on everything else, and starts as a normal
  `watch` when the turn is free. A daemon that loses the turn while running
  stops with an error, for whatever supervises it to start it again as the
  one that waits. `GET /api/active` answers 200 only on the daemon that has
  the turn: point a load balancer's or a readiness check at it. The Helm
  chart sets all of this up with `server.standby.enabled`
  ([kubernetes.md](kubernetes.md)).
- **An index of two MySQL servers, one writable and one its replica**
  ([#3888](https://github.com/dbtrail/dbtrail/issues/3888)): with
  `BINTRAIL_INDEX_PAIR` set to the two servers' own addresses
  (`host:port,host:port`), `watch` keeps them as a pair, with SQL statements
  only. It makes the second a replica of the first (a whole copy with
  MySQL's `CLONE` when it must, after which that server stops, to be started
  again by whatever runs it), puts the replica in the writable server's
  place when that one has been out of reach for
  `BINTRAIL_INDEX_PAIR_TAKEOVER_AFTER` (20 seconds; the replica must have
  lost it too), and makes a server that comes back the replica of the one
  that took over. `--index-dsn` stays one address, which must lead only to
  the writable server, and its user and password are used on both servers,
  for replication and for the copy. Both servers need `gtid_mode=ON`,
  `enforce_gtid_consistency=ON`, the binary log and a `server_id` each.
  When the writable server changes, a `watch` that has the turn (or runs
  alone) stops with an error, for whatever supervises it to start it again,
  and one that waits for its turn goes on waiting: capture then goes on from the
  position the new server holds. The pair's own record is one row,
  `dbtrail_ha.role`. The Helm chart sets all of this up with
  `historyStore.replica.enabled`, and its guide says what this does not
  cover ([kubernetes.md](kubernetes.md)).
- **Stream states**: `PENDING` covers launch through the stream's first
  checkpoint (connecting, snapshotting, finding the start position) — the
  badge only says `RUNNING` once the stream has proven it is attached and
  writing. Two unhealthy-but-alive variants surface what used to be silent:
  `STALLED` (connected but no checkpoint/batch progress for 5+ minutes) and
  `LOST POSITION` (binlogs were purged past the saved position while the
  stream was behind or stopped — it auto-advanced and events in the gap are
  permanently lost; the record is durable, survives daemon restarts, and is
  cleared only by an explicit Stop on the entry).
- A failing stream is retried with exponential backoff (15s → 5m) and shows
  as `FAILED` with the scrubbed error; `Stop` requires an explicit click, and
  deleting or re-pointing a *running* entry is refused (409) until stopped.
  A stream that crash-loops continuously for 6 hours stops retrying
  (permanent `FAILED`, the message says it gave up) — press Start to re-arm
  it after fixing the cause.
- The add-server preflight warns (amber, never blocks) when the new source
  **looks like a replica or duplicate of an already-monitored one** — GTID
  lineage comparison; monitoring both would double-index the same changes.
  Detection needs `gtid_mode=ON`; in position mode the check is skipped.
  A MariaDB source has no `server_uuid`, and its GTIDs name servers by
  `server_id`, which is `1` on every server nobody configured, so GTIDs are
  not compared there. Instead the check reports:
  - the same server, when two entries use the same `host:port`, or when both
    connections land on one running server;
  - a replica, when a replication channel of one server (`SHOW ALL SLAVES
    STATUS`) connects to the other by host, port and `server_id`, and the
    other server confirms it: its `SHOW SLAVE HOSTS` lists the replica.
    The channel's host is resolved in the replica's network, so without
    that confirmation (for example two cloned stacks that both have a
    `mariadb-primary`) the pair is reported as "could not be verified". A
    `127.0.0.1` or `localhost` master is never matched, and neither is a
    `server_id` of `1`, which unrelated servers share.

  Reading replication status needs the `SLAVE MONITOR` privilege, and
  reading the replica list needs `REPLICATION MASTER ADMIN`. Without the
  first the check is skipped and says so; without the second a replica is
  reported as "could not be verified".
- The Source type saved with a MySQL or MariaDB server is a hint. Capture asks
  the server what it is, and DBTrail saves that as the server's Source type,
  so the server list and every page show what capture runs as. A warning
  shows on the server's Overview only when the saved type cannot be changed
  (for example, a server list written by a newer version). The daemon's own
  source (`watch --source-dsn`) is labeled with the flavor its capture
  detected.
- With `--metrics-addr`, the daemon serves one Prometheus `/metrics` endpoint
  for all supervised streams; every stream series carries a `source` label set
  to the entry ID (see [streaming.md](streaming.md)). Exception: the capture-loss
  counter `bintrail_statement_dml_dropped_total` has **no** `source` label, so
  concurrent streams conflate into one counter — see
  [observability.md](observability.md).
- **Archive to S3** (the `Archive to S3` field on a monitored source): set an
  `s3://bucket/prefix/` destination and the daemon's built-in rotation
  **uploads that source's rotated partitions as Parquet before dropping them**,
  so the forensic record survives the retention window and stays queryable:
  the daemon auto-discovers the archive on the next query, no extra config.
  Partitions are staged locally (`--archive-staging-dir` /
  `BINTRAIL_CONSOLE_ARCHIVE_STAGING`, default a temp dir), uploaded, then
  pruned. The S3 upload uses the **ambient AWS credential chain** (`AWS_*`
  env, `~/.aws`, or an instance/role), the same credentials the daemon needs
  to read the archive back; there is no per-source credential. Archiving for a
  source begins once its identity (`bintrail_id`) is resolved (right after its
  first stream connect); until then it rotates drop-only, and the
  protect-unarchived guard never drops un-uploaded data. A persistently failing
  upload (bad bucket/credentials) keeps partitions undropped and escalates to a
  loud Error after a few cycles — the index does not silently lose data, but it
  does stop shrinking, so fix the bucket/credentials. The archived Parquet is
  unencrypted; rely on bucket-level SSE/policy. Archive to S3 ≠ Baseline S3
  (the latter is read-side Time-travel input).
- **S3 store** (the `S3 endpoint`, `S3 addressing` and `S3 region` fields
  under Archive to S3): where this server's buckets live when that is not
  AWS or the process-wide `BINTRAIL_S3_ENDPOINT`, e.g. `http://minio:9000`
  for MinIO or `https://s3.eu-central-1.wasabisys.com` + region
  `eu-central-1` for Wasabi. Locations only, no keys: the daemon's ambient
  credential chain signs for every store. Applied **per bucket** to the
  Archive and Backups buckets, for uploads and DuckDB reads alike; two
  servers naming one bucket with different stores, one of them possibly
  none, is refused (422), and a store needs this server's own Archive or
  Backups location, never the daemon's `--baseline-s3` bucket. Details
  in [upload.md → A store per server](upload.md#a-store-per-server-from-the-web-interface).
- Registry fields: `source_dsn` (replication credentials — a secret with the
  same masking/keep-password discipline as the index DSN; `source_dsn: ""`
  clears it), `route_dsn` (the forwarding account Engine Routing connects to the
  source with: never `source_dsn`, so a server without one is not
  forwarded for; a secret with the
  same discipline, set through `route_user` / `route_password` or a raw
  `route_dsn`, shown as `has_route` / `route_user` / `has_route_password`,
  plus `route_host` / `route_port` only when it connects to another address
  than the source; `route_is_capture` marks a saved value that is the
  capture account itself and `route_unreadable` one that cannot be parsed,
  neither counts as `has_route`; fields left out of a `PUT` keep it, an
  empty `route_user` removes it, and clearing the source removes it too; a
  change closes that server's open connections on the MySQL-protocol port;
  `POST /api/servers[/{id}]/test` answers with a `route` object, the login
  tried with it: `ok`, `user`, `error`, `needs_password`, or `skipped` with
  the reason in a process that has no port (`serve`); and
  `GET /api/flashback` carries `account_refused` per server when the
  source turned the port's login away, and `session_untracked` when the
  source does not tell the port about session settings changed inside a
  stored function (with the reason; the web interface does not show it
  yet, DBTrail's log does, once per server); see
  [time-travel-sql.md](time-travel-sql.md#engine-routing-mysql-answers-the-copy-takes-the-heavy-reads)),
  `source_server_id` (0 = derived), `schemas`, `monitor_desired`,
  `archive_s3` (the bucket above — non-secret, round-trips in the masked DTO),
  `s3_endpoint` / `s3_path_style` (`path`, `vhost` or empty = path with an
  endpoint) / `s3_region` (the S3 store above — non-secret, round-trip too),
  and per-source TLS: `ssl_mode` / `ssl_ca` / `ssl_cert` / `ssl_key` (same
  semantics as `bintrail stream`'s `--ssl-*` flags — see
  [streaming.md → TLS/SSL for managed MySQL](streaming.md#tlsssl-for-managed-mysql-rds-aurora-cloud-sql)).
  The web form does not show them yet: set them in the registry, or through
  the API (`POST /api/servers`, `POST /api/servers/check`, `PUT` and `PATCH
  /api/servers/{id}`), for a MySQL or MariaDB source; a PostgreSQL source
  sets TLS in its URL, and the API refuses these fields for one. A field the
  request leaves out keeps what is saved (the edit form sends none, so it
  never wipes them), `""` clears it; the mode is read trimmed and
  lower-cased, one that is not a mode is a 400, and so is a client
  certificate without its key or the other way round. The files are paths
  on the machine `watch` runs on; the checks read them, as capture does.
  Changing them while the server is captured is a 409, as for its source:
  stop it first. A change closes the server's open connections on the
  MySQL port, which reach the source over the same TLS. `GET /api/servers`
  lists them back as saved. An empty `ssl_mode` means the default
  `preferred` (opportunistic, no certificate verification).
  The startup checks ("Connect a database", Test, Start) and the
  replica-overlap check connect to the source with these same settings, so
  a server that only accepts encrypted connections
  (`require_secure_transport=ON`, the default on Amazon RDS for MariaDB
  11.8) passes them under the default `preferred`.
  A full read (snapshot) uses them too: its checks before the dump, and
  mydumper itself. `preferred` connects once the way capture does and dumps
  over TLS when the source offers it, in cleartext when it does not (the
  run then says "Read without encryption" on its card and in its history);
  `required` encrypts without checking the certificate; `verify-ca` and
  `verify-identity` check it against `ssl_ca`, or, when `ssl_ca` is empty,
  against the host's system CA bundle (the first of
  `/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/tls/certs/ca-bundle.crt`,
  `/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem`,
  `/etc/ssl/ca-bundle.pem`, `/etc/ssl/cert.pem`, after `SSL_CERT_FILE` when set; the console image has the
  first). With no bundle on the host the read is refused; set `ssl_ca` to
  the CA, or to a CA bundle file. A `tls=` in the source DSN wins over
  `ssl_mode`, as for every other connection (`tls=true` checks the
  certificate and host name against the system bundle).
  The arm64 build of mydumper (linked against MariaDB Connector/C) does not
  enforce `--ssl-mode REQUIRED`: against a server without TLS it dumps in
  cleartext. So before that build runs an encrypted read, DBTrail connects
  with TLS required (refusing the read if the server does not encrypt) and
  pins mydumper to the certificate that connection saw, by its SHA-1
  fingerprint; a server that changes certificate in between fails the read.
  A mydumper whose client library cannot be read from `--version` gets the
  same check but no pin (its run says "Encrypted, not pinned"), so an attacker on the network between the check and
  the dump is not stopped there.
  `ssl_ca`/`ssl_cert`/`ssl_key` are certificate/key file paths **on the
  daemon host**, not secrets.

The standalone read-only `bintrail-console serve` never offers any of this:
the `monitor` capability is false and the verbs return 403 there.

### Configuring rotation from the UI

`bintrail-console watch` runs the built-in rotation loop that keeps the index
from growing without bound: it drops binlog partitions older than a **retention
window** every **interval**, keeping a few **future partitions** ready. Under
`watch` you can tune that policy from the web interface (the sidebar's
**Settings → Rotation** entry, or **⌘K → "Configure rotation…"**) without
editing flags or restarting:

- **Live:** changes apply on the loop's next cycle. Retention and future-partition
  count take effect immediately; a changed interval re-tunes the schedule.
- **Global, one schedule:** the loop is a single shared ticker, so the policy
  applies to **every** index the daemon rotates (the boot index and every
  monitored source). Per-source retention is not offered — the schedule is one.
- **Override vs default:** the saved policy lives in the local registry file
  (`console-servers.yaml`, the only file `bintrail-console` writes). When nothing is saved the panel shows the
  daemon's `--rotate-retain` / `--rotate-interval` / `--rotate-add-future`
  (`BINTRAIL_ROTATE_*`) values as the **effective default**, which describes a
  server added from now on: with no override saved, each index keeps the
  retention it was created under, so the panel also shows what the selected
  server keeps whenever that differs (an index created before the default
  became 48 hours keeps the 30 days it was created under until someone sets a
  retention). When that server's history is far older than the window it would
  keep, the loop deletes nothing until a retention is chosen (the upgrade
  guard): the panel then says the server keeps everything, and saving a
  retention here is one way to choose; whatever is older than it is deleted on
  the next cycle, so archive it first if you want it. A retention the daemon was started with (`--rotate-retain` or
  `BINTRAIL_ROTATE_RETAIN`) is such a choice: it applies to every index, the
  panel says it was set when DBTrail was started, and the window a server was
  created under is not consulted. Saving an override applies to every index,
  and overrides both.
- **Disabling** rotation entirely stays a daemon-level decision
  (`--rotate-retain off`); the panel tunes a running loop rather than turning it
  off. A retain like `off` is rejected at save. A daemon started with rotation
  off runs no loop, so a policy saved then takes effect only after a restart
  (the panel says so). After that restart the loop does run, on the saved
  policy, even though the daemon is still started with `--rotate-retain off`:
  the panel and the Index disk card report it as live. To keep rotation off,
  do not save a policy.
- The standalone `bintrail-console serve` hides the panel and refuses the write
  (HTTP 403) — only the daemon running the loop consumes the policy.

### The Snapshots page

The sidebar carries a **Protect** group with one page, **Snapshots**, which
answers the whole question in one place (#1573): what copies of this server
exist, whether they would restore, and where and how often they are made.
Those were three pages — Backups, Verification and Backup settings — and each
one alone read as the complete answer, so nobody could tell whether their data
was safe without visiting all three.

The page is read top to bottom in that order, and the two lower parts are
sections with addresses of their own:

| Part | Anchor | What it answers |
|---|---|---|
| (top) | `/snapshots` | what copies exist, and what you can do with one |
| **Checks** | `/snapshots#checks` | whether a copy would restore |
| **Where and how often** | `/snapshots#setup` | where copies are kept, and the timetable |

The three old addresses (`/baselines`, `/verification`, `/backup-settings`)
still work: each rewrites to its part of the Snapshots page, and a one-line note says
where the page they asked for went. Closing that note is remembered in that
browser, per old address.

**Snapshots opens on a standalone `serve` too**, where two of the three pages
it replaces did not exist. It leaves out what only the watch daemon can do —
taking a backup, running a check — and keeps what `serve` can answer: the
listing, the backup location (which it also edits), and a timetable somebody
saved, shown with the reason `serve` is not running it.

**What copies exist**

- A read-only listing of the **selected server's** baseline source
  (`baseline_dir` / `baseline_s3`): each snapshot's timestamp, age, table
  count, and (local sources) the binlog coordinates its deltas start from. The
  empty states explain how to produce a first baseline (`bintrail dump` →
  `bintrail baseline`). When the **Read database now** button is enabled it sits
  on the page's top strip, for a server with a backup location of its own (the
  daemon-wide default lists backups, but a backup refuses to write to it).
  When the page lists backups for a server with a source (from its own
  location or the daemon-wide default) and the button cannot be used, that
  spot says why instead, under **CREATE BACKUP**: *turned off at startup*
  when creating backups is turned off for the daemon, *needs this server's
  own backup location* when it has none, or both, followed by "(Backup
  settings page)". A server with no location at all shows the setup empty
  state instead.
- **Whether a snapshot is point-in-time** (#1380): a row carries a mark when
  the snapshot was read with no locks (**different points-in-time**: its rows
  were copied at different moments and may not agree with each other) or does
  not record how it was read (**point-in-time unknown**, drawn with a dashed
  outline, which is every snapshot taken before this was recorded). A
  point-in-time snapshot carries no mark. The page says "point-in-time", not
  "locks", because a safe-no-lock read and a PostgreSQL read are point-in-time
  without taking a lock. The answer
  is the worst of the snapshot's tables, and a snapshot updated from the
  recorded changes inherits it. Opening the row says how many tables are
  behind it and marks each one. A snapshot kept only in S3 shows **not
  checked**: the list does not read its files there. `GET /api/baselines`
  carries it as `lock` on each snapshot (`consistent`, `unknown`, `torn`, or
  absent when not checked), and `GET /api/baselines/files` as `lock`,
  `lock_torn` and `lock_unknown`, plus `lock` on each table.
- **Update the copy** (#1442): a per-server timetable, set from the Snapshots page:
  one of six intervals, 5 minutes to 24 hours (the daily one lined up on a
  UTC hour). The operator picks WHEN; HOW each run is made is the daemon's decision
  per slot (`console.ChooseBackupMethod`), and the page says which one comes
  next and why: a server with no previous backup yet gets a **full backup**
  (the Read-database-now job, reads the source, needs
  `BINTRAIL_CONSOLE_BASELINE_TRIGGER=1`); otherwise the newest backup is
  **updated from the recorded changes** (the baseline-refresh fold: reads
  nothing from the source, writes into the server's local backup directory;
  a server with no local folder gets no snapshot at all, from either
  producer, and the page says why, #2431). When the backups go
  to S3 that update reads its previous snapshot straight from the bucket and
  uploads its result back to the same place (#1539), so an S3 destination no
  longer forces a nightly full read of the source; when the local directory
  already holds that same newest snapshot, table for table, the update reads
  the local copy instead, so with the disk-space setting on, unchanged tables
  can keep their previous file (a hard link where the filesystem allows one, a
  copy otherwise) (#1626); any other local state keeps the bucket as the source. An update that
  fails (a capture gap, a schema change, an internal error) falls back to a
  full backup at the same slot when the daemon may take one (the creation
  opt-in); otherwise that slot is recorded as skipped with both reasons.
  Every run is a full-table snapshot, and on a server without an S3
  destination nothing removes them automatically: the card shows the 30-day
  count under the form, and the daemon logs it at save and at boot. Stored on the server's registry
  entry (`backup_schedule`), read by the watch daemon every minute, so it
  applies without a restart. The grid is fixed (`every 1d at 03:00` is 03:00
  UTC daily; `every 6h at 03:00` is 03/09/15/21; an interval that does not
  divide a day evenly, `5h` or `36h`, drifts through the day; the page shows
  where it lands next). It fires only on a slot boundary the daemon is up to
  see: a slot missed while stopped is not made up, and saving a schedule, new
  or edited, never starts a backup on the spot (the API tells the loop the
  save instant, so a boundary inside the next minute is not lost either). A
  scheduled run that collides with a manual backup, restore or export skips
  that slot rather than queuing, and the skip, like every scheduled run, is
  written to the baseline run history (a streak of identical skips is one
  record whose time moves to the latest missed slot) so the page shows the
  last run, its result and the last skip after a restart too; the daemon's
  own view of the job it last started fills in when the history file is
  unavailable or a job died without writing one (the daemon watches every
  job it starts, so that view is complete). When an update from the
  recorded changes fails and a full backup is started in its place, the
  page says so in red until a later scheduled update goes through. A
  schedule the daemon cannot serve at all (no producer possible: creation
  opt-in not set AND no update possible, such as no local folder, a
  lock-mode misconfiguration on such a server, no destination) is refused on
  save with
  the reason, and one already saved is reported as not runnable on the
  page, never silently skipped.
  `PUT`/`DELETE /api/servers/{id}/backup-schedule`; state on `GET /api/baselines`
  (`schedule`), and for one server alone on `GET /api/servers/{id}/backup-schedule`,
  which does not list the snapshots and adds `default_on_first` (no schedule
  yet, and one every `default_every` starts with the server's first snapshot). Every scheduled run on record says how it was made
  (`last_run.method`: `refresh` is an update from the recorded changes,
  `backup` a full read of the source) and, for a full backup, why an update
  was not possible when it ran (`last_run.why`, with a stable `why_code`:
  `no_index`, `no_local_dir`, `first_backup`, `previous_unreadable`,
  `fold_refused`, `fold_crashed`, `window_measured`, `window_age`). The
  last two are the only cases in which the daemon chooses a full backup
  over an update that could run. A full backup reads every row of the
  source and takes a lock, so it is chosen on evidence, never because the
  previous snapshot is old (#2659). `window_measured` is the cut-over on
  cost (#1721): before each slot the
  daemon measures what an update would have to fold (how far the index's
  high-water mark moved since the previous snapshot, against a cost model
  fitted on its last five measured updates, a fixed cost plus a per-event
  rate, and the duration of the last full backup on record) and takes a
  full backup instead when the update is estimated to cost CLEARLY more
  (more than twice as long AND over 30 seconds longer, #2181) and no
  recorded update that large was done in less time. The same margin
  applies when the cheapest recent update alone already costs more than
  the last full backup. Below the margin the update runs: a full read
  loads the source and an update does not, so when the two cost about the
  same the update is preferred (on a small source, 15 s against 6 s is an
  update; two minutes against 6 s is a full read). When one of the three
  is unknown (no full backup on record, no rate yet because the recent
  updates differ too little to read a per-event cost from, no count of
  the changes since the previous snapshot), when the estimate is inside
  the margin, or when no update has been measured since the last full
  backup, no full backup is chosen on the estimate and the update runs,
  however old the previous snapshot is: its age says nothing about the
  size of the source, which is what a full backup costs. The rule of the
  cheapest recent update, above, needs no count, so on a server that has
  measured an update since its last full backup it still applies with an
  unknown count, with or without a per-event rate (#2674). The count is unknown when the
  index does not answer the probe, when nothing on record says how far
  the index had been written at the previous snapshot (the run history
  does not hold it, or another process made the snapshot; an index that
  held no event then is on record as zero, and counts), when the
  server was pointed at another index, or when the index was rebuilt;
  the daemon log says which, once per cause, and that the update runs
  with no estimate of its cost. A snapshot with no record (one made by
  `bintrail baseline` from a shell, or by another process) still says
  where in the source's binary log it was read: its table files carry the
  GTID set or the file and position. Past that age, when capture's
  checkpoint is at or before those coordinates, capture recorded nothing
  since the snapshot, and the slot is decided as for a server that indexed
  nothing (#2674, below): the source is asked, compared with the
  snapshot's own GTID set (capture may have stopped before the snapshot
  was taken, and the snapshot holds what capture missed), and a slot whose
  source cannot be asked is skipped rather than updated. A source that
  wrote nothing past the snapshot gets the update, one that wrote past it
  a full read. Without that, the first update of such a snapshot published
  its rows again under a new date while capture was stopped. Coordinates
  that cannot be compared (a PostgreSQL source, a MariaDB GTID set, a
  snapshot with none, two binary logs of different names) leave the count
  unknown. After a long stop that update applies
  everything recorded since the previous snapshot. It reads those changes
  a page at a time and keeps the changed rows on disk past a limit, so
  its memory stays bounded, and nothing bounds how long it runs. It is
  refused on its own terms (a capture gap, a schema change, too many
  changed rows in one table, hours the index no longer keeps). A refused
  update is answered by a full backup at the same slot, and that one
  counts against the limit of one full backup a day in place of a failed
  update: with one already taken in the last 24 hours the slot is skipped,
  the card and the log say so, and the copy stays at its last snapshot
  until the limit passes. Before #2659 a long stop with nothing measured
  went to a full backup the schedule planned, which that limit does not
  count.
  `window_age` is not about cost. It is taken when the index recorded
  nothing since a previous snapshot older than two hours or six schedule
  intervals, whichever is longer (counted from when the full backup that
  made it finished, when a full backup did), so the index may be missing
  changes (#1791), and only where the estimate has not already settled
  the slot. That is a server with no usable per-event rate or no full
  backup on record, and one whose cheapest update takes a little longer
  than its last full backup, inside the margin. On a server with a rate
  whose cheapest update is shorter than its last full backup, an update
  with nothing to apply is estimated cheaper than a full backup and runs,
  whatever the source says. Where it does apply, the daemon asks
  the source whether it wrote anything the capture has not recorded, and
  updates when it did not, since there is nothing to fold. The source
  confirms that only when the capture's checkpointed GTID set is EQUAL to the
  source's `@@GLOBAL.gtid_executed` (a capture holding more than its source
  means the source was reset, restored or replaced), with no capture gap
  recorded since the previous snapshot, and no dropped rows (the capture's
  skip ledger) recorded since the newest full backup started. Dropped rows
  are dated against a full backup, not against the previous snapshot,
  because an update is folded from the index, which never received them:
  only a read of the source brings them back, and with no full backup in
  the run history any dropped row keeps the full backup. Evidence that
  capture is missing changes keeps the full backup, and the reason says
  what was found: the source is ahead (the capture may have stopped), a
  capture gap is on record since the previous snapshot, the capture
  dropped rows no full backup has read since, or the capture holds
  transactions the source does not have. So does an answer under which a
  loss cannot be ruled out (the record of dropped rows is unreadable, the
  index predates the capture's loss record, a GTID set does not parse),
  and any reason that is on neither list: the full backup is the default.
  An index that records nothing while the source keeps
  writing is a capture that stopped, and a full backup is the one producer
  that does not depend on it. A source that cannot be asked is not
  evidence (#2659), for these reasons only: a capture in binlog-position
  mode, which is what a source without GTIDs runs, since its checkpoint
  stops short of each commit, or one with no GTID checkpoint; PostgreSQL;
  a MariaDB source (no `gtid_mode`); an index on the source
  server itself, whose own checkpoint writes keep the source ahead, or
  one that cannot be told apart from it; a server with no source; a
  source that does not answer, or not in time, or fails the read of its
  GTID set; an index with no live capture on record, where the reason
  adds that no streaming capture has run against this index and, if one
  is expected, to check that it is running. A MySQL source whose
  `gtid_mode` is `OFF`, `OFF_PERMISSIVE` or `ON_PERMISSIVE` while the
  capture follows it by GTID is not one of them: it serves no reader by
  GTID, so the capture cannot be reading it, and the full backup stays;
  a source with GTIDs on and an empty executed set beside a capture that
  holds transactions is the reset source above. There the slot makes no
  snapshot at all: no full backup, since nothing says a change was missed,
  and no update, which would publish the previous rows under a new date.
  The slot is recorded as skipped with that reason (one record for the
  whole quiet stretch, its time moving to the latest slot), the card shows
  it and says the next run will make no snapshot
  (`schedule.next_method` is `skip`, with the reason in
  `next_method_why`), and the daemon log says it once when it starts, once
  a day while it lasts and once when it ends. It ends when a change is
  indexed or the source can be asked. It applies on a daemon that may not
  take full backups too. A skipped slot still sends to S3 the newest
  snapshot the upload interval kept on the local disk, once its upload
  slot comes, as a quiet update does. The skip gives way to the update
  when the snapshot cannot wait: its readers start close to the oldest
  hour the index keeps (the line the quiet-cycle gate re-anchors a
  snapshot on, #1689), a table was created since it, a capture loss is on
  record since it, or one of those could not be read (the reason tells an
  index that did not answer in time from a read that failed). Which one
  is said before the run, in `next_method_why`, and once in the daemon
  log, which words it as the end of the skipped stretch; the update's own
  run record keeps it too (#2674), in `last_run.update_why` (and the run
  record's `update_why`), apart from `last_run.why`, which is for full
  backups: the card says "This update ran because ..." under the last run,
  and so does the snapshot's detail. The
  update also runs when the index itself did not give the capture's
  record (it did not answer, or not in time, or `stream_state` could not
  be read; the probe's time limit covers both servers, and it says which
  one was being read when it ran out): its reason names the index, and
  an update with nothing to add publishes no snapshot, so the next slot
  asks again. While a kept snapshot is being sent to S3 the refresh slot
  is busy and the page says "Sending a snapshot kept on this machine to
  S3" (`refresh.sending_held`). **Read database now** is refused meanwhile,
  as it is during any other job on the server (one job per server), and
  the refusal names that job and since when (#2674): "The full read did
  not start: a snapshot kept on this machine is being sent to S3 since
  ... UTC; the full read can start once it finishes." Before, it said "a
  baseline is already running for this server" whatever held it. Stopping a source from the web interface
  (or with `STOP REPLICA` on the MySQL port, with the web console's login: the
  same Stop, which says so in a note; see [Time-travel SQL](time-travel-sql.md))
  acknowledges its capture-gap record and does not erase it: the Stop
  stamps the time of the acknowledgement beside the record
  (`stream_state.gap_acked_at`), which silences the alarm (the
  `lost_position` state, the `GAP LOST` verdict, the webhook and the
  Prometheus gauge) and nothing else. The verdict becomes
  `gap_acknowledged`, not `ok`, and the page shows the gap as on record
  (see the Restore coverage card and the Status page) for as long as the
  index still holds changes from the hour of the gap. A gap acknowledged that way still
  keeps the `window_age` full backup where that rule applies, and
  everywhere else an update whose window spans it is still refused (with
  nothing new indexed too: such a cycle is not skipped while a gap is on
  record since the snapshot), until one full backup is taken after the gap; from then on the
  gap is behind that backup and updates resume. A second gap raises the
  alarm again. After a full backup the
  model may not choose another one until an update after it has been
  measured (it may still choose an update): each full backup records the
  index's high-water mark before it starts, so the update that follows it
  is measured, and a rate that stopped being true gets corrected instead
  of choosing a full backup every other slot (#1737). Both say so in the daemon log with the numbers
  and on the page as the run's reason (the page's next-slot method uses the
  same measurement, cached for a minute); neither applies when a full
  backup cannot start (the creation opt-in off), where the update runs
  however long it takes, being the producer that can. Every update's run
  records `events`, `update_seconds` and `index_mark`, and every
  full backup that published a snapshot `index_mark` (a PostgreSQL one
  too, since #2761), which is what the model
  and the count after a restart or a full backup are read from. The reason is persisted with the run,
  never recomputed later, so a cleared bucket error cannot show the cheap
  producer for a run that read production in full (#1604); the snapshot
  detail carries the same on `run.why`. The page turns the two permanent
  reasons into the setting to change. The daemon-wide
  `--baseline-refresh-interval` below is independent and can run alongside.
- **Delete from S3 after** (#2596): under **More about this server**, a
  server with its own S3 destination has a field for the age past which
  DBTrail removes its snapshots from S3 (whole days; empty, the default,
  keeps them all). The field is shown to a session with `settings:write`;
  without it the saved age is shown with that note. The block says whether
  the cleanup runs and at what age (it can be longer than the one set: never
  shorter than the local "Delete by age", and the longest among servers
  sharing the destination), says in red why not when an age is set and
  nothing is removed (a sharing server with no age or one that cannot be
  read, the destination DBTrail was started with, a destination that is not
  `s3://`, an age shorter than a day or one that cannot be read; a
  standalone `serve` runs no cleanup and cannot see the service's settings,
  so there it says only that the service runs it, and claims nothing), shows what the last cleanup did
  since the service started (removed, kept as a table's newest, left for the
  next ones, skipped for a running restore, or stopped on an error with the
  permissions it needs), and folds a note on versioned buckets with a rule
  that expires the old versions a removal leaves. With an age in force, the
  first line of the S3 block says DBTrail removes old snapshots instead of
  "never removes one", and "No rule in the bucket expires these snapshots" is
  no longer a warning. The settings API carries `baseline_s3_retain`,
  `s3_retain_minutes`, `s3_retain_off`, `s3_retain_shared_with`,
  `s3_retain_shared_unreadable` and `s3_cleanup`. A saved age that is not a
  whole number of days shows as an empty field with its saved value beside
  it, and an empty field is then not a change: only clearing a field that
  showed a number turns the cleanup off.
- **Send to S3 every** (#2596): for a server with an S3 destination, the
  schedule form has a third row of choices: each update, 1 hour, 6 hours or
  24 hours. A new schedule starts at 24 hours (#2658); one that exists shows
  what it has, each update included. Choices shorter than the update interval are hidden,
  and a choice that goes out of reach when the update interval changes falls
  back to each update. The updates in between stay on this machine and are
  not sent, so the bucket grows more slowly, and if this machine is lost the
  newest snapshot in S3 can be that much older. The schedule's state line
  says the interval, a scheduled run that was not sent says so, and the
  bucket rule check on **Where and how often** counts the snapshots that
  reach S3 and the shortest rule from this interval, not from the updates.
  The **In S3** tile at the top shows how old the newest snapshot in S3 is
  whenever the newest copy is not there yet. It is amber when the bucket
  could not be read, when S3 is more than two intervals behind (an empty
  bucket counts from the oldest snapshot here), or when the newest snapshot
  was kept here for the interval and no schedule is running to send it; the
  schedule card then says so in red. That last one is said only where the
  schedules run, since a read-only `serve` sees every schedule as unable to
  run. A server that loses its S3 destination keeps the saved interval as an
  inert value, shown as not in use; a save that does not mention it is not
  refused for it, and one the new update interval left too short is dropped.
  `GET /api/baselines` carries `s3_destination` and `s3` (`newest`,
  `newest_age_hours`, `unread` when the bucket could not be listed in full,
  `held_newer`, and `held_unknown` when that could not be told), read from
  every listed snapshot rather than the 50 the
  page shows, since with updates every few minutes the newest S3 copy is
  usually past them. The setting is stored as `upload_every` in the schedule.
- **Automatic baseline refresh** — when `--baseline-refresh-interval` is set,
  the panel reports the daemon's last automatic refresh for the selected
  server: how many tables it published, or that it published nothing and why.
  A refusal there is the fail-closed contract working (a capture gap, a schema
  change), not a broken daemon — nothing was overwritten and the next run
  retries. The exception is a run refused for too many changed rows (see
  [the limit](dump-and-baseline.md#refreshing-on-a-schedule)): the next run
  starts from the same backup over a longer window, so the panel says it is
  refused again until a newer full backup exists. The partial files that run wrote are removed and the daemon log
  names the directory either way, so a table that refuses every interval does
  not fill the disk with unusable snapshot directories
  ([details](dump-and-baseline.md#refreshing-on-a-schedule)). The refresh is
  opt-in on its own: it does not require, and does not enable, the **Create
  baseline** button.

**Checks** (`/snapshots#checks`, under `watch` only) carries the verification
runner and the history of past runs for the selected server.

The per-table results use a few words of their own:

- **Row history**: every recorded change to one row, oldest to newest. The
  check walks each row's history in order.
- **Before-image**: each update or delete stores what the row looked like just
  before it. The check compares that against what the previous change left.
  Undo scripts are built from these images.
- **No known earlier state**: the check saw a change but held nothing older to
  compare it against. A longer window may reach the history it needs
  (`bintrail verify --check recover --lookback`).
- **Nothing to check**: the table did not change, or only gained new rows. Zero
  comparisons is the expected result there, not a finding.

The Backups summary card that used to point here from Storage is gone (#1543):
this is a part of the page in the same sidebar entry, and the pointer only
existed because the page it pointed away from was a drawer.

### Where and how often (`/snapshots#setup`)

This part of the page owns every parameter that shapes a backup or a snapshot
(#1582; a page of its own until #1573),
because no two of them were configured the same way: some are daemon flags,
some are environment variables, some live per server in the registry, and the
precedence between them — per server, then daemon flag, then nothing — was
real and invisible. A server backed by the daemon's `--baseline-dir` showed
an empty Local folder field, indistinguishable from a server with no backup
location at all.

One DBTrail installation writes into one folder or S3 prefix. When the
selected server's location holds snapshots signed by another installation,
its settings say so in red and name the other writer by its `bintrail_id`;
nothing is refused. See
[One writer per location](dump-and-baseline.md#one-writer-per-location).

The page offers three settings and nothing else: how often the copy is
updated, a manual read of the database (Read database now) and retention: the
daemon's retention row and the per-server rows. What is set in the launch command (the lock mode, the `.sql` build
folder, the verify table filter, the default locations) is documented under
[settings that need a restart](https://www.dbtrail.com/docs/settings/backups#set-at-startup) and no
longer drawn on the page.

- **Local folder** (#1681) — every server keeps a copy of its snapshots in a
  folder on the machine DBTrail runs on; the yes/no question left the page
  and the answer is yes. A server added from the web interface gets one of its own,
  `<state dir>/snapshots/<server id>` (the state directory is the one holding
  the server list, `/var/lib/bintrail` in the compose stack), created `0700`
  and named by the server's id, so renaming the server moves nothing. The
  row also asks how many to keep, with or without an S3 destination (#2658):
  a new server keeps the newest 3,
  and older ones are removed; empty keeps every snapshot. Older snapshots go after each new snapshot, and at the hourly cleanup, never the
  only copy of a table. No snapshot is kept for being recent (#2678). With an S3 destination a snapshot past the count goes
  only once S3 has it: one S3 does not have stays, is counted on the card
  ("Not in S3 yet, so kept here") and is sent again; an update the schedule
  did not send to S3 was never meant for the bucket, so it goes by the count
  alone, without waiting for S3; and when S3 cannot be asked the cleanup
  removes no snapshot that was sent to S3 and the list says so in red. The
  list marks each snapshot that goes at the next cleanup, worked out by the
  cleanup's own rule (#2675): past the count and, with **Delete by age**
  set, older than that age too, never the newest copy of a table, the
  `current` target or the last restore's result. A server whose S3
  location is also another server's is not pruned to a count, since S3 could
  answer for the other server's snapshot: its card says so and names the way
  out, a prefix of its own. Giving a server its first S3 destination while
  its schedule runs starts **Send to S3 every** at 24 hours in the same
  save, and the save's message says so. A server
  saved with an S3 destination before this rule has no count (the one it had
  did nothing and was cleared on upgrade), so it keeps every snapshot until
  one is set. A folder no cleanup reaches says so on its row, with how much
  it holds, and the low-disk warning names a snapshot folder on that disk
  when it holds more than the index (#2475). The daemon's **Delete by age** (`--baseline-retain`) is the
  old way: it still removes by age where it is set, and on a server with a
  count a snapshot goes only when it is past the count and older than the
  age.
  Changing only the count on a server's own folder is the choice to remove
  the older ones there, so it is not refused. Moving a server that has a
  count to another folder that already holds snapshots is refused (from
  this row or the server form), and a server added on a folder that already
  holds snapshots starts with no count, so it keeps them all.
  Beside the count the row says how far back that lets you go: the count
  times how often the server gets a snapshot on its own: its schedule
  (including full backups that fall between its runs) and the
  `--baseline-refresh-interval` loop together, since both write into the
  folder (for example 3 daily snapshots reach back up to about 3 days, but
  only about 3 hours if an hourly refresh also runs, and 3 snapshots every
  5 minutes reach back up to 15 minutes; "up to", because right after a
  new snapshot the oldest kept is one interval younger), and never less
  than the `--baseline-retain` age, which keeps younger snapshots past the
  count. For a server with an S3 destination the row says instead that a
  restore reads S3, back to the oldest snapshot sent there (a restore fails
  while nothing has been sent, whatever the folder holds), and, when the schedule
  sends to S3 less often than it updates, how much of the recorded changes
  a moment between two sends replays at most. When nothing takes snapshots on a timer it names no number, since
  the reach then depends on when snapshots are taken. The count it uses is the one the Snapshots
  listing reports (`local_retention.keep_newest`); a number typed and not
  yet saved or applied reads "Once this number applies". Past the oldest
  snapshot kept, a restore, a `.sql` export and full-table time travel have
  no snapshot to start from, so they cannot reach that far back; the
  recorded row changes themselves (row history, `recover`) do not depend on
  snapshots and keep their own retention. A folder that two servers shared
  is never counted, and neither is one that stopped being shared while it
  still holds the other server's snapshots (the other server was deleted or
  moved away): a snapshot does not record which server wrote it. That folder
  keeps everything until its server moves to a new empty folder. A server
  whose creation failed half way leaves no such mark. A table
  that did not change keeps its last file (a hard link where the filesystem
  allows it), so a new snapshot only costs the tables that changed. No
  request can make a server keep its snapshots only in S3 (#2431): saving
  `local_copy: false`, emptying the folder, or giving a server that has no
  folder an S3 location alone is refused. A server saved with an S3 location
  and no folder by an earlier version gets its default folder when `watch`
  starts: the daemon saves it, logs it, and moves the snapshots it had
  mirrored for SQL into it (see
  [SQL on a server whose snapshots are only on S3](#sql-on-a-server-whose-snapshots-are-only-on-s3)).
  A server that still has no folder (the daemon could not make one, or the
  server list was written by a newer version and is read-only) gets no
  snapshot: **Read database now** is refused with "this server has no local
  snapshot folder", the schedule skips its slots with that reason, the
  Getting started list says so, and its settings say it in red.
  A folder is checked when it is saved: it must be a full path, a missing one
  is created, and DBTrail must be able to write into it. That is on the
  `watch` daemon, which takes the snapshots; the read-only `serve` creates
  no folder and writes nothing but its server list, so there a folder must
  already exist and be writable by its user, and a server it adds gets no
  default folder. Saving needs `servers:write`; a session without it sees
  the answers and no controls. The server edit form no longer carries these
  fields, and an edit that leaves them out keeps what is stored. Servers that existed
  before #1681 are unchanged: none gets a folder or a count it did not have.
- **Per server** (changed on the Snapshots page): each registry server's
  Local folder, S3 location and keep count, editable in place, with which location is in force
  drawn rather than said: the server's own case (own location, daemon
  default, or no location) under its fields, with a tick or a cross per lane.
  The daemon default backs time-travel, verification and `.sql` exports but
  backups, restores and the schedule refuse, which is the cross on that
  case. The per-server fields left
  the server edit form for the Snapshots page; an edit there that leaves them out
  keeps what is stored, so it cannot wipe them. A stored schedule that cannot run as
  things stand shows the refusal above the compact block; the schedule
  itself and the full-backup note sit inside it. Save wakes up when a field
  differs from what was loaded.
  A server with its own S3 destination also gets the growth line and the
  rule (#1622), schedule or not, since the Read database now button, a restore
  and the daemon-wide refresh upload too: about how many full backups
  reach the bucket every 30 days at the schedule's rate (or that every one
  stays, without a schedule), and that DBTrail never removes one. Under
  **Bucket rule to expire old backups** the page generates a lifecycle rule
  scoped to the backup prefix only, with the two commands to read the
  bucket's current rules and to apply the merged set, and says what such a
  rule cannot do: it expires by age alone, so it cannot spare the only
  complete copy or a backup a restore is reading, and a stopped schedule
  under an age rule reaches zero backups. Three refusals, in red: a
  retention shorter than the schedule (the newest complete backup would
  expire before the next one exists; no rule is shown), backups at the
  bucket root (an empty prefix would expire everything in the bucket), and
  archived changes stored under the same prefix as the backups (the rule
  would expire the evidence recovery is built from). Another server's
  backups nested under the prefix are named, since they would expire under
  this rule. The prefix is spelled exactly as the daemon builds object
  keys, spaces and slashes included, so the rule matches what was really
  written. The rule also expires noncurrent versions after the same number
  of days, since on a versioned bucket an expiration alone only writes a
  delete marker; under an Object Lock retention nothing expires before it
  ends. DBTrail itself never deletes from S3 and never sets a bucket rule;
  the rule is the operator's to apply.
  Above the rule, one line says whether the bucket already expires these
  snapshots (#1680). The web interface reads the bucket's rules after the row is
  drawn and answers with one of three states. A rule covers this prefix: the
  line names it and the age it expires at, and turns red when that age is no
  longer than the schedule interval. No rule covers it: the line is red and
  says the bucket grows without limit, with the schedule's rate when there
  is one. The rules could not be read: the line says so, and that a missing
  `s3:GetLifecycleConfiguration` permission is the likely reason; it
  never reads as "no rule". A disabled rule, a rule on another prefix, and a
  rule that only moves objects to another storage class, expires old
  versions or aborts unfinished uploads do not count. A rule limited to
  objects with a tag or a size is not counted either, and the line says how
  many of those it found. The whole-bucket one-year rule that
  `bintrail init --s3-bucket` sets does count. With several rules, the
  shortest age is the one shown, since it deletes first. Whether the bucket
  keeps versions is not read (it needs another permission). On a bucket that
  does, a rule that expires current objects only leaves the old versions in
  place and the bucket still grows, which is why the generated rule expires
  those too; when the rule found has no expiry for old versions, the line
  says so. The read is one
  request with a 5 second limit, its answer is reused for 30 seconds, and it
  is only a read: `bintrail doctor --baseline-s3` reports the same answer
  from the command line ([s3-iam-policy.md](s3-iam-policy.md)).
- **Set at startup** — the nine daemon-wide values (`--baseline-dir`,
  `--baseline-s3`, `--baseline-retain`, `--baseline-refresh-interval`,
  `BINTRAIL_CONSOLE_BASELINE_LOCK_MODE`, `BINTRAIL_CONSOLE_BASELINE_TRIGGER`,
  `BINTRAIL_CONSOLE_BASELINE_STAGING`, `--verify-interval`,
  `--verify-tables`), each shown verbatim with the exact flag or variable
  name, on a plain card with one **Restart to change** chip. An empty value
  reads as the word for what applies (`none`, `off`, `all tables`, `temp
  folder`), never as a fault. Read-only on purpose: the web interface never edits
  the process's command line or environment. A value the daemon refused
  (today: an invalid lock mode) stays loud under its row.

The per-server half is the whole page on standalone `serve`: the
daemon cards describe loops only `watch` runs, but the backup location is
registry state, and the Snapshots page is its only editor.

### The Retention page

Under `watch` the sidebar grows a Retention page. It was half of one page,
Storage, which had become a drawer: seven cards from five unrelated concerns
(#1543), split by the question each answers into Retention and This daemon.
This daemon was then dissolved (#1867): each of its three cards went where
its question is asked, and the section after this one says where.

**Retention** — what happens to your data as it ages:

- **Rotation** — the effective policy (override vs DBTrail's defaults) with an
  edit shortcut to the rotation dialog.
- **S3 archiving per source** — every monitored server with its
  `Archive to S3` destination (or `drop-only` when none), with a shortcut into
  that server's edit form. The boot (cli) index always rotates drop-only.

**Where the This daemon cards went (#1867):**

- **AWS credentials** — which credential signals this process sees, as one
  sentence plus a "Raw signals" fold under the **S3 location** field of a
  server's snapshot setup, shown while an S3 location is typed or saved.
  Presence and the non-secret profile and region names only; no value is
  ever shown or stored. A server with its own access key (Manage servers)
  reads that it signs with its own key instead.
- **Staged downloads** — under the .sql lane on Snapshots: what is staged on
  the machine, how many builds are for other servers, and a "Staged builds"
  fold with each build's size, state and deadline.
- **Usage telemetry** — a note at the foot of **Status**, for a session that may
  read settings; described below.

Two cards left the page entirely. **Backups & disk space** moved to the
backups page beside **Scheduled backups** (#1543), from there to the
**Backup settings** page (#1582), with that page into the "Where and how
often" section of **Snapshots** (#1573), and was removed in #1681: reusing an
unchanged table is unconditional, and the saving it described is said beside
each server's local-copy question, where it is true or not.
**Download a DuckDB schema** moved to the SQL page, from there to
**Connect** (#1549) — `GET /api/views.sql` requires `settings:read`, while the
SQL page is gated on `query:execute` and on the `sql` capability, so the
download was unreachable for a role the endpoint would have authorized, and
gone entirely on a daemon started with `BINTRAIL_CONSOLE_SQL_PANEL=0` — then
to **Backups** (#1581), below the snapshot listing, to **MCP Server**
(#1573), and finally to **Snapshots → Download**, folded under **Use it where
it lives** beside the Iceberg export: MCP Server is about connecting an AI
client. The **To open in DuckDB** lane above it is one download: the archive
carries its own `views.sql` with `./` paths, so it opens wherever it is
unpacked, and the lane shows the command to run in that folder. It no longer
has a second **Download views.sql** button, whose file named the server's own
folders and so pointed at nothing on the reader's machine. The old `/storage` link still works
and lands on Retention.

- **Table deltas are not on the Retention page.** Table deltas (#1638), which make a refresh keep a changed table's file and write its changes beside it, are on by default (#1729) and turned off with a daemon flag only (`--baseline-table-deltas=false`, or `BINTRAIL_BASELINE_TABLE_DELTAS=false`); there is no card for them in the web interface. It changes the files every refresh publishes; [Dump and baseline](dump-and-baseline.md) describes the layout, who reads it, and what to do with DuckDB views when turning it on or off.

- **Table deltas and the retention (#2959).** With table deltas on, the **Rotation** form does not save a retention under which they can never work. A table's changes are kept beside its file only while the index still holds every change since that file was written, with a margin of one hour plus one update interval, so the retention has to be longer than **two update intervals plus one hour**. Below that line every update writes every table again in full, however little changed. That line is the minimum, not the retention to choose: rotation drops whole hours, so the oldest hour the index keeps can be up to an hour newer than the retention says, and just over the minimum most updates still write the tables in full. Table deltas work on every update from **two update intervals plus two hours**, which the form recommends.

  | Update every | Shortest retention the form saves | Recommended |
  |---|---|---|
  | 5m (what a new server starts with) | `2h` | `3h` |
  | 20m | `2h` | `3h` |
  | 6h | `14h` | `14h` |
  | 1d or more | no limit | none: see below |

  **Updates a day apart or more have no limit.** A table's changes are kept beside its file for a day at most, so with updates that far apart every update writes every table in full on any retention, and a longer one would buy nothing. The form asks nothing for such a server, and with updates more than a day apart its **Update the copy** card says so in grey. Among several servers the one updated least often decides, counting only those a retention can do something for: a server updated daily does not raise the limit of one updated every 5 minutes. A schedule that cannot run, one whose every run is a full read, and a PostgreSQL source do not count either.

  The retention already in use is saved again as it is, so the interval and the future partitions can still be changed. The way to a shorter retention is to turn table deltas off first: `baseline-table-deltas = false` in `dbtrail.cnf` (the one way that works on Docker Compose without editing the service's command), or `--baseline-table-deltas=false`; then restart.

  The form cannot see every way to that state: `--rotate-retain` given to the daemon, a policy saved by an earlier version, or a schedule made longer afterwards. For those the form shows the finding in red when it opens, the server's **Update the copy** card on **Snapshots** says "Every update writes every table again in full" with the retention it needs, and the daemon log carries one warning a day per server and schedule (`table deltas are on and the index retention leaves no room for them`).

- **Reusing an unchanged table** (`--baseline-carry-forward-unchanged`, on
  by default) has no card since #1681. Where the filesystem allows a hard
  link, two snapshots then share the same bytes on disk, so deleting the
  older one frees nothing while the newer one still points at it, and a `du`
  per snapshot directory double-counts it (one `du` over the root reports the
  truth). It does not apply when the previous snapshot is read from S3
  into a local folder, because linking a file needs both ends on a
  filesystem. With table deltas on (the default) an unchanged table and its
  pair are kept whether this is on or off; it governs only tables without
  deltas. A
  `baseline_refresh:` block saved by an older version is ignored and kept in
  the registry file untouched.
  See [dump-and-baseline.md](dump-and-baseline.md#refreshing-on-a-schedule).
- **Staged downloads**: the `.sql` backups built from the Snapshots page that
  are waiting on the daemon's disk for their download: each build's server,
  size and download deadline, the total, and where they live. A build is
  removed once downloaded or 4 hours after it finished, so this card is
  usually empty; it exists so that space is never invisible. A build that
  could not be removed stays listed with the reason (a previous build a
  newer one could not clear included) and is retried every minute. Shown
  only on a daemon that can build `.sql` backups.
- **Download a DuckDB schema** (#1528, formerly *Query in DuckDB*; on **Snapshots → Download**, folded under **Use it where it lives** beside the Iceberg export) — a one-click download of `views.sql`: a ready-made
  DuckDB schema over the selected server's own Parquet — one
  view per table in the newest baseline snapshot, named like the source table
  (`shop.orders`), plus
  an `events` view across every archive source registered in `archive_state`
  when you tick **Include the change log**. It
  is the same file `bintrail views` writes, and from a terminal on DBTrail's
  machine `dbtrail views <server> > views.sql` writes this download itself,
  same boxes as flags. **The web interface does not run it.**
  You get a text file; your own DuckDB executes it, in your process, on your
  machine — which is why unrestricted SQL over your lake needs no sandbox, no
  timeout and no result cap here. No credentials appear in the file (S3 uses
  your AWS credential chain), so it is safe to share or commit. Archive
  sources are named for another machine: an archive registered with both a
  local path and an S3 location is listed by its S3 location (state views
  point wherever the server's backup destination points). The S3 secret it
  creates lasts one DuckDB session, so run the file again (`.read views.sql`)
  in each session that reads S3. The state views follow the newest backup: they
  read through the backup folder's `current` pointer, which a NEWER backup
  updates (a point-in-time restore publishes a backup dated in the past, and
  deliberately does not take the pointer), so a scheduled backup reaches an already-downloaded file with
  nothing to download again, and all the views move to it together. What does
  not follow is which views exist and how each `DECIMAL` column is read, both
  decided from the backup named in the file's header, so download again after a
  table is added or dropped or a column changes type. For a fixed point in
  time, generate the file with `bintrail views --pin-snapshot` instead (the
  download has no box for it); a backup destination in
  S3 has no `current` pointer to follow, so it follows the newest completed
  backup instead, resolved when the file is read, and the generated file says
  which of the two it did. The download gives you one view per table by
  default; tick **Include the change log** for a view over every archived
  change, which takes longer to open the further back your archive goes because
  it reads a piece of every archived file first. Tick **…and the live index**
  under it before
  downloading to add a second leg over the index itself, covering the recent
  changes rotation has not archived yet (the same thing `bintrail views
  --include-live` adds). It is off by default for two reasons the card states:
  that leg reads the live capture index and cannot narrow the read, so every
  query over it scans the whole table and competes with capture on that
  server; and the file then carries the index host, port, database and user.
  Never its password: the slot is written empty for you to fill in your own
  session. A server whose index the daemon reaches over a unix socket
  refuses the box, because the file locates the index by host and port so it
  can run on another machine. When the index's registered sources cannot be
  read, the file says so and the daemon logs the reason, so a revoked `SELECT`
  on `bintrail_servers` is diagnosable rather than one sentence in a file.
  The card is hidden for a server with archives disabled, for one with
  nothing archived and no baseline yet, and while an access-control profile
  is active — the file
  maps straight onto the unredacted Parquet a profile exists to withhold.
  For an engine that wants a table rather than files (Spark, Trino, Athena, or
  DuckDB without the merge step), `bintrail export iceberg` writes an Apache
  Iceberg copy of each table from the same baseline plus the change history
  (archives and live index), kept current run after run; it is a scheduler command, not a feature of the web interface, and it
  never runs inside `watch`. See [Iceberg export](iceberg-export.md).
- **Usage telemetry** — the current state of DBTrail's metadata-only usage
  telemetry and a one-click opt-out. Turning it off stops this `watch` daemon's
  beacons immediately (no restart) and records the machine-wide choice, exactly
  like `bintrail telemetry off`. When an environment variable (`DO_NOT_TRACK`,
  `BINTRAIL_TELEMETRY`) or the `--telemetry` flag already controls it, the card
  says so and defers to that. Open **Show a sample event** to see the exact
  JSON one event would carry, the same bytes `bintrail telemetry show` prints;
  opening it sends nothing. See [TELEMETRY.md](./TELEMETRY.md).

### SQL in the browser

The Overview's **Ask it here** card opens an editor on the page. You write a
`SELECT`, press **Run** (or Ctrl+Enter, Cmd+Enter on a Mac), and the result
comes back as a table. It runs on DBTrail's copy of your data, the Parquet
files on the index host. It never runs on MySQL.

What you can query is what the copy defines: one table per source table, named
like the source table, `shop.orders` (the table as of the newest snapshot;
a name DuckDB cannot read bare is quoted, `demo."order.items"`), and `events`,
the change log, when archived changes exist on local disk. Under `watch` with
an S3 location set from the start they do not, once the first hour has been uploaded: each archived
hour is uploaded and the local file removed once the upload is confirmed, so the
local folder no longer holds the whole change log, `events` is not listed, a
note under the list says why, and a query
that reads it is refused with the two things that do answer: the **Events**
page for one row's history, and your own DuckDB over the bucket for the whole
of it (**Download a DuckDB schema** with **Include the change log**, and
**Works on another machine** to run it anywhere but the index host). The list on the left
shows them; type in the filter to narrow it, click a name to put it in the
query. The line under the editor says how old the copy is.

The limits, so a query can never hurt capture:

- Each query runs in its own process, separate from the one that captures,
  with 2 threads and 2 GB of memory by default (`--sql-memory`, at least
  512MB). A query that needs more fails with an out-of-memory message;
  capture does not notice. The line under the editor shows the memory in
  force. It can be changed in **Settings, MySQL clients, Memory for SQL on the
  copy**: Save applies it to the next query, with no restart, and **Use
  default** goes back to 2 GB. A value given where DBTrail starts
  (`--sql-memory` or `BINTRAIL_CONSOLE_SQL_MEMORY`) wins; the panel then
  shows it read-only and says so, and removing it (and restarting) hands the
  setting to the page. The saved value lives in `console-sql-settings.json`
  beside the servers file; DBTrail reads that file when it starts, so change
  it from the page rather than by hand. Once a
  query has run, a process per slot is kept started and waiting for the next
  one, so a short query does not pay the start (about 53 ms down to 11 ms for
  the shortest, measured). Each still runs ONE query and exits, never a
  second. A waiting process holds about 11 MB of its own, and they stop
  after five minutes with no query.
- On Linux, each query can also run under a memory ceiling of its own that
  the system keeps (a memory cgroup: its memory plus a quarter, at least
  256 MB more). The memory above is DuckDB's own budget, and a query can
  grow a little past it; without a ceiling of its own, a query that grows a
  lot past it is only stopped when the whole machine runs out of memory,
  and the system then chooses what to stop, which can be the index MySQL.
  With the ceiling the query is stopped alone and reads as out of memory.
  DBTrail sets this up by itself where it is allowed to make cgroups inside
  its own: in the Docker install, uncomment the `security_opt` lines of the
  `bintrail` service in `docker-compose.yml` (Docker Engine 28 or later)
  and recreate the container; under systemd, add `Delegate=yes` to the
  unit. Everywhere else queries run without it, as before. **Memory for
  SQL on the copy** says whether it is in effect and, when it is not, why.
  After a query is stopped this way `docker inspect` reports
  `OOMKilled=true` for the container, although it kept running.
- A query whose tables have more than 384 MB of changes not merged into them
  yet (all the tables it names, together; the line grows with the memory,
  768 MB at 4GB) is answered from the newest earlier copy in which those
  tables fit, and the result says which copy and why. The answer is
  consistent with that copy's moment, like every answer here: SQL on the
  copy reads a point in time, not the source as it is now. With no such
  copy kept on disk the query is refused before it runs, with the
  name of the table that has the most. Between two rewrites of a table,
  DBTrail keeps its changes in small files beside it, and a query has to
  merge them in memory; past that size they do not fit. DBTrail merges the
  changes into the table on its own, within a day while updates run
  ([Snapshots and updates](dump-and-baseline.md)). Until then, and for any
  heavy read, use your own DuckDB (below): this page is for quick looks on
  the host that captures. The table list on the left shows how many MB are
  waiting beside each table that has any: in amber from three quarters of
  the line, in red past it (a query naming that table reads an earlier
  copy, or is refused when there is none), with a line under the list naming
  the red ones. A query over several tables adds
  their changes together, so two tables under the line can still be refused
  together. The list is read again after each query.
- 60 seconds. A longer query is stopped.
- 1,000 rows come back. The page says when there were more. **Download CSV**
  saves the same rows as a file.
- One query at a time per person, two at a time for the whole daemon by
  default (`watch --sql-max-in-flight`, see below; the MySQL port has
  workers of its own, in the router). One more
  statement waits for a free slot, up to 30 seconds, and runs as soon as one
  is free, so a burst turns slow instead of failing. One identity still runs
  one statement at a time: a dashboard's panels come one after another, and
  a panel that would wait more than 30 seconds is still refused. Past 30 seconds, or with 16 statements
  already waiting, it is refused as busy (HTTP 429). The line of 16 is one
  for the whole daemon, and `bintrail_sql_slot_wait_seconds` and `bintrail_sql_slot_waiting`
  ([Observability](observability.md)) show the wait. It never runs beside the
  others: the process that serves it is the one capturing changes. Waiting
  costs nothing, because the slot is taken before anything is read, and a
  page closed while waiting leaves the line. For a team
  or a dashboard tool, each reader's own DuckDB on the bucket is how reads
  scale (see [Dashboards](dashboards.md)).
- Only the tables a query names are prepared before it runs, so a copy with
  hundreds of tables costs a short query no more than a copy with a few. A
  query that lists tables (`SHOW ALL TABLES`, `information_schema`,
  `duckdb_tables()`), or that names a table the copy does not have, gets
  every table, so the list is complete and a misspelled name is still
  answered with the closest real one.
- The engine's catalog functions that list schemas, tables and columns
  (`duckdb_tables()`, `duckdb_columns()`, `duckdb_schemas()`,
  `duckdb_views()` and the like) answer; those that show the engine's own
  settings, secrets, extensions, caches, temporary files, variables or logs
  (`duckdb_settings()`, `pg_settings`, `getvariable()`, `SHOW VARIABLES`,
  `current_setting()` of a setting that holds a path, ...) are refused, and
  an error never names a folder of the host: the folder reads `<hidden>`.
- On a MySQL or MariaDB server, text ignores case as MySQL's default
  collation does (`'Paid' = 'paid'`
  is true, `GROUP BY` and `SELECT DISTINCT` fold case), and NULLs sort first
  on an ascending `ORDER BY`, last on a descending one. A PostgreSQL server
  runs by PostgreSQL's rules instead
  ([how each type reads](postgres.md#how-each-type-reads-in-sql-on-the-copy)). Accents are NOT
  ignored: `'café' = 'cafe'`, `'ß' = 'ss'` and full-width letters are false
  here and true on MySQL (docs/time-travel-sql.md lists every difference).
  Not folded: `LIKE`, `REGEXP`, `count(DISTINCT ...)`, `instr`/`position`,
  and the duplicate removal of `UNION`.
  A column MySQL declares under a `_bin` collation is compared byte by byte,
  as on MySQL.
  A DuckDB of your own over the same files keeps DuckDB's defaults, so the
  same query can group `live` and `LIVE` apart there.
- Read-only. One `SELECT` per run (`DESCRIBE`, `SHOW` and `SUMMARIZE` work
  too). It can read the copy and nothing else on the host: no other file, no
  network, no extension.

Every query is written to the audit trail when one is installed: who ran it,
on which server, the statement, and how many rows came back. The response's
`phases_ms` field, the daemon's log at debug level, and the
`bintrail_sql_statement_phase_seconds` histogram under `watch --metrics-addr`
([Observability](observability.md)) say where the time went: `slot_wait`
(the wait for a free slot), `view_build` (the console's own discovery, which
stops before the worker starts), `views_for` (the console's callback inside
the worker's run, once the worker knows what the statement names: the
tables' recent changes, the checks on those names, and the views script),
`tails` (the part of `views_for` that reads the tables' recent changes, or
brings them up to date when none are published for the snapshot the
statement reads; present only when that step ran, which is a statement on
the MySQL port with recent changes on, so a statement from this card has no
`tails` key rather than a zero), `spawn` (the worker's whole lifetime, which
contains `open`, `lockdown`, `views` and `query`; what is left of it is
process start, result encoding and exit), `decode`, `total` (the worker's
run) and `wall` (the whole statement, from the console accepting it to the
result being handed to the port or the response). `views` is
installing the views the query names, including the console writing them
while the worker waits, so it contains `views_for`. `wall − total −
slot_wait − view_build` is time no phase accounts for. A statement answered
from an earlier copy (one with fewer unmerged changes, or the snapshot before a
new one whose recent changes are not ready) ran twice; its `wall` covers both
runs and the search for that copy, and the console's own phases are the two
runs' added together, while the worker's phases and `total` are the run that
answered.

Who sees it: a session that holds the `sql:execute` permission. With no access
policy (the built-in password login and the static token) every session holds
it. It is **not available**:

- to a session with a data profile or table and column restrictions. The
  profile filters what the console shows, and SQL reads the raw files, which it
  cannot filter;
- for a server this process only reads from S3 (it keeps no local snapshot
  folder), until DBTrail has brought the newest snapshot to local disk. SQL
  reads files on this machine, so for such a server `bintrail-console watch`
  keeps a local mirror of its two newest snapshots under the state directory
  (`copy-mirror/`), and the card appears once the first one is there. See
  [SQL on a server whose snapshots are only on S3](#sql-on-a-server-whose-snapshots-are-only-on-s3);
- when archive access is disabled for the server.

In those cases the card is not shown. For no row cap and no time limit, query
the same files in your own DuckDB: **Download a DuckDB schema** on the **MCP
Server** page writes a `views.sql` over them. See
[Query in DuckDB](https://www.dbtrail.com/docs/guides/query-in-duckdb/).

#### Map functions on the SQL page

On a MySQL or MariaDB server, a statement that calls one of the `ST_`
functions of DuckDB's `spatial` extension runs with it: `ST_Contains`,
`ST_Distance`, `ST_Area`, `ST_Transform` and the rest of
[its functions](https://duckdb.org/docs/stable/core_extensions/spatial/functions).
The MCP `sql` tool does the same. The functions are DuckDB's, not MySQL's:
some carry a name MySQL has too and give another answer, which is why a
client of the MySQL port does not get them. Its spatial statements are
answered by MySQL, except
[the ones the copy answers as MySQL does](time-travel-sql.md#map-functions-on-the-mysql-port).

The copy holds a spatial column as MySQL stores it, 4 bytes of SRID and then
the geometry as WKB, in a `BLOB`. To use it, drop the 4 bytes:

```sql
SELECT id, ST_AsText(ST_GeomFromWKB(from_hex(substr(hex(g), 9)))) AS g
FROM geo.places
WHERE ST_Contains(
        ST_GeomFromText('POLYGON((-75 3, -73 3, -73 5, -75 5, -75 3))'),
        ST_GeomFromWKB(from_hex(substr(hex(g), 9))));
```

In a column with SRID 4326 MySQL stores longitude first, whatever
`ST_AsText` shows there, so `ST_X` is the longitude.

Three limits:

- The extension is loaded only for a statement that calls one of its `ST_`
  functions (about 30 ms, which no other statement pays). A statement that
  uses one of its types with no such call, `NULL::POINT_2D` for one, does not
  have it, and neither does one that calls only the eight `ST_` functions
  DuckDB has without it (`ST_AsText`, `ST_GeomFromWKB`, `ST_SetCRS`, ...).
- A coordinate system is given as an authority and a code written in the
  statement, and `ST_Transform` takes both, the one it reads and the one it
  writes: `ST_Transform(g, 'EPSG:4326', 'EPSG:3857')`, with the geometry as
  its first argument, nothing before the name and no argument named
  (`g.ST_Transform(...)` is refused). A PROJ string, WKT,
  a column or an expression is refused, because the library that reads them
  opens files on its own.
- The functions that read map files (`ST_Read` and the like) are refused,
  like every table function not on the SQL page's list.

When the extension file is missing or was built for another DuckDB, the
statement fails on the function it calls and the error ends by saying the
extension could not be loaded. The console's log says why, once an hour, and
`bintrail doctor` on the server says where the file is looked for (the chart's
image does not have it: on Kubernetes, read the log of the `duckdb-spatial`
step). The installers put the file in
place ([without Docker](install.md), [with Docker](docker.md#duckdbs-spatial-extension),
[on Kubernetes](kubernetes.md#duckdbs-spatial-extension)).

#### SQL on a server whose snapshots are only on S3

A statement runs in a process with no network, so it cannot read a bucket:
SQL needs the snapshot on this machine. Every server whose snapshots `watch`
writes keeps them in its local folder (#2431), and that folder is what SQL
reads. The mirror below is for a server whose snapshots this process only
reads from S3: the server `watch` was started with on its command line with
`--baseline-s3` and no `--baseline-dir` (the daemon never writes snapshots
for it), and a server in the list that still has an S3 location and no
folder. `bintrail-console watch` brings their snapshots to disk itself, and
`serve` and the router read the same mirror when they share its state
directory:

- **What it keeps.** The two newest complete snapshots, in
  `copy-mirror/<server id>/` under the state directory. The newest is what
  statements read; the one before stays for a statement that started just
  before the newest arrived. Older ones are removed. Everything else that
  reads this server's snapshots (recovery, time travel, the Snapshots page,
  the downloaded `views.sql`) keeps reading the bucket: the mirror is a cache
  for SQL, not a second copy of the backup.
- **When.** When the daemon starts, right after any snapshot it uploads for
  another server (it may land in the bucket a mirrored server reads), and
  every five minutes for snapshots something else published.
  The time the SQL card gives for the copy is the mirrored snapshot's, so it
  can be a few minutes behind the bucket.
- **What it costs.** Disk for what it downloads, in Parquet. A table file
  whose bytes match one in the snapshot it already has is linked from there,
  so a new snapshot mostly costs the tables that changed. Every table file
  and change file is checked against
  the checksum the snapshot records for it before it is used, including the
  ones already on disk.
- **When the disk is short.** Nothing is downloaded unless it fits with 1 GiB
  left free. The daemon log says so, under `copy mirror`, with how much the
  snapshot needs and how much is free, and SQL keeps answering from the
  snapshot the mirror already has.
- **Until the first snapshot is there**, SQL answers that the local copy is
  not ready yet. On the Overview the SQL card appears without a reload once
  it arrives, at one of the page's own refreshes (within a few minutes).
- **Where to look.** The **Snapshots** page says, above the list: which
  snapshot SQL is reading and when the bucket was last checked; that the
  bucket has a newer one not brought yet; that one is being brought and how
  much it has to download; that the bucket holds no complete snapshot yet;
  and, in red, why the last attempt failed (no room, with the sizes, or a
  bucket that cannot be read). It says so even when the list itself cannot
  be read. The daemon log says the same under `copy mirror`.
- **Turning it off for one server.** For a server in the list that has an S3
  location and no folder, and should keep nothing on this machine, save
  `no_sql_mirror` in its snapshot settings:

  ```bash
  curl -X PUT -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
    -d '{"no_sql_mirror": true}' \
    http://localhost:8090/api/backup-settings/servers/<server id>
  ```

  No new download starts for that server (one already under way finishes),
  its mirror is removed from disk at the start of the daemon's next round,
  five minutes later at most once the current one ends, and SQL is not
  available on it: the Snapshots page and the refusal both say that it is
  turned off, and how to turn it back on. `false` turns it back on, and the
  newest snapshot is downloaded again at the next round. The setting is kept through every
  other save, and does nothing while the server keeps a local folder. The
  server the daemon was started with on its command line is not in the saved
  settings, so it has no such switch: give it a local folder
  (`--baseline-dir`) to stop the downloads.

A server that keeps a local snapshot folder has no mirror: that folder is
what SQL reads. When `watch` starts and gives a server saved with an S3
location and no folder its default folder, it moves the complete snapshots
of that server's mirror into the new folder, so SQL keeps reading what it
read before; the daemon log names each server and what was moved. The change history (the `events` view) is not mirrored: on
a server whose change log is only in S3, statements over the tables work and
`events` is not offered.

#### Tables of another server in the same statement

A statement on this page reads the server picked in the sidebar. It can also
read a table of another server of this DBTrail, named with three parts:
`<server>.<schema>.<table>`, where `<server>` is that server's name or its id.

```sql
-- the selected server's orders beside the same rows on server "west"
SELECT e.id, e.status, w.status AS west_status
FROM shop.orders e JOIN west.shop.orders w ON w.id = e.id;

-- one result over both, each row saying which server it came from
SELECT 'east' AS server, id, status FROM shop.orders
UNION ALL
SELECT 'west', id, status FROM west.shop.orders;
```

- **Names of one or two parts are the selected server's**, as before.
  `west.orders` is table `orders` of a schema `west` on the selected server,
  never server `west`.
- **The name compares without regard to the case of ASCII letters.** A name
  that is not a plain word, and an id that starts with a digit, go in double
  quotes: `"my server".shop.orders`, `"7f4d577430b48821".shop.orders`. A
  server named like a database DuckDB already has (`memory`, `temp`,
  `system`, `main`) is reached by its id.
- **Each server is read from its own copy, and each copy has its own age.**
  The servers are copied separately, so the answer is not one instant. Under
  the result the page says which other servers were read and how old each
  one's copy is; the JSON answer lists them in `other_servers` (`id`, `name`,
  `copy_updated_at`), and a CSV download in the `X-DBTrail-Other-Servers`
  header.
- **Another server's table is read from its last snapshot**, without its
  newest captured changes, whatever mode the selected server answers in.
- **Nothing is sent to a source database.** The statement reads the copies.
- **What another server hides stays hidden.** Its views leave out its hidden
  tables and columns, and when any server the statement can read has hidden
  rules, the statement cannot read files directly (`read_parquet` and the
  other readers), as on that server's own page.
- **A server that cannot be read refuses the statement, by name**: one whose
  copy is only on S3, one with no snapshot yet, one with archive access off,
  a table it does not have. No answer leaves a server out without saying so.
- **At most 4 other servers in one statement.** They share the statement's
  memory and time limit.
- **The change history (`events`) is the selected server's.** Another
  server's `events` is not offered here.
- **The audit record of the statement names every other server read**
  (`other_servers`, their ids), beside the selected one.

- **A first part that is no server is refused with the servers there are.**
  `north.shop.orders`, with no server `north`, answers `no server is named
  "north"` and lists the other servers.

The `sql` tool of the [MCP server](mcp-server.md) follows the same rules, with
the call's server in the place of the selected one, and so does the MySQL
port for a connection opened with the port's own password
([Tables of another server in the same statement](time-travel-sql.md#tables-of-another-server-in-the-same-statement)).
On the PostgreSQL port a statement reads one server.

The API behind it is `POST /api/sql` with `{"sql": "..."}` (JSON result, or CSV
with `?format=csv`), and `GET /api/sql` for the list of tables, the copy's age
and the limits. Both need `sql:execute`.

The same queries run from a `mysql` client over the MySQL port (3309,
served by the router): see
[Ordinary SQL on the copy](time-travel-sql.md#ordinary-sql-on-the-copy).

An earlier SQL page was removed in 0.75.0. It ran queries inside the process
that captures, and it defined the `events` view on every page load, which took
minutes on a large archive. This one runs each query in a separate process and
reads the change log only for a query that names `events`.
`BINTRAIL_CONSOLE_SQL_PANEL`, which switched the old page, is still read for
one release and warns that it no longer does anything. Remove it.

#### A group of servers that hold the same tables

When several servers hold the same tables (shards, one server per region or
per customer), a **server group** names them, and one statement reads all of
them as one:

```bash
bintrail-console server group set shards east west
bintrail-console server group list
bintrail-console server group remove shards
```

Once there is a group, the SQL page has a **Read from** choice beside Run:
the selected server, or a group. Over a group, a table is named as on one
server, `<schema>.<table>`, and holds the rows of every server of the group.
Each row has one more column in front, `dbtrail_server`, with the name of the
server it came from:

```sql
-- every shard's orders in one total
SELECT count(*), sum(total) FROM shop.orders;

-- the same, per shard
SELECT dbtrail_server, count(*), sum(total) FROM shop.orders GROUP BY ALL;
```

- **Every server of the group answers, or the statement is refused.** A
  server with no snapshot yet, one whose copy is only on S3, one with archive
  access off, one that does not have the table: the refusal names the server
  and says why. A total never leaves a server out without a word.
- **A column has to be of one kind of type in every server.** A column that
  is a number in one server and text in another is refused by name, with
  each server's type, because read together its values would become text.
  A wider type of the same kind is read as the wider one (`INT` beside
  `BIGINT`, `DECIMAL(10,2)` beside `DECIMAL(12,4)`).
- **A column that some servers do not have is `NULL` for their rows.**
- **A table that already has a column called `dbtrail_server` is not
  offered** through a group.
- **Each server is read from its own copy, as old as that copy is**: the
  answer is not one instant. The SQL page, the API and MCP read each server's
  last snapshot, as they do for one server; the ports lay each server's newest
  captured changes over its snapshot when that server is in fresh mode.
  Under the result the page lists the servers read and how old each one's
  copy is. The JSON answer has them in `servers`, with `copy_oldest_at` and
  `copy_newest_at`; a CSV download has `X-DBTrail-Group-Servers`, and
  `X-DBTrail-Copy-At` is the oldest.
- **Names keep two parts.** `<server>.<schema>.<table>` is refused over a
  group; to read one server, pick it in **Read from**.
- **The change history (`events`) is not offered over a group.** It is each
  server's own.
- **What a server hides stays hidden**, and when any server of the group has
  hidden rules the statement cannot read files directly, as on that server's
  own page.
- **Nothing is sent to a source database.**
- **A group holds 2 to 16 servers.** Every statement opens every server's
  copy, under one statement's memory and time limit. Measured with the same
  2-million-row table in every server, three totals took 0.09 s over 2
  servers and 0.42 s over 16: the time grows with the number of servers.
- **A group's name cannot be a server's name**, and a server cannot later
  take a group's name; the same goes for an application login and the
  monitor login of the MySQL port. Removing a server takes it out of its groups; a group
  left with one server is removed with it.
- **The audit record of the statement** is `sql.run` with `group` and
  `servers` (the ids of every server read).

- **`SHOW TABLES`, `SHOW ALL TABLES` and `information_schema`** list the
  tables every server of the group has, once each, with the column the group
  adds. A table some server lacks is not listed.

A group is read in five places, under the same rules: the SQL page, the API,
the MySQL port, where the username is the group's name
([A group of servers on the port](time-travel-sql.md#a-group-of-servers-on-the-port)),
the PostgreSQL port, where the database is
([A group of servers on the PostgreSQL port](postgres.md#a-group-of-servers-on-the-postgresql-port)),
and the MCP `sql` tool, with its `group` argument
([Questions about your data](mcp-server.md#questions-about-your-data-web-interface-only)).
Both ports also answer time travel over a group.

The API: `GET /api/server-groups` (`servers:read`), `PUT
/api/server-groups/{name}` with `{"members": ["east", "west"]}` and `DELETE
/api/server-groups/{name}` (`servers:write`), and `POST
/api/server-groups/{name}/sql` with `{"sql": "..."}` (`sql:execute`; JSON, or
CSV with `?format=csv`).

### Hiding tables and columns from SQL

A server can hide tables and columns from the people and tools that query its
copy. It works like a view in MySQL: the data is still there, and the copy
answers as if those tables and columns did not exist.

Set it in **Settings**, **MySQL clients**, under **Hidden from SQL on
`<server>`** for the server chosen in the sidebar, one entry per line:

| Entry | Hides |
|---|---|
| `shop.audit_log` | that table |
| `hr.*` | every table of the `hr` schema |
| `shop.customers.email` | that column |
| `shop.*.ssn` | the `ssn` column in every table of `shop` that has one |

Names are compared without case. A name with a dot, a space or a backtick goes
in backticks, as in MySQL: `` `my.db`.orders ``. The rules are saved with the
server and apply from the next statement, on connections that are already open
too (within a couple of seconds on a separate `bintrail-console router` or
`pg-router`). On the PostgreSQL port, two things a connection that was open
when a rule hiding a column was saved can still see: the rest of a result it
had already asked for and not finished reading (the rows were computed before
the rule), and the column's name in the catalog listing (`\d`), for up to 10
seconds; reading the column already fails
([docs/postgres.md](postgres.md#listing-schemas-tables-and-columns-on-the-postgresql-port)). The same rules are on the API: `GET` and `PUT /api/servers/{id}/hidden`,
with `{"tables": [...], "columns": [...]}`; empty lists remove them.

**Where the rules apply.** SQL on the copy in this page, ordinary SQL on the
MySQL port, and the `sql` tool of the AI connector. There:

- a hidden table is not listed and reads as a table that does not exist;
- when this host has the copy's newest snapshot, the settings list any rule
  that names no table or column in it (otherwise they say they could not
  check), so a typo is not mistaken for protection. A table or
  column added after that snapshot is listed too, and its changes are still
  hidden, so check the spelling before removing such a rule. A name with an
  invisible character pasted into it is refused when you save;
- a hidden column is not in `SELECT *`, and naming it fails as a column that
  does not exist would, with a note that this server hides some names;
- the `events` view drops the hidden tables' changes, removes hidden columns
  from `row_before`, `row_after` and `changed_columns`, sets `pk_values` to
  NULL on every table a column rule names (with `shop.*.ssn`, every table of
  `shop`, since the key may be the hidden column), and empties the statement text on every row,
  because one statement can mention several tables;
- statements that read the copy's files directly (`read_parquet`, a file path
  in quotes, `glob`) are refused, because the files hold everything;
- time travel on the MySQL port (`_flashback`, `_snapshot`, `_diff`) is off for
  the server.

`GET /api/status` says what the server hides under `hidden_from_sql`, so an
empty answer is never mistaken for no data.

**Where they do not apply.** Only the three places above hide. Hiding is not
deleting: the rules do not change what DBTrail stores, so:

- the index (the MySQL database DBTrail writes changes to) and the copy's
  Parquet files keep every table and column. Anyone who can read those files
  or that database sees everything, the same as anyone who can read a MySQL
  data directory. Protect them with file, bucket and database permissions;
- the downloads (the SQL dump, the snapshot archive, the views file and the
  Dashboards card's views file) include everything;
- the rest of this web interface (the change history, recovery, reconstruct,
  flashback, schema changes) and the AI connector's other tools (`query`,
  `recover`, `recover_cascade`, `reconstruct`, `list_schema_changes`) are
  not governed by these rules: they return full rows
  and column names;
- `bintrail views` and `bintrail export iceberg` do not read the rules;
- with Engine Routing on, statements the port sends to the source MySQL run
  under the forwarding account, and there MySQL's grants decide. The same
  panel lists any hidden table or column that account's grants can read,
  and what the grants cannot settle (views and routines run with their
  creator's rights, roles, and any privilege beyond reading tables). Narrow
  the account's grants to match.

The command-line server (the one `watch` starts from `--source-dsn` or
`SOURCE_DSN`) cannot hide anything: add the server from the web interface to
set rules for it.

If you return to a version before 0.116.0, it ignores the rules and hides
nothing. 0.116.0 hides as described but has no panel, no `hidden_from_sql` in
`/api/status` and no check of the forwarding account's grants. A version newer than the one that saved the rules may
add kinds of rule; an older version that finds one it cannot read refuses the
server's statements instead of serving without it.

### Environment variables

- `BINTRAIL_INDEX_DSN` — same as `--index-dsn` (shared with other commands).
- `BINTRAIL_CONSOLE_LISTEN` — same as `--listen`.
- `BINTRAIL_CONSOLE_TOKEN` — same as `--token`.
- `BINTRAIL_CONSOLE_MONITORING_TOKEN` (or `BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE`,
  a file holding it): the read-only [monitoring token](#monitoring-token). No flag.
- `BINTRAIL_CONSOLE_HISTORY_TOKEN` (or `BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE`):
  the [history token](#history-token), which reads change history and writes
  undo SQL. No flag.
- `BINTRAIL_CONSOLE_REGISTRATION_TOKEN` (or
  `BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE`): the
  [registration token](#registration-token), which adds a database inside
  the same Kubernetes cluster and starts its capture. No flag.
- `BINTRAIL_CONSOLE_BASELINE_DIR` — same as `--baseline-dir`.
- `BINTRAIL_CONSOLE_BASELINE_S3` — same as `--baseline-s3`.
- `BINTRAIL_CONSOLE_SERVERS` — same as `--servers-file`.
- `BINTRAIL_CONSOLE_AUTH` — same as `--auth-file`.
- `BINTRAIL_CONSOLE_MCP_TOKEN_FILE`: same as `--mcp-token-file`.
- `BINTRAIL_CONSOLE_TLS_CERT` / `BINTRAIL_CONSOLE_TLS_KEY` — same as `--tls-cert` / `--tls-key`.
- `BINTRAIL_CONSOLE_ALLOWED_HOSTS` — comma-separated, same as `--allowed-hosts`.
- `BINTRAIL_CONSOLE_ALLOW_SETUP` — `1`/`true`, same as `--allow-setup`.
- `BINTRAIL_CONSOLE_FAMILY` (`watch` only): `postgres` or `mysql`, the database
  family this installation is for, read only while it has no server. With
  `postgres`, "+ Add server" opens the PostgreSQL form and the web interface
  and the log name PostgreSQL. It refuses nothing: the first server added
  decides what the installation serves. The PostgreSQL installers and the
  `dbtrail-postgres` Helm chart set it.
- `BINTRAIL_CONSOLE_STARTUP_PAGE` (`watch` only): `0`/`false`/`off` turns off the
  startup-failure page. When `watch` stops on its configuration before the web
  interface opens (a malformed index DSN, missing grants, a failed preflight, a
  public bind with no password), it keeps the web interface's address for five
  minutes with one page that says why (for a preflight, which checks failed),
  answering 503 on every path so a health check reports it. Then it exits 1 and
  its supervisor starts it again, so a failure that heals with time (tables
  created by an app's migrations, grants applied later) still heals, at one
  restart every five minutes instead of a tight loop. A failure a restart fixes
  at once (the index not reachable yet) exits immediately, as before. The
  messages dbtrail writes itself (a malformed index DSN, the public-bind
  refusal) show anywhere; any other reason shows only on a loopback bind or
  with `BINTRAIL_CONSOLE_ALLOW_SETUP`, and only under an IP, `localhost` or a
  name in `BINTRAIL_CONSOLE_ALLOWED_HOSTS`; elsewhere the page points to the
  log. Under
  systemd the unit reads `active (running)` while the page is up; turn the page
  off if your alerting watches for a failed unit. Not shown over TLS.
- `BINTRAIL_CONSOLE_URL`: the address people open the web interface at, when it is not
  the listen address (a container whose port is published as another, a reverse
  proxy). Only the startup banner uses it; nothing listens or redirects
  differently. The compose file sets it, and the installer moves it with
  `DBTRAIL_PORT`. A value that is not an `http` or `https` URL with a host is
  ignored with a warning.
- `BINTRAIL_CONSOLE_SQL_PANEL`: retired. It switched the first SQL page, which
  was removed in 0.75.0. It does not control [SQL in the browser](#sql-in-the-browser),
  which is gated by the `sql:execute` permission. The variable is still read for
  one release and warns that it does nothing; a later release stops reading it.
- `BINTRAIL_CONSOLE_ARCHIVE_STAGING` (`watch` only) — local staging dir for the
  Archive-to-S3 feature, same as `--archive-staging-dir`. AWS credentials for
  the upload come from the ambient chain (`AWS_*` / `~/.aws` / role).
- `BINTRAIL_CONSOLE_BASELINE_TRIGGER` (`watch` only) — `1`/`true` enables the
  **Read database now** button (runs `mydumper` → convert → upload in-process;
  see [The Snapshots page](#the-snapshots-page)). Off by default for a bare
  `watch` invocation; the bundled compose stack sets this on by default (see
  [docker.md](docker.md) — `BASELINE_TRIGGER=0` in `.env` opts out there).
  The bare default stays off on purpose (#1677): the `bintrail-console`
  deb/rpm package does not install `mydumper`, so a default-on button would
  fail on first use, and a full backup reads every table in scope on the
  source, which is load an operator should choose. Turning it on also lets the
  backup schedule take a full backup on its own when an update cannot serve
  the server (no previous backup) or fails (a capture
  gap, a schema change), and it is what a schedule's full-backup timetable
  (`full_every`: the **Read the whole database again every** row of the schedule form, or the schedule API)
  needs: without it, saving one is refused with the reason, and one saved
  before the opt-in was turned off is shown in red and skipped at its slots
  while the updates keep running
  ([#1564](https://github.com/dbtrail/dbtrail/issues/1564)).
  When it is off, the Overview's Getting started list says so until a backup
  for that server exists anyway, taken from somewhere this daemon does not
  run, and the Snapshots page says so for a server with a source and a
  location it can list. It is turned on where the daemon is started, with this
  variable, and not in the web interface; see
  [settings that need a restart](https://www.dbtrail.com/docs/settings/backups#set-at-startup).
- `BINTRAIL_CONSOLE_BASELINE_STAGING` (`watch` only) — the working folder:
  where full reads (the mydumper dump) and `.sql` builds write their temporary
  files. Snapshots are not built there: every snapshot is written into its
  server's local folder.
  It is set with this variable or with `console-baseline-staging` in the
  [option file](option-file.md), and read once at startup: restart DBTrail
  after a change. The web interface has had no row for it since 0.89.0. A
  folder saved there by 0.85 to 0.88 is still in the servers file and wins
  over both: `dbtrail config check` names a `console-baseline-staging` line
  that loses to it, and `PUT /api/backup-settings/daemon/staging_dir` with
  `{"use_startup":true}` removes the saved folder (restart DBTrail after
  that).
  With nothing set it is `baseline-staging` in the folder that holds the
  servers file, beside DBTrail's own data; it stays under the system temp
  folder when that data is on network storage or in memory, or the folder
  cannot be written, and the startup log then says so, with a warning when that
  folder is memory. Sizing, and the full rule,
  are in [capacity.md](./capacity.md).
- `BINTRAIL_CONSOLE_BASELINE_LOCK_MODE` (`watch` only) — empty (default:
  automatic), `ftwrl`, `lock-all`, `safe-no-lock` or `no-lock`. Selects how
  mydumper synchronizes its worker threads onto one instant for console
  snapshots. **Automatic** picks per snapshot: `lock-all` for an Amazon RDS or
  Aurora host name (`*.rds.amazonaws.com`, RDS Proxy included), `ftwrl`
  elsewhere, and one retry with `lock-all` when `ftwrl` is refused (the global
  lock denied, or `RELOAD`/`BACKUP_ADMIN` missing); the snapshot records the
  mode it used. Setting the variable overrides that for every server, with no
  retry. `ftwrl` is point-consistent and needs `RELOAD`/`FLUSH_TABLES` (plus
  `BACKUP_ADMIN` on MySQL/Percona 8.0+). `lock-all` is also point-consistent
  and needs only `LOCK TABLES`; it is what works on RDS/Aurora, where
  `BACKUP_ADMIN` cannot be granted and `ftwrl` therefore cannot run. `safe-no-lock` needs no
  elevated privilege but aborts rather than write a torn snapshot; `no-lock`
  accepts one. A baseline is the seed state
  `reconstruct` merges deltas onto, which is why the weaker modes must be named
  explicitly. An unrecognized value disables baseline DUMPS only — capture and
  the periodic refresh keep running.
- `BINTRAIL_CONSOLE_NOTIFY_WEBHOOK` (`watch` only) — same as
  `--notify-webhook`: URL for JSON notifications on stopped capture, lost
  continuity, verify problems, unhealthy rotation, and stale baselines (in
  Docker Compose, `NOTIFY_WEBHOOK` in `.env`; see
  [Alerts](https://www.dbtrail.com/docs/monitoring/alerts/#webhook)).
- `BINTRAIL_CONSOLE_VERIFY_INTERVAL` (`watch` only) — same as
  `--verify-interval`: enables scheduled verification on that cadence
  (e.g. `24h`, `7d`; see
  [Checks, on the Snapshots page](#the-snapshots-page)).
- `BINTRAIL_CONSOLE_VERIFY_TABLES` (`watch` only) — same as `--verify-tables`.
- `BINTRAIL_CONSOLE_VERIFY_TRIGGER` (`watch` only) — `1`/`true` enables the
  **Checks** section of Snapshots (runs `bintrail verify` in-process;
  see [Checks, on the Snapshots page](#the-snapshots-page)).
  Off by default for a bare `watch` invocation; the bundled compose stack sets
  this on by default (see [docker.md](docker.md) — `VERIFY_TRIGGER=0` in
  `.env` opts out there).
- `BINTRAIL_CONSOLE_SQL_PORT_MAX_ROWS` (`router`): same as `router
  --sql-port-max-rows`: the most rows one statement returns on the
  MySQL port (default `10000`) where the copy answers alone. A result
  with more is refused with error 1104, not cut. Under Engine Routing a
  result past the copy's memory is sent from a temporary file of up to
  2 GB instead, with no row cap; this cap then only keeps a statement
  whose plan estimates more rows on MySQL when there is no room for that
  file ([details](time-travel-sql.md)). This page's SQL
  card shows 1,000 rows whatever it is. A result is also refused past
  64 MB where no file is used, and a result held in memory is
  held in the router while it is sent: at most 256 MB of results over all
  the port's connections, past which a statement is refused with error
  1203 until an answer has been written to its client (one that reads
  nothing of it for 60 seconds is disconnected). On the compose stack the value goes in `.env` as
  `SQL_PORT_MAX_ROWS`. Given to `watch` as a flag, it no longer applies and
  `watch` says so at startup.
- `BINTRAIL_CONSOLE_SQL_MAX_IN_FLIGHT` (`watch` only): same as
  `--sql-max-in-flight`: how many SQL-on-the-copy statements run at once on
  the SQL card (default `2`; below `1` refuses
  to start). Each one is its own process with 2 threads and up to
  `--sql-memory` (2 GB by default), on
  the host that captures; on the compose stack the
  workers share the `watch` container, which sets no limit, and the value goes
  in `.env` as `SQL_MAX_IN_FLIGHT`. The default is
  right for a 4-core host: measured there, two heavy statements kept capture
  current (#2026). The daemon warns at startup when the statements could take
  more threads than the host has cores. It does not apply to the MySQL port:
  the router works out its own number from its cores and memory.
- `BINTRAIL_CONSOLE_SQL_MEMORY` (`watch` and `serve`) — same as
  `--sql-memory`: the memory each SQL-on-the-copy statement may use, e.g.
  `4GB` (default 2GB; under 512MB, or not a size, refuses to start). The
  changes a statement's tables may hold unmerged grow with it: 384 MB at 2GB,
  768 MB at 4GB. In `.env` as `SQL_MEMORY` (leave it empty to set the memory
  in the web interface). `watch` warns at startup when this
  times `--sql-max-in-flight` is more than the host's memory. Set this way it
  wins over the value saved in Settings, MySQL clients (which then shows it
  read-only); unset, the saved value applies, else 2GB. The same setting is
  `GET`/`PUT /api/sql-settings` (`{"memory":"4GB"}`, `""` for the default;
  `settings:read` / `settings:write`).
- `BINTRAIL_ROUTER_LISTEN` (`router` only): same as `router --listen`
  (default `127.0.0.1:3309`): the address of the MySQL port. The router is
  the only process that serves it. See [The router](time-travel-sql.md#the-router-the-process-that-serves-the-port).
- `BINTRAIL_ROUTER_METRICS_ADDR` (`router` only): same as `router
  --metrics-addr`: where the router serves its Prometheus metrics and its
  `/status` document. Its own
  address: `BINTRAIL_METRICS_ADDR` is the capture process's, and two processes
  cannot serve one address. The compose stack sets `:9091` and the packages
  `127.0.0.1:9091`.
- `BINTRAIL_ROUTER_STATUS_TOKEN` or `BINTRAIL_ROUTER_STATUS_TOKEN_FILE`
  (`router` only): the token its `/status` asks for, as
  `Authorization: Bearer <token>`. Without one, `/status` is served on an
  address of the router's own machine only (`127.0.0.1`, `::1`, `localhost`):
  on any other address it answers 403 and the router says why at start. With
  one, any address. `/metrics` and `/readyz` ask for none. Read from the
  environment or a file, never from a flag, which other users can read in the
  process list. A file that cannot be read, or holds nothing, makes `/status`
  refuse every request. The compose stack gives it the file `index-init`
  makes in the volume `bintrail-router-token`, the pg-router's; the packages
  serve the status on `127.0.0.1:9091` and need none.
- `BINTRAIL_ROUTER_DRAIN_TIMEOUT` (`router` only): same as `router
  --drain-timeout` (default `30s`): when the router is stopped, how long the
  statements still running have to finish before they are answered with
  error 1053. Its `--metrics-addr` also answers `/readyz`. See
  [Stopping the router](time-travel-sql.md#stopping-the-router-the-drain-and-readyz).
- `BINTRAIL_ROUTER_TLS_CERT` and `BINTRAIL_ROUTER_TLS_KEY` (`router` only):
  same as `router --tls-cert` and `--tls-key`: a certificate and its key (PEM
  files) the MySQL port offers to clients that ask for TLS, so they can
  verify it. Both or neither; a pair that cannot be used stops the router
  at startup. Unset, the port offers TLS with a certificate made up at start,
  which no client can verify. See
  [TLS on the port](time-travel-sql.md#tls-on-the-port).
- `BINTRAIL_CONSOLE_ROUTER_URL` (`watch` only): same as `--router-url`: the
  address the router serves its metrics on (e.g. `http://127.0.0.1:9091`).
  Given it, the MySQL clients page shows the router's numbers for the server
  picked in the sidebar: who answered, the age of the copy it reads, its
  workers. This process asks the router (`GET /status`, at most two seconds);
  the router never asks this one. A router that does not answer is said as
  that, with the reason, never as a router that answered nothing. A value
  that is not an `http://` or `https://` address, or that carries a user or
  password, is warned about at startup and said on that panel in place of
  the numbers; it never stops this process from starting. Compose default `http://router:9091`
  (`ROUTER_URL`); the packages set `http://127.0.0.1:9091`. `GET /api/router` (`settings:read`) is what the page reads.

  **Several routers.** When more than one router serves the port, give all of
  them, separated by commas (`http://10.0.0.5:9091,http://10.0.0.6:9091`), or
  one address that starts with `dns+` (`dns+http://dbtrail-port-routers:9091`).
  A `dns+` name is looked up at every read and every address it resolves to is
  asked: a Kubernetes headless Service resolves to one address per pod, so pods
  that come and go are followed with no restart. `dns+` works over `http://`
  only, since each router is then asked by its IP, which a certificate does not
  name. All routers are asked at once, in the same two seconds. The page adds
  up the numbers of those that answered and lists every router with its state:
  **Ready**, **Not ready** (with the reasons its `/readyz` gives),
  **Answering** (it gave its numbers and is too old to say whether it is
  ready) or **No answer** (with why: not reachable, no answer within two
  seconds, a token refused, or an answer that is not a router's). A router
  that does not answer never breaks the page, and is never counted as a
  router with zero statements. The same address given twice is asked once,
  and a router reached at two addresses (a pod's IPv4 and IPv6, `127.0.0.1`
  and `localhost`) is listed and counted once: each router names its process
  in its `/status` (`instance`, random, made when it starts). A router older
  than that is told apart by its address only. A router whose readiness is
  not known says why (no `/readyz`, another HTTP status, no answer in time),
  and a PostgreSQL router whose counts cannot be read is said so, never
  counted as zero.
  At most 64 routers are asked. Counts and times of work add up; the worst
  lag and the oldest snapshot are shown, never a smaller one; settings are
  the first router's, and a setting or a server's mode that another router
  says otherwise is named on the page. With one address and no `dns+`,
  nothing changes: the page shows that router as before.
- `BINTRAIL_CONSOLE_ROUTER_TOKEN` or `BINTRAIL_CONSOLE_ROUTER_TOKEN_FILE`
  (`watch` only): the token sent to every MySQL router's `/status`, the same
  as its `BINTRAIL_ROUTER_STATUS_TOKEN`. Needed when the router's metrics
  address is not one of its own machine. The compose stack sets the file.
- `BINTRAIL_CONSOLE_PG_ROUTER_URL` (`watch` only): same as `--pg-router-url`:
  where the PostgreSQL router serves its status (its `--status-addr`), for the
  mode each PostgreSQL server is answered in. It takes a list or a `dns+`
  address like `BINTRAIL_CONSOLE_ROUTER_URL`; the page then lists each
  PostgreSQL router, its state and what it finished.
- `BINTRAIL_CONSOLE_PG_ROUTER_TOKEN` or `BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE`
  (`watch` only): the token sent to the PostgreSQL router's `/status`, the same
  as its `BINTRAIL_PG_ROUTER_STATUS_TOKEN`. Needed when the router's status
  address is not one of its own machine. The compose stack sets the file.
- `BINTRAIL_PG_ROUTER_STATUS_TOKEN` or `BINTRAIL_PG_ROUTER_STATUS_TOKEN_FILE`
  (`pg-router` only): the token its `/status` asks for, as
  `Authorization: Bearer <token>`. Without one, `/status` is served on an
  address of the router's own machine only (`127.0.0.1`, `::1`, `localhost`):
  on any other address it answers 403 and the router says why at start. With
  one, any address. `/metrics` and `/readyz` ask for none. Read from the
  environment or a file, never from a flag, which other users can read in the
  process list. A file that cannot be read, or holds nothing, makes `/status`
  refuse every request. The compose stack makes a random one on first start
  (`index-init`, in its own volume `bintrail-router-token`) and gives it to
  both sides, and to the MySQL router; the packages and the Helm chart serve the status on
  `127.0.0.1:9092` and need none.
- `BINTRAIL_CONSOLE_FLASHBACK_LISTEN` (`watch` only): same as `--flashback-listen`.
  It no longer opens a port: the MySQL port is served by the router. If it is
  still set, it does one thing, once: a port with no saved setting yet is
  saved as on, so an installation that used it keeps its port. `watch` prints
  a warning at startup that asks you to remove it. See
  [Upgrading](time-travel-sql.md#upgrading-from-a-version-with-the-port-inside-watch).
- `BINTRAIL_CONSOLE_ROUTE_MAX_COPY_AGE` (`watch` only): same as
  `--route-max-copy-age`. It no longer turns Engine Routing on and only prints
  a warning at startup. Engine Routing is a saved setting, on from the moment
  the port is first turned on, and it sets no maximum copy age any more (a
  server can have a lag limit of its own, `max_behind_source_seconds`). See
  [time-travel-sql.md](time-travel-sql.md#engine-routing-mysql-answers-the-copy-takes-the-heavy-reads).
- `BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD`, `BINTRAIL_CONSOLE_ROUTE_SCAN_ROWS`
  and `BINTRAIL_CONSOLE_ROUTE_READ_ONLY` (`router`): the router's
  `--route-cost-threshold` (default 10000), `--route-scan-rows` (default
  100000) and `--route-read-only` (on by default; `0` forwards writes). With
  read-only on, a statement
  that is not a read is refused with an error that names the flag and is
  never sent to the source. The same flags given to `watch` no longer apply,
  and `watch` says so at startup. `bintrail_read_routing_decisions_total`
  under the router's `--metrics-addr` carries the routing counts by reason.

There is deliberately **no** environment variable for the password itself —
env vars leak through `docker inspect`, `ps e`, and `/proc`; the password is
set interactively or via `--password-stdin`, never inlined.

Precedence is the usual CLI flag > environment variable > default. The
`BINTRAIL_CONSOLE_*` variables apply equally to `bintrail-console watch` (where
the matching flags are `--console-listen`, `--console-token`, `--baseline-dir`,
`--baseline-s3`, `--console-servers-file`, `--console-auth-file`,
`--console-mcp-token-file`, `--console-tls-cert`, `--console-tls-key`,
`--console-allowed-hosts`, `--console-allow-setup`).

## Password login

**Username + password is the primary way in.** On a fresh loopback install
with no credential, the first browser visit shows a **"create your password"**
screen; you set it once and you're signed in. Every later visit is a normal
sign-in. (Prefer the terminal, or setting it up before first launch? Run
`bintrail-console user set-password`.)

```console
$ bintrail-console user set-password
New password: ********
Retype to confirm: ********
Web interface password set for user "admin" (~/.config/bintrail/console-auth.yaml).
A running server accepts it on the next login; no restart needed.
```

- **First-run setup is loopback-only.** The unauthenticated `POST
  /api/auth/setup` endpoint (which the "create your password" screen calls)
  is enabled only on a loopback bind — where reaching it already implies local
  access — and **self-disables the instant a password exists**. It is also
  enabled by `--allow-setup` (`BINTRAIL_CONSOLE_ALLOW_SETUP`), the assertion
  the Docker stack makes because it binds `0.0.0.0` inside the container but
  publishes the port on the host's loopback only. A non-loopback bind with no
  credential and no `--allow-setup` is refused — set the password from the
  shell first.
- The credential lives in a 0600 YAML file (`version`, `username`, a
  bcrypt-cost-12 `password_bcrypt`, `updated_at`) — same envelope and atomic
  write as the server registry. One user; multi-user/RBAC/SSO is DBTrail.
- A successful login (or first-run setup) mints an **in-memory session token**
  (24 h absolute, 8 h idle, max 16 concurrent) the SPA uses as its Bearer
  credential. Sessions die on logout, on password change (which revokes all
  of them), and on process restart — nothing session-shaped touches disk.
- The login response also sets the session token as an **HttpOnly
  `bintrail_session` cookie** (`Secure; SameSite=Lax; Path=/`, `Max-Age`
  matching the session's absolute expiry; its name carries the port the
  browser opened, `bintrail_session_8090`, so two web interfaces on one
  machine each keep their own login), so opening a link to the web interface in a new
  tab or window is already signed in — same store, same expiry, same
  revocation as the Bearer path; the cookie holds nothing new. Logout revokes
  the session server-side *and* expires the cookie, killing every tab at once.
  The `Secure` flag is safe on the local first-run flow (browsers treat
  loopback as a secure context); **operators terminating TLS at a reverse
  proxy** should serve the web interface over `https://` end-to-end from the
  browser's point of view, or the browser will drop the cookie and each tab
  falls back to its own login (the Bearer flow keeps working either way).
- **An opt-in static token** for automation: set `--token` /
  `BINTRAIL_CONSOLE_TOKEN` explicitly and scripts/curl/CI can call the API with
  it. It is never generated for you, and it is not the human path — when a
  token *is* set, the browser never sees the setup screen (the token is the
  credential).
- Login, setup, and password-change are throttled (per-IP 5 failures/min and
  20/15 min, 30/min globally, `Retry-After` on 429) and bcrypt-verified in
  constant time with no username enumeration. Loopback peers are exempt from
  the **global** window only — the deliberate no-self-DoS guarantee for the
  on-host operator; the per-IP windows still apply. There is no lockout — locking
  the single user out would hand an attacker a denial-of-service against the
  operator.
- **Rotate or reset:** from the UI (⌘K → "Change password…", revokes
  every other session immediately) or re-run `user set-password` (overwrites;
  applies on the next login, live sessions ride out their TTL). **Forgot the
  password?** Shell access is the recovery path — re-run `user set-password`.
  `user remove` deletes the file (a loopback install then returns to first-run
  setup; a non-loopback one refuses its next restart until a credential is set
  again). `user status` shows what is configured without printing secrets.
- Off-loopback password logins over plain HTTP are warned about at startup:
  use `--tls-cert`/`--tls-key` or terminate TLS at a reverse proxy (with
  `--allowed-hosts`).

### Monitoring token

A program that only watches capture (a dashboard, an alerting script, a
Kubernetes operator plugin) does not need the access token, which can do
everything. Give it a monitoring token instead: it reads what the
`servers:read` and `status:read` permissions read, such as the server list
and each server's capture state, and cannot change anything.

```console
$ export BINTRAIL_CONSOLE_MONITORING_TOKEN="$(openssl rand -hex 32)"
$ bintrail-console watch ...   # or serve

# from the monitoring program
$ curl -s -H "Authorization: Bearer $BINTRAIL_CONSOLE_MONITORING_TOKEN" \
    http://127.0.0.1:8090/api/servers
$ curl -s -H "Authorization: Bearer $BINTRAIL_CONSOLE_MONITORING_TOKEN" \
    http://127.0.0.1:8090/api/servers/<id>/monitor
```

- Set it with `BINTRAIL_CONSOLE_MONITORING_TOKEN`, or with
  `BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE` naming a file that holds it (a
  Kubernetes Secret mounted as a file). There is no flag, so the value never
  shows in the process list. Spaces and a trailing newline around the value
  are ignored. The value itself is printable ASCII with no spaces: a value
  with a space inside it (`Bearer abc` pasted whole), a byte-order mark or a
  control character is not a token, nor is a file of more than one line.
- It is read once, at start. Changing it (rotating the Secret, editing the
  file) takes effect at the next restart, and until then the old value keeps
  working.
- The server list it reads says in `sql_port_on` whether the port for SQL
  clients is set to on (`true` or `false`; left out when DBTrail cannot
  tell), so a program that shows a connection line knows when it would be
  refused. It is the setting, not whether the port answers, and nothing else
  about the port is in that answer: its address and state stay behind
  `settings:read`.
- It holds two permissions, `servers:read` and `status:read`, and only for
  `GET` requests under `/api/`. Any other method gets `403`, and so does a
  route outside those permissions (events, SQL, snapshot downloads,
  settings, the managed MCP token). A path that is no `/api/` route (a typo
  such as `/api/server`) gets `404`. `GET /api/capabilities` reports
  `auth_kind: "monitoring"` and those two permissions.
- `servers:read` covers more than the two routes above: the server
  registry, snapshot and copy-job listings, verification results and the
  like. Two routes inside it are refused to this token with `403`:
  `GET /api/servers/{id}/verify/explain`, which returns row values, and
  `GET /api/servers/{id}/baseline/estimate`, which queries the source
  database's catalog on every call, so a dashboard polling it would load
  production.
- It is accepted only as an `Authorization: Bearer` header. A cookie carrying
  it, `/mcp`, and the MySQL and PostgreSQL ports all refuse it.
- It is not a way to administer the web interface: it does not count as a
  credential for a non-loopback bind and does not close first-run setup.
- When the monitoring token equals the access token (`--token` /
  `BINTRAIL_CONSOLE_TOKEN`), the managed MCP token or the token for commands
  on this machine, the web interface does
  not start, and under `watch` that means capture does not start either.
  That value would get more than read access (full access, or the MCP
  tools' row data), and a program meant to be read-only would hold it.
- A value that cannot be used (a file that cannot be read, an empty file,
  both variables set, a character a token cannot have) is an error in the
  log at startup, naming where the value came from, and the monitoring token
  stays off; the rest of DBTrail,
  capture included, starts as usual. `GET /api/capabilities` keeps saying so
  to a full-access session after the log has scrolled away:
  `auth.monitoring_token` is `"on"`, `"off"` (none set) or
  `"invalid: <reason>"`, and while it is off a request refused with a Bearer
  token that matches nothing logs an error naming the reason (a browser tab
  whose session expired sends one too), at most once
  a minute. A scoped session, the monitoring token included, is
  not told.
- The web interface compares SHA-256 digests of it and never writes it to
  disk. Audit records name its requests `monitoring-token`.

### History token

A program that shows one database's change history and writes the SQL that
undoes a change (an operator's plugin, for example) does not need the access
token either. Give it a history token. Unlike the monitoring token, this one
reads row data: the before and after values of every captured change, for
every server the web interface has registered.

```console
$ export BINTRAIL_CONSOLE_HISTORY_TOKEN="$(openssl rand -hex 32)"
$ bintrail-console watch ...   # or serve

# from the program: find the server's id, then read its history
$ curl -s -H "Authorization: Bearer $BINTRAIL_CONSOLE_HISTORY_TOKEN" \
    http://127.0.0.1:8090/api/servers
$ curl -s -H "Authorization: Bearer $BINTRAIL_CONSOLE_HISTORY_TOKEN" \
    -H "X-Bintrail-Server: <id>" \
    "http://127.0.0.1:8090/api/events?schema=shop&table=orders&limit=50"
```

- It reaches these routes and no others: `GET /api/servers`,
  `GET /api/events`, `GET /api/events/head`, `GET /api/schema-changes`,
  `GET /api/schemas`, `GET /api/coverage` and `POST /api/recover`, which
  returns SQL and never runs it. Every other request gets `403`, including
  `POST /api/recover-cascade`, `/api/sql`, any other method on these paths,
  and a path spelled with an encoded slash.
  `GET /api/servers` answers it with a short view of each server (see
  [Registration token](#registration-token)), without the index, storage,
  TLS or account settings.
- The server is chosen per request with the `X-Bintrail-Server` header.
  Without the header the request reads the default server. The token itself
  is not tied to one server: the program that holds it is responsible for
  sending the id of the database it shows, on every request.
- Set it with `BINTRAIL_CONSOLE_HISTORY_TOKEN`, or with
  `BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE` naming a file that holds it. There is
  no flag. It is read once, at start. The same value rules as the monitoring
  token apply.
- When it equals the access token, the managed MCP token or the token for
  commands on this machine, the web interface does not start, and under
  `watch` that means capture does not start either: that value would get
  more than history access.
- When it equals the monitoring token, or cannot be used (a file that cannot
  be read, an empty file, a character a token cannot have), the startup log
  has an error, the history token stays off and everything else starts,
  capture included. A request carrying a value equal to the monitoring token
  is answered as the monitoring token. `GET /api/capabilities` reports
  `auth.history_token` (`"on"`, `"off"` or `"invalid: <reason>"`) to a
  full-access session.
- The Kubernetes charts turn the token off by writing a file of the same name
  ending in `.off` instead of the file `BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE`
  names (see [Kubernetes](kubernetes.md)). When the file is missing and that
  `.off` file is beside it, the token is off: an empty `.off` file logs
  nothing and reports `"off"`, and one holding a code the charts write is
  reported as `"invalid: <reason>"`. Its contents are never shown: a token
  file renamed by hand to `.off` turns the token off with a reason that names
  the file only. A missing file with no `.off` beside it is still an error.
- It is accepted only as an `Authorization: Bearer` header. A cookie carrying
  it, `/mcp`, and the MySQL and PostgreSQL ports all refuse it. It does not
  count as a credential for a non-loopback bind and does not close first-run
  setup.
- Audit records name its requests `history-token`, including the
  `query.run` and `recover.generate` records of the routes it reads.

### Registration token

A program that adds a database running in the same Kubernetes cluster,
starts its capture and lets the ports forward with the capture account (an
operator's plugin, for example) can use a registration token instead of the
access token. It reads no row data.

```console
$ export BINTRAIL_CONSOLE_REGISTRATION_TOKEN="$(openssl rand -hex 32)"
$ bintrail-console watch ...

# from the program: add the database, then start its capture
$ curl -s -H "Authorization: Bearer $BINTRAIL_CONSOLE_REGISTRATION_TOKEN" \
    -H "Content-Type: application/json" \
    -d '{"name":"shop","source_host":"shop-db.shop.svc","source_port":"3306","source_user":"dbtrail","source_password":"..."}' \
    http://127.0.0.1:8090/api/servers
$ curl -s -X POST -H "Authorization: Bearer $BINTRAIL_CONSOLE_REGISTRATION_TOKEN" \
    http://127.0.0.1:8090/api/servers/<id>/monitor/start
```

- It reaches these routes and no others: `GET /api/servers`,
  `POST /api/servers`, `POST /api/servers/{id}/monitor/start`,
  `POST /api/servers/{id}/source-login` and `PUT /api/servers/{id}/route`.
  Every other request gets `403`, including any other method on these paths
  (`PUT`, `PATCH` and `DELETE /api/servers/{id}`,
  `DELETE /api/servers/{id}/route`), `POST /api/servers/{id}/baseline`,
  `/api/events`, and a path spelled with an encoded slash, a doubled slash or
  a `.` or `..` segment.
- `POST /api/servers` takes these fields only: `name`, `flavor`, `schemas`,
  `no_archive`, `local_copy`, `source_host`, `source_port`, `source_user`,
  `source_password`, `source_database`, `source_slot`,
  `source_publication` and `ssl_mode`. Any other field, in any letter case,
  is refused with `400`: no `source_dsn` to paste, no index connection (its
  database is made on this DBTrail's own index server), no forwarding
  account, no S3 store, no folder, no TLS file of this machine, and no
  `source_server_id` (DBTrail picks the replication id itself, so a caller
  cannot pick one a running replica already uses). It needs `watch`; `serve`
  does not start capture and refuses it.
- A PostgreSQL source added with this token is stored with `sslmode=require`
  (there is no field for another mode): DBTrail connects to it encrypted, for
  queries and for replication, or does not record it. `require` does not check
  the server's certificate. `ssl_mode` is for MySQL and MariaDB, where
  `required` does the same. A PostgreSQL server added with a login or with the
  access token is stored as before.
- The database host name must be a Kubernetes service name:
  `<service>.<namespace>.svc`, or `<service>.<namespace>.svc.cluster.local`
  with or without a final dot. Letter case does not matter. An IP address, a
  bare name, `localhost`, another domain (`a.b.svc.example.com`), a port
  written in the host, a socket path and more than one host are refused with
  `400`, before DBTrail connects to anything. The check reads the address
  capture itself connects to. A cluster whose domain is not `cluster.local`
  uses the short form. The check is on the name, not on where it leads: a
  Service of type `ExternalName` is such a name and can still point outside
  the cluster, so who may create Services in which namespace still matters.
  `POST /api/servers/{id}/monitor/start` with this token answers `403` for a
  server whose host is not such a name, so a server added by hand with
  another address is started only by a person.
- `POST /api/servers/{id}/source-login` changes the user and password a
  database is captured with ([below](#change-the-user-a-server-is-captured-with)).
  This token gets `403` for a server whose host is not such a service name,
  and for one whose saved source does not require TLS, before DBTrail
  connects: the new password would otherwise go out in plain text. For
  MySQL and MariaDB that is `ssl_mode` set to `required`, `verify-ca` or
  `verify-identity`, so send it when the database is added; for PostgreSQL,
  `sslmode=require`, `verify-ca` or `verify-full`, which a database added
  with this token has already.
- `PUT /api/servers/{id}/route` takes from this token one body only,
  `{"capture_account": true}`: the ports may send to the source, as the
  account DBTrail captures with, what the copy does not answer
  ([Forwarding with the capture account](postgres.md#forwarding-with-the-capture-account)).
  Any other body is refused with `400` and the code `registration_fields`:
  `false`, `null`, `"true"`, an object or an array, a `user` or
  `password`, any other key, a key in another letter case, a byte order
  mark, an empty body or one that is not a single JSON object. A body over
  4096 bytes is `413` (`body_too_large`), and one that cannot be read is
  `400` (`body_unreadable`). It answers `403` for a server whose host is
  not such a service name, checked again when the answer is saved, and
  saves nothing. A server with no source gets the `400` `no_source` a
  person gets. The answer is the short view of the server below, plus
  `forwarding`, what a port does with this server's statements after the
  answer: `capture_account`, `forwarding_user` (an account of the
  server's own, used instead) or `off`, with `forwarding_note` saying why.
  It does not say that a port is listening. A MySQL or MariaDB server is
  refused with `400` and the code `registration_not_postgres`, and nothing
  is saved: the MySQL port forwards only with a forwarding user of its
  own, so the answer would change nothing there. It is checked after the
  source's address, and again when the answer is saved. On the request
  that turns the setting on, DBTrail checks the capture account, and when
  it has a warning about it the answer carries one fixed sentence in
  `capture_account_warning`; the warning itself, which names the account,
  is shown to a person who saves the setting. A repeat of the request, on
  a server where the setting is already on, is answered without that
  check, which connects to the source, and without the sentence. The
  access token and a session keep every body this route takes, on every
  kind of server, and the check on every save.
- Codes. Every refusal of `PUT` and `DELETE /api/servers/{id}/route` carries a `code`
  beside the sentence, for any caller: `boot_server` (`409`),
  `unknown_server` (`404`), `no_source` and `source_unreadable` (`400`),
  `registry_read_only` (`409`), `save_failed` (`500`), `invalid_body` (`400`),
  `body_unreadable` (`400`, with this token only), `body_too_large` (`413`), and on the
  forwarding user's path `forwarding_login_failed` (`400`, the login was
  tried and refused), `invalid_forwarding_user` (`400`) and
  `server_changed` (`409`, the server was edited while the login was
  tried). With this token the sentence of a `500` is a fixed one, and the
  error itself is in the service's log. A route outside this token's list
  is `403` with `registration_token_route`. The token's own refusals carry
  the reasons below.
- `GET /api/servers` lists, to this token and to the history token, only
  each server's `id`, `name`, `flavor`, `has_source`, `source_host`,
  `source_port`, `source_database` and `monitor_state`, plus `default_id`:
  none of the index, storage, TLS or account settings (`monitor_state` only
  under `watch`, where something captures). The answer to
  `POST /api/servers` with this token is that same short view, plus `port`
  (below). A session and the access token keep the full list.
- The first server this token adds turns the port for SQL clients on (the
  MySQL port, with Engine Routing on, or the PostgreSQL port on an
  installation that serves PostgreSQL), as the first server added with
  `dbtrail server add` or the Connect screen does, and on the same terms:
  only the first server, only when nobody turned the port on or off before,
  and a password made ahead is kept ("The first copy and the MySQL port" in
  [From the terminal](#from-the-terminal)). The answer carries
  `port`: `enabled` (the port's setting is saved as on; the router, a
  separate process, opens the port from that setting, so `enabled` does not
  say it is already listening), `turned_on` (this request saved it as on)
  and, when it was left off, `not_turned_on` with why. That reason is a
  fixed sentence when it is an error of this machine, such as a settings
  file that could not be saved, or when the port was turned off before.
  Each time this token adds a server and the port is left off, the
  service's log has one warning that says why, with the error itself, and
  the command that turns it on (`dbtrail port on`): the program holding the
  token may show that answer to nobody. Nothing else about the port, and never
  its password: the password made then is saved and shown to nobody. On the
  Helm charts, clients connect with the Secret's key `port-password`, which
  the port takes too. Elsewhere, `dbtrail port new-password` replaces it
  and prints the new one. This is the one setting of the whole installation
  the token changes: the port's own routes (`/api/flashback`) stay closed
  to it, and a person who adds a server with `POST /api/servers` still
  leaves the port as it is.
- Set it with `BINTRAIL_CONSOLE_REGISTRATION_TOKEN`, or with
  `BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE` naming a file that holds it.
  There is no flag. It is read once, at start, with the same value rules and
  the same `.off` file as the [history token](#history-token).
- When it equals the access token, the managed MCP token, the token for
  commands on this machine or the history token, the web interface does not
  start, and under `watch` neither does capture. Under the Kubernetes
  charts this does not happen: their `registration-check` step at pod start
  turns the token off instead, with the name of the key it matched. When it
  equals the
  monitoring token, or cannot be used, the startup log has an error, the
  registration token stays off and everything else starts, capture included.
  `GET /api/capabilities` reports `auth.registration_token` (`"on"`, `"off"`
  or `"invalid: <reason>"`) to a full-access session.
- It is accepted only as an `Authorization: Bearer` header. A cookie carrying
  it, `/mcp`, and the MySQL and PostgreSQL ports all refuse it. It does not
  count as a credential for a non-loopback bind and does not close first-run
  setup.
- Its refusals are audit records (`authz.denied`) by `registration-token`:
  a route outside its list, and a start, a change of login or a change of
  forwarding refused because the source address breaks its rules or the
  source does not require TLS. Each refusal by its own rules (a field or body
  outside the list, no source, no capture under `serve`, a source address or
  its TLS refused) of `POST /api/servers`, of a start, of a change of login
  or of a change of forwarding is also a warning in the log with a fixed
  reason (`registration_fields`, `registration_no_source`,
  `registration_needs_watch`, `registration_source_refused`,
  `registration_source_tls`, `registration_not_postgres`), the server's
  name or id and the caller's
  address, never the host or a password. On `PUT /api/servers/{id}/route`
  every refusal of a request with this token is such a warning, with the
  code above as its reason. A server added, a capture started, a login
  changed or forwarding with the capture account allowed with it is a line in
  the log naming `registration-token` and the server (and, for the last one,
  the caller's address); it is not an audit record.

### External login providers

Embedding distributions, builds that construct their own binary from the
importable `consoleapp` package (`cmd/bintrail-console` is a thin `main()`
over `consoleapp.Main`), may install an external login flow (e.g. OIDC
single sign-on) through the `ext.ConsoleAuth` seam: call `ext.SetConsoleAuth`
once from `main()` before `consoleapp.Main`, like `ext.SetAuditSink`. When a
provider is installed, the sign-in screen adds a **"Continue with \<name\>"**
button, and a successful external login mints the same in-memory session a
password login does (same lifetime, logout, and revocation). An installed
provider also counts as a valid sole credential for a non-loopback bind —
first-run browser setup stays loopback-gated regardless. The standalone
`bintrail-console` binary has no provider installed: the button never
appears, and the provider routes (`/api/auth/ext/*`) simply require a normal
credential like any other `/api` path.

### Extension views

Embedding distributions (builds that construct their own binary from the
importable `consoleapp` package) may add one additional view to the web interface
through the `ext.ConsoleView` seam: call `ext.SetConsoleView` once from
`main()` before `consoleapp.Main`, like `ext.SetConsoleAuth`. An installed view
contributes a nav item, a frontend module, and its own authenticated data API;
the web interface reveals the nav item, routes to it, and loads the module in the same
page (same origin, not an iframe).

The view's static assets are served **unauthenticated** at `/ext/<id>/` (the
code always ships, like the web interface's own `app.js`), while its data routes at
`/api/ext/<id>/` require the same bearer credential as every other `/api` path
and are **refused while an access-control profile is active** (the daemon can't
guarantee a third-party handler honors table-deny / column-redaction rules, so
it withholds the whole surface under a profile). Each data route reads the index
of the server currently selected in the switcher, with the operator's profile
applied.

The module must export `render(mount, ctx)`. `ctx` is built in one place
(`extContract` in `app.js`) and is the same for both extension surfaces:

| key | what it is |
|---|---|
| `apiBase` | the extension's own data-route prefix (`/api/ext/<id>/`) |
| `api` | the web interface's authenticated fetch: bearer token and `X-Bintrail-Server` already applied. An HTTP error throws an `Error` carrying `.status`; a malformed body throws one **without** it, an aborted request rejects with `AbortError`, and a 204 resolves to `null`. Branch on `.status` defensively. |
| `ui.dateField(label, name, size, placeholder, required)` | the web interface's own date field: a text input plus the calendar/clock popover, returning the same `.field` wrapper the web interface's forms use |

`ui` exists so an extension does not reimplement a widget the web interface already
has — two copies drift, and the operator ends up looking at two different date
pickers on one screen. It is also the boundary of what may be relied on:
`app.js` is a classic script, so an extension running same-origin *could* reach
any of its functions as a window global, but only what arrives through `ctx` is
a promise. Everything else may be renamed without notice, and because the two
sides are built in different repos and never compile together, such a rename
would surface as a widget that quietly stopped appearing rather than as an
error. An extension that wants to run against older builds should
feature-detect (`typeof ctx.ui?.dateField === "function"`) and degrade. Two
things that detection does not give you. It establishes **presence, not
shape** — a build whose builder took different arguments would still answer
`"function"` — so treat the signature above as the contract and expect it to
be versioned with the binary, not sniffed. And `render()` is called but **not
awaited**: a synchronous throw is caught and rendered as an error in the
mount, while an `async render()` that rejects escapes as an unhandled
rejection and leaves the mount blank. An extension doing async work in
`render` should catch its own failures and render them, rather than relying on
the web interface to.

The standalone `bintrail-console` binary ships **no extension views**: no nav
item appears, `/api/capabilities` advertises none, and `/ext/*` and
`/api/ext/*` are absent from the router entirely.

## Serving the web interface on a hostname

The web interface binds `127.0.0.1:8090` by default, which is the right default and
the wrong one for a team. Putting it on `console.example.com` is four things:
a DNS record, a certificate, a listener, and one header rule that is the only
part people get stuck on.

**1. DNS.** An `A` (or `AAAA`) record for the hostname pointing at the host's
public address. Nothing about DBTrail is involved.

**2. The firewall.** Open 443 to the clients that need it. Leave 8090 closed:
nothing outside the host should reach the web interface's own port.

**3. TLS.** Two shapes, and neither is more supported than the other.

*The daemon terminates TLS itself:*

```
bintrail-console serve --index-dsn '<dsn>' \
  --listen 0.0.0.0:8090 \
  --tls-cert /etc/ssl/console.crt --tls-key /etc/ssl/console.key \
  --allowed-hosts console.example.com
```

*Or a reverse proxy terminates TLS* and the web interface stays on loopback, the
usual choice when the host already runs a web server, and the one that gets you
automatic certificate renewal for free:

```nginx
server {
    listen 443 ssl;
    server_name console.example.com;

    ssl_certificate     /etc/letsencrypt/live/console.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/console.example.com/privkey.pem;

    location / {
        proxy_pass http://127.0.0.1:8090;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;

        # Backup and SQL-export downloads are written straight to the
        # response as they are built. With buffering on, nginx spools the
        # whole archive to disk before sending a byte of it. The /mcp
        # endpoint needs this line too: an AI client connecting through a
        # buffering proxy sees its stream held back and stalls or drops
        # during the handshake.
        proxy_buffering off;
    }
}
```

If a large export returns `504 Gateway Time-out`, that is nginx's
`proxy_read_timeout` (60 seconds by default) elapsing while the daemon works
before its first byte, not the daemon failing. Raise it on this `location`.
The SQL card hits the same limit sooner than it looks: a query can wait up to
30 seconds for a free slot and then run for up to 60, so set
`proxy_read_timeout 120s;` if the card is used through the proxy.

**4. The header rule, which is where the time goes.** With the vhost above the
web interface answers:

```
HTTP 403  {"error":"forbidden: host not allowed"}
```

That is the DNS-rebinding defence doing its job, not a misconfiguration. The
daemon accepts a `Host` header only if it is `localhost`, an IP literal, or a
name you listed — so `console.example.com` has to be listed:

```
--allowed-hosts console.example.com
# or: BINTRAIL_CONSOLE_ALLOWED_HOSTS=console.example.com
# on `watch`, the flag is --console-allowed-hosts
```

Why the defence exists: a browser on someone's laptop can be pointed at a
hostname that resolves to `127.0.0.1`, and without a Host check that page could
drive a web interface the attacker cannot reach directly. The allowlist costs one flag
and closes it.

There is a way to skip the flag, and it is worth knowing about mostly so you
recognise it. nginx's *default* — with no `proxy_set_header Host` line at all —
sends the upstream address as the `Host`, i.e. `127.0.0.1:8090`, which is an IP
literal and therefore always allowed. A vhost written that way works
immediately and never mentions `--allowed-hosts`. It also means every request
reaches the daemon claiming to be for `127.0.0.1`, so the real hostname is
absent from the daemon's own logs, and any future behaviour that depends on
knowing its public name has nothing to work with. Prefer passing the real
`Host` and listing it.

Two consequences worth stating:

- **`/mcp` rides the same allowlist.** Once the hostname is allowed, an
  MCP client can reach the endpoint at
  `https://console.example.com/mcp` — which removes the need for a tunnel or a
  port-forward to use it from elsewhere. It is behind the same credential as
  everything else; see [MCP endpoint](#mcp-endpoint).
- **A daemon on a non-loopback address refuses to start without a credential.** That is
  deliberate and it is checked before any of the above matters: set a password
  (or pass `--token`) first, or the process exits. See
  [Password login](#password-login).

## Security model

The binary has no Supabase/RBAC backend to lean on, so the web interface defends
itself:

- **Loopback by default + a credential required.** On a loopback bind the
  web interface prompts you to create a password on first run. No credential is ever
  auto-generated for you. Binding to a non-loopback address (`0.0.0.0`, a LAN
  IP, …) **requires** an explicit `--token` or a configured password, or
  the command refuses to start.
- **Constant-time credential checks** (`crypto/subtle` for the token;
  sessions are looked up by SHA-256 of the presented value, so raw session
  tokens never live server-side; unknown-username logins still burn a full
  bcrypt compare so timing cannot enumerate the username).
- **Bearer header first; the session cookie is the tab-bridging sibling.**
  `/api/*` accepts the credential (static token or login session) in the
  `Authorization: Bearer <token>` header, or — for browser navigation — the
  HttpOnly session cookie a login sets. A request carrying a Bearer header is
  judged on that header alone (no cookie fallback), so scripted access is
  unchanged. Cookie-authenticated **state-changing** requests (anything but
  GET/HEAD/OPTIONS) must additionally send `Content-Type: application/json`,
  which an HTML form cannot produce — combined with `SameSite=Lax`, a
  cross-site form POST cannot carry the ambient cookie to `/api/recover`.
  Login itself requires `Content-Type: application/json` too — login-CSRF
  dies the same way. The page shell loads without a token (it reads the token
  from the URL, or probes the session cookie, to bootstrap its requests).
- **No CORS headers.** Requests are same-origin only.
- **Host-header allowlist.** Requests whose `Host` is a domain name are
  rejected (only IP literals and `localhost` pass), which defeats DNS-rebinding
  attacks against the local bind.
- **Static security headers** on every response: `Referrer-Policy:
  no-referrer` (keeps the `?token=` bootstrap URL out of Referer headers),
  `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`.
- **Brute-force throttling** on the two bcrypt-verifying endpoints (login and
  change-password), counting failures per client IP plus a global window.
  Loopback socket peers are exempt from the **global** window only (per-IP
  windows still apply), so a remote attacker can never rate-limit the on-host
  operator out. The exemption keys on the real socket peer —
  `X-Forwarded-For` / `X-Real-IP` are never trusted — so it cannot be spoofed
  remotely. Consequence: behind a same-host reverse proxy the socket peer *is*
  loopback, so the global 30/min backstop does not apply and only the per-IP
  buckets throttle — and all proxied clients share that one bucket; rate-limit
  at the proxy if that matters to you.
- **Result caps.** Every query is bounded — events default 100 (max 1000),
  recover default 1000 (max 10000). Never unlimited.
- **Unauthenticated endpoints**: `/api/healthz` (liveness), `GET /api/auth`
  (does password login exist — what the login form's presence would reveal
  anyway), `POST /api/auth/login`, and — only during first-run setup —
  `POST /api/auth/setup`. Everything else needs a Bearer
  credential or the login session cookie.

## PostgreSQL sources

The web interface reads only the **index**, never the source database, so it works
identically for a PostgreSQL source captured by `bintrail-pg`: the index schema
is the same. It does adapt its **presentation** to the source family (reported
per server as `source` in [`/api/capabilities`](#api), derived from
`stream_state.flavor`):

- **Stream vocabulary.** A PostgreSQL stream shows its cursor as an **LSN** (and
  labels the source "PostgreSQL · logical replication") instead of MySQL binlog
  file / position / GTID. Slot and publication *names* are capture-side
  configuration and are not stored in the index, so the web interface does not show
  them.
- **Permanent-loss badge.** The Status page surfaces the durable loss record
  (`stream_state.gap_lost_at`) — for PostgreSQL, an invalidated/lost replication
  slot; for MySQL, an unfillable binlog gap. The index is valid only up to that
  point and capture must be re-baselined to resume. Stopping the server
  acknowledges the record: the red badge goes away and the record stays, so a
  snapshot update or a reconstruction whose window overlaps the span the loss
  may have taken changes from is still refused. That span runs from the last
  change saved before the first loss (`gap_lost_from`) to when the latest loss
  was noticed (`gap_lost_at`), so a time-travel point between those two is
  refused too; a full snapshot taken after the loss is not affected. In its place
  the DBTrail station reads `changes lost, on record` in neutral colour (not
  the green `no gaps`), and a muted box says when the changes were lost, when
  that was acknowledged, and that updates of the copy and time travel that
  start from a full read older than that moment and cross it are refused,
  while a full read taken after it (**Read database now**, on the Snapshots
  page) is not affected. The box stays after that full read, with the same
  text, for as long as the index still holds changes from the hour of the
  loss. Once rotation has dropped that hour the station reads `no gaps` again
  and the box is gone, at the same moment the Restore coverage card goes back
  to `continuity ok`: both pages apply one rule. A loss nobody acknowledged
  keeps its red badge however old it is.
- **Connection-id note.** PostgreSQL logical replication (`pgoutput`) carries
  no backend connection id, so `connection_id` is empty for PostgreSQL sources
  and no setting, in the web interface or in capture, can add it. The Events page says so for
  PostgreSQL sources rather than leaving it an unexplained gap.
- **Replication-health panel.** The Status page shows the replication slot's
  WAL-retention state (`wal_status`, retained WAL, the safe margin before
  invalidation) and the published tables that capture does not take, in red as
  `N tables NOT captured`, each with why: a table that is not at
  `REPLICA IDENTITY FULL` (or has a partition that is not) is one of them
  ([PostgreSQL source](postgres.md)).
  The web interface is still index-only: it never queries the source. Instead the
  streaming daemon (`bintrail-pg stream` / `watch`) polls the source every ~30s
  and persists a snapshot to the index (`stream_state.source_health`), which the
  web interface renders. Because a snapshot can outlive a stopped daemon, the panel
  shows **how recently it was checked** and **degrades a stale snapshot** (older
  than ~90s) to muted with a warning — a frozen "reserved" must never read as
  live-healthy. If the daemon cannot read the source at all (for example a
  standby, where the slot-retention metrics are unavailable), the panel shows
  **probe failing** with the reason rather than disappearing. For an on-demand,
  always-live check, use `bintrail-pg doctor`.

## Change the user a server is captured with

`POST /api/servers/{id}/source-login` replaces the user and password of a
saved server's source and restarts its capture with them. The address,
database, TLS, slot, publication and list of databases stay as saved. It needs
`bintrail-console watch`, and `servers:write` or the
[registration token](#registration-token).

```console
$ curl -s -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
    -d '{"user":"dbtrail","password":"..."}' \
    http://127.0.0.1:8090/api/servers/<id>/source-login
```

It first runs the checks a start runs, with the new user. When a required one
fails, nothing changes. Otherwise it saves the new login, ends the stream and
starts it again from its saved position (for PostgreSQL, on the same slot),
and waits up to about 8 seconds for it to reach the source. A server whose
capture is stopped stays stopped, with the new login saved. Unlike stopping a
server, this does not acknowledge a recorded loss of changes.

The previous login comes back in one case only: the source refuses the new one
for its user or its permissions (for MySQL and MariaDB the errors 1044, 1045
and 1227 when the capture opens its connections to the source; for PostgreSQL
28P01, 28000 and 42501, which is also what a user without `REPLICATION` gets),
and it does so inside that wait. Every other failure keeps the new login, which
passed the checks, and says what happened: the usual reason for the change is a
password that was rotated, and the previous one may no longer work. A failure
that comes after the wait is in `GET /api/servers/{id}/monitor`, and the new
login stays.

Any status other than `200` means nothing changed. A `200` says how it ended:

| Field | Meaning |
|---|---|
| `doctor` | The checks, as `monitor/start` returns them. |
| `login` | The login saved now: `new`, `old`, or `other` when somebody edited or removed the server meanwhile. |
| `capturing` | Capture runs and has opened the connection it captures with. For MySQL and MariaDB that is the replication connection, which opens after a first connection to the source and can still be refused, so the first one alone does not count. |
| `monitor` | The capture's state, as `GET /api/servers/{id}/monitor` returns it. |
| `error_code` | What went wrong, one of the words below. Absent when nothing did. |
| `error` | The same in words. A program decides on `error_code`, never on this text. Passwords in it show as `***`; when the old or new password is shorter than 8 characters, a text that contains it is replaced by a note that it was withheld, because hiding a short password would also hide ordinary words. |
| `forwarding_off` | `true` when this change stopped the PostgreSQL port from sending this server's queries to the source as the capture user (see below). |

| `error_code` | What happened | Login saved |
|---|---|---|
| `checks_failed` | A required check failed; `error` lists the failed checks. | old |
| `rolled_back` | The source refused the new login; the previous one is saved and capture was started again with it. That restart can still be under way or fail: read `capturing`, and `GET /api/servers/{id}/monitor` after it. | old |
| `rollback_failed` | The source refused the new login, and either the previous one could not be saved back (somebody edited or removed the server meanwhile, or the registry could not be written, which leaves the new one) or capture failed with it too. | old, new or other |
| `restart_failed` | Capture failed for another reason, for example the index. | new |
| `still_stopping` | The stream did not end in time; capture starts again by itself, with the new login, once it has. | new |
| `lock_waiting` | The capture waits for its lock on the index, which another run holds; it starts with the new login once it has the lock. | new |
| `not_reached_yet` | Capture had not reached the source when the wait ended. Follow it in `GET /api/servers/{id}/monitor`. | new |
| `wait_cut` | The change ran out of its time (60 seconds) while it waited. Follow it in `GET /api/servers/{id}/monitor`. | new |

After `rolled_back` or `rollback_failed` the code stays that one whatever the
restart with the previous login did; `error`, `capturing` and `monitor` say the
rest.

The checks and the restart can take longer than a client waits. The change goes
on when the client leaves after the checks passed; sending the same login again
is safe, and `monitor_state` in `GET /api/servers` shows the capture.

Refusals that change nothing carry a `code` beside the `error` text:

| Status | `code` | Why |
|---|---|---|
| `400` | none | A field other than `user` and `password`, one of them empty, or a server with no source. |
| `403` | none | A console that only reads (`bintrail-console serve`): the change needs `watch`. |
| `404` | none | No server with that id. |
| `413` | none | A body over 4 KB. |
| `400` | `source_login_unstorable` | The user or password cannot be saved as written, or a MySQL user with a colon. |
| `400` | `source_login_not_editable` | A saved source this call cannot edit safely: edit the server instead. |
| `400` | `source_login_forwarding_user` | The new user is the one the port forwards with. |
| `409` | `source_login_busy` | Another change of the same server is running: try again. |
| `409` | `source_login_edited` | The source was edited while the checks ran: read the server again. |
| `409` | `source_login_forwarding_is_capture` | The saved forwarding user is the current capture user. The port does not use such a forwarding user, and with another capture user it would start to: remove or change it first. |
| `409` | `source_login_lock_waiting` | The capture waits for its lock on the index, which another run holds: try again once it captures. |
| `409` | `source_login_boot_server` | The server given on the command line. |
| `500` | `source_login_checks_did_not_run` | The checks could not run. |
| `404` or the registry's own | `source_login_not_saved` | The login passed the checks and could not be saved: `404` when the server was removed meanwhile, otherwise the status of the registry's error, such as `409` for a registry that cannot be written or `500`. The log says why. |

With the registration token, the refusals of that token carry its own codes:
`registration_fields`, `registration_no_source`, `registration_needs_watch`,
`registration_source_refused` and `registration_source_tls`.

**What the checks do not ask.** For MySQL and MariaDB they pass when the user
sees a table in any of the databases recorded, not in each one. They do not
ask for `SHOW VIEW` or `BACKUP_ADMIN`, and a missing `RELOAD` or `PROCESS` is
at most a warning: a snapshot is what fails later. For PostgreSQL a user that
cannot read the tables is a warning, and one without `REPLICATION` passes the
checks, fails to start and is taken back (`rolled_back`) when that happens inside
the wait. Give the new user the grants of the
[Quickstart](quickstart.md) or of
[PostgreSQL sources](postgres.md#2-create-a-replication-user) first.

**Forwarding.** A separate forwarding user is not touched. For PostgreSQL, the
answer that lets the port forward as the capture user is given about one user,
so a change to another user takes it back, as editing the source does. It stays
off when the change fails and the previous login comes back: `forwarding_off`
is `true` in both cases, and you turn it on again if you still want it. With
`login` `other` it is `false`: that login is somebody else's.

## MCP endpoint

The web interface serves the same six read-only MCP tools as
[`bintrail-mcp`](mcp-server.md) — `query`, `recover`, `recover_cascade`,
`reconstruct`, `status`, `list_schema_changes` — plus `sql`, which runs one
read-only statement on the copy (the same engine as the SQL page, with smaller
limits: at most 500 rows and 1 MiB per answer; refused on a server with access
rules),
over **Streamable HTTP**, on both `bintrail-console serve` and
`bintrail-console watch`:

| URL | Target |
|---|---|
| `/mcp` | The web interface's **default server** (same selection rules as the browser UI). |
| `/mcp/{id-or-name}` | A named server from the registry (`default` = the command-line entry). Unknown → `404`. |

MCP clients cannot reliably send custom headers, so the server choice lives in
the URL path (mirroring how the [time-travel port](time-travel-sql.md) routes
by username) instead of the `X-Bintrail-Server` header.

The URL picks the connection's own server. One connection can still reach
every registered server: each tool takes an optional `server` argument, a
server name or id (or `default` for the command-line entry), that sends that
one call to another server. Leave it out and the connection's server answers,
as before. The tool descriptions list the names, and a call that names a
server gets one extra line in its answer, `Answered by server: <name>`. An
unknown name is a tool error that lists the valid ones. The access token's
permissions apply to every server alike, and the audit record names the
server the call went to. One call reaches one server; nothing fans out.

A token minted by a session without the `servers:read` permission is not
shown the server list, the same list `/api/servers` refuses it: the tool
descriptions carry no names, the unknown-name error lists no valid ones, and
an answer or a connection error echoes the name or id the call sent instead
of the server's stored name. It can still route to a server it already
knows.

Point any Streamable-HTTP-capable MCP client at it with the access token as a
Bearer credential:

```json
{
  "mcpServers": {
    "bintrail-console": {
      "type": "http",
      "url": "http://127.0.0.1:8090/mcp",
      "headers": { "Authorization": "Bearer <console token>" }
    }
  }
}
```

Rules that differ from the standalone `bintrail-mcp` server:

- **A token is required.** Password login is a browser credential and cannot
  authenticate a headless MCP client, so `/mcp` needs either the static
  `--token` / `BINTRAIL_CONSOLE_TOKEN` **or a managed MCP token generated
  from Settings → MCP Server** (#1052) — one click from an authenticated
  browser session, no flags, no restart. The managed token is persisted as a
  SHA-256 hash only (`~/.config/bintrail/console-mcp-token.yaml`, or the
  path given to `--mcp-token-file` / `BINTRAIL_CONSOLE_MCP_TOKEN_FILE`; `0600`,
  atomic write, versioned envelope with the registry's read-only-if-newer
  contract), its plaintext is shown exactly once at generation, and it is
  **scoped to `/mcp` alone** — it cannot drive the browser API (registry
  CRUD, monitor verbs, or its own rotation). New token / Delete token from
  the same page take effect on the next request, including for sibling `bintrail-console`
  processes sharing the file: every `/mcp` request re-validates the
  credential, so a rotated-away or revoked token stops authenticating
  immediately. An MCP *session* is additionally bound to the credential that
  created it — no other token can continue it, so a session opened by a
  since-rotated token is orphaned outright (its already-open stream can idle
  out but never be driven again) and is discarded after the idle timeout:
  sessions with no request for **30 minutes** are closed (clients keep a
  session alive with pings, or transparently re-initialize).
- **The page says whether a client got through.** `GET /api/mcp-token`
  reports presence and provenance only (never a value) and, since this
  release, when each token last made an `/mcp` request that reached a
  server: `last_used_at` for the managed token (the current value only, so
  a new or deleted token reads as unused) and `static_last_used_at` for the
  static one, both RFC 3339 UTC, plus `counting_since`, when this process
  started. A refused token (`401`) or an unknown `/mcp/{id-or-name}`
  (`404`) is not a use. The times are kept in memory, so after a restart
  the page says "not connected yet" from `counting_since`, never "never".
- **A managed token carries the grants of the session that minted it.** Each
  tool call requires the same permission as its `/api` counterpart — `query`
  and `list_schema_changes` need `query:execute`, `recover` needs
  `recover:execute`, `reconstruct` needs `reconstruct:execute`, `status`
  needs `status:read` — checked against the permission set recorded into the
  token file at mint time, so a session cannot mint its way past what the
  API would refuse it directly. A call the token's grants do not cover fails
  with a tool error naming the missing permission. Tokens minted by a
  full-access session (the static token, a password login — every session in
  a plain OSS install) record no cap and keep the full read surface, and
  **tokens minted before grants were recorded behave the same** (they were
  all minted by full-access sessions); rotate the token to stamp the current
  session's grants. The static `--token` / `BINTRAIL_CONSOLE_TOKEN` is
  environment-owned and always full-access.
- **`index_dsn`, `profile`, `baseline_dir` and `baseline_s3` tool parameters are
  rejected.** Connections, the baseline location and the RBAC posture are all
  managed by the daemon: an authenticated MCP client cannot point the
  daemon at an arbitrary DSN or storage prefix, nor change redaction rules.
- **`reconstruct` is gated per server**, on the same signal as the Time-travel
  tab and `/api/reconstruct`: that server needs a baseline location configured,
  with archives enabled and no access-control profile active (baseline reads
  aren't redacted). Otherwise the tool refuses with that explanation.
- **The web interface's read boundary applies.** Result caps match the API (events
  100 default / 1000 max, recover 1000 / 10000), each server's archive and
  baseline posture is honored, and `query_text` / `query_hash` are withheld
  from query results exactly as on the events API.

The host-header allowlist (`--allowed-hosts`) covers `/mcp` like every other
route.

The UI's **Settings → MCP Server** page assembles all of this for you: the
ready-to-copy `/mcp` URL for the selected server (the per-server form when
more than one server is registered), the `.mcpb` bundle download for the
running version, and the raw-config fallback above. Its **Access token** card
generates, replaces (**New token**), and deletes the managed MCP token; the plaintext is
displayed exactly once, at generation, and never stored. For the
start-to-finish walkthrough (bundle install included), see
[Connect an AI assistant](connect-ai.md). Below them comes the
**Download a DuckDB schema** card, when the server's Parquet can be
described (the `views` capability), with or without the daemon (#1573).

**Settings → MySQL clients** is the page for the MySQL port. Its panels sat
under the three MCP steps until the page was split; the old `/sql` address
lands here. It is drawn as two sections, so that one is not taken for the
other. **Read your copy from a MySQL client** holds the **Connect a SQL
client** panel: the `mysql` line to copy, the user, the password and the
port, see [Time-travel over the MySQL protocol](#time-travel-over-the-mysql-protocol-flashback-port).
**Run MySQL and DuckDB on one port** holds Engine Routing, which is optional:
its switch, a drawing of where a statement goes, who answered, and the
router's numbers. Under both, **Memory for SQL on the copy** shows the
setting as figures, for a session that can read settings.

The **Keep it current with Iceberg** panel (#1466) is not on this page: it
is on **Snapshots → Download**, folded under **Use it where it lives**. It prints the
exact `bintrail export iceberg` command for the selected server, with its
index connection and its resolved backup destination filled in, a Copy
button, and an hourly cron line. It shows when the selected server has a
backup location (its own or the daemon-wide default) and an index reached
over TCP, and the session can read settings; while a data profile is active
(a named `--profile`, even one with no rules yet, or the session's) the page
does not offer it. It reads the location from the snapshot listing that
page already loads, so when that listing fails, the panel is not drawn and
the listing's own error says why.
Nothing runs from the web interface: the export writes a new copy of your data and is kept
out of the process that captures changes. The password is shown as `***` for
you to replace, and the command carries the index host, port, database and
user and nothing else about the connection, so an index that needs TLS or a
timeout needs those added by hand. The panel also names the compose route
(`docker compose --profile iceberg-export run --rm iceberg-export`), which
runs against the **bundled stack's own** index and backups: for any other
server, point it with `INDEX_DSN` and `BASELINE_DIR` / `BASELINE_S3` in the
stack's `.env`, or run the printed command where bintrail is installed. See
[Iceberg export](iceberg-export.md) and [docker.md](docker.md).

## API

All endpoints return JSON except `GET /api/views.sql`, which serves a SQL file. `/api/*` (except `healthz`) require
`Authorization: Bearer <token>`.

| Method & path | Purpose |
|---|---|
| `GET /api/healthz` | Liveness probe (no token). |
| `GET /api/auth` | Auth mode (no token): `{"password_login": bool, "setup": bool}` — `setup` true means first-run create-password is open. |
| `POST /api/auth/login` | Exchange `{username, password}` for a session: `{token, expires_at}`. Rate-limited; requires `Content-Type: application/json`. |
| `POST /api/auth/setup` | First-run only (loopback / `--allow-setup`, self-disables once a password exists): create the password, returns a session. |
| `POST /api/auth/logout` | Revoke the presented session (static token → 204 no-op). |
| `POST /api/auth/password` | Set (first time; requires static-token auth) or rotate (`current_password` verified) the password. Revokes all sessions and returns a fresh one. |
| `GET /api/status` | Index status (same payload as `bintrail status --format json`). For a session with restricted data access, the capture-health detail names only the tables that session may read; `tables_withheld` counts the rest and the counts stay whole. |
| `GET /api/capacity` | The doctor's index disk-capacity check for the selected server: `{status, reason, retention: {known, retain, source, enabled}, measured, sample_hours, current_bytes, events_per_day, bytes_per_event, growth_bytes_per_day, projected_bytes, remaining_bytes, free_known, free_bytes, free_space_days_at_write_rate, days_until_full}`. `status` is `pass`/`warn`/`fail`/`skip` as `bintrail doctor` grades it; `reason` names the branch (`ok`, `headroom_low`, `free_under_floor`, `growth_exceeds_free`, `no_retention`, `rotation_paused`, `free_unknown`, `retention_unknown`, `not_enough_history`, `not_initialized`). `rotation_paused` is a warning: rotation is on, but the selected server's index holds history far older than the window it would keep and nobody chose a retention, so the loop deletes nothing until someone does (the [upgrade guard](./rotation-and-status.md)); `retention.drops_paused` is then `true`, `retention.oldest_history` says how far back that history goes, and `retention.retain` is the window the index would keep, not one in force. Rate and projection fields are absent while `measured` is false; `free_bytes` is meaningful only when `free_known`; `retention.known` is false on standalone `serve`. `status` and `reason` are the verdict; the two day figures are not. `free_space_days_at_write_rate` is the free space divided by the gross daily write rate: how long it lasts if rotation frees nothing, which is what the `free_under_floor` warning measures. It is not a date the disk fills, since under a retention window rotation frees space first and an index at its steady size does not grow. `days_until_full` is the same number and is present only when nothing bounds the index (no retention window, or `rotation_paused`), the cases where it is a forecast. `502` when the partition statistics cannot be read. |
| `GET /api/coverage` | Live RPO summary from the index alone: restorable delta window `[delta_from, delta_to]`, `lag_seconds`, `continuity` (`ok`, `gap_lost`, `gap_acknowledged`, `unknown`, `unavailable` or `none`), `freshness` and `checkpoint_age_seconds`. `gap_acknowledged: {at, acknowledged_at}` is present with `continuity: "gap_acknowledged"`: when changes were lost and when that was acknowledged. That verdict lasts while the index or its archives still hold a change from the moment of the loss or earlier: a loss at or after `delta_from` stays on record, including a loss after `delta_to`, and so does an older one while archived hours separated from the index by a stretch never archived, or events older than the partition that holds them, still reach back to it. Once nothing held is that old, `continuity` is `ok` again (an unknown `delta_from`, or one archives may extend further back, keeps it on record). `GET /api/status` and `bintrail status` apply the same rule to `stream.continuity.status`. `lag_growth: {grown_seconds, over_seconds, indexing}` is present when the gap between the source and the index widened by at least two minutes, and by at least a fifth of the time that passed, over coverage reads at least four minutes apart (kept per server for 15 minutes, fed by every read of this endpoint), and was still widening over the last minute or more ([#2201](https://github.com/dbtrail/dbtrail/issues/2201)). The growth is the time that passed on this machine minus how far the newest indexed change moved, so a constant offset between the two clocks cancels out. It is a trend over reads, not a verdict: a source nobody writes to widens the same gap, so the Overview shows it only when `GET /api/capture-status` calls capture `behind`, or when `indexing` is true (the newest indexed change kept moving forward, and the gap measured at the reads where it had just moved still grew by the same two-minute and one-fifth rule: capture is indexing, only slower than the source writes; a capture that keeps up with a source writing now and then has next to no gap at those reads) and `freshness` is `current` or `idle`. It reads no backup location ([#1850](https://github.com/dbtrail/dbtrail/issues/1850)): per-snapshot staleness is on the Snapshots page (`GET /api/baselines`, bounded to its window) and in `bintrail status`. |
| `GET /api/capture-status` | Whether capture has read everything the selected server's source wrote ([#1794](https://github.com/dbtrail/dbtrail/issues/1794)): `{server_id, state, detail, retry_in_seconds}`. `state` is `up_to_date`, `behind` or `unknown`. From the index alone a server nobody writes to and a capture that fell behind look the same, so under `watch` the daemon asks the source: it compares the GTID set capture has saved with the source's `@@GLOBAL.gtid_executed` (`@@GLOBAL.gtid_binlog_pos` on a MariaDB source). `up_to_date` means the two sets are equal. `behind` is said only on a second read, when the source holds more than one transaction capture has not recorded and a position saved since the first read still does not hold what the source had then. Everything else is `unknown`, with the reason in `detail`: the read-only `serve`, a server with no source, a capture in binlog-position mode, a MariaDB source whose position is not exactly the capture's (a MariaDB source is never called `behind`), an index on the source server, tagged GTIDs, a source ahead only by transactions in its `@@GLOBAL.gtid_purged` (for example after loading a `mysqldump` taken on another server, which sets it; no binlog carries those, so capture can never read them), a source one transaction ahead (a `GRANT` or another statement with no rows is recorded when the next transaction arrives), and a read that failed or took over three seconds. `unknown` is never shown as up to date or as behind. The Overview asks after the coverage card is drawn, and only while capture is idle. The daemon keeps each answer for 30 seconds and runs one read at a time per server, so the source is read at most twice a minute per server however many tabs are open (three times while a first read that found the source ahead is being confirmed), and in practice once per coverage read, which is every five minutes on an idle server. Each read opens one connection to the source and runs two `SELECT`s of global variables (one on a MariaDB source). A PostgreSQL source is compared by position instead (#2758): the position the capture saved as sent by the source, below which every commit is in the index, with how far the source's WAL is flushed, read with one `SELECT` on one connection. That WAL is the whole cluster's and the capture saves its position on a timer, so the source is ahead on most reads of a healthy capture. `up_to_date` is the two positions equal, or the capture at or past where the source was at an earlier read no more than a minute old, by a capture that saved its position in the last 30 seconds. `behind` is said only against a read at least a minute old that the capture has not reached with a position saved ten seconds or more after that read. `unknown` covers a first read that found the source ahead, and the waits that follow it while the capture is given its minute or has not saved since (the page asks again after each); a capture that reached an earlier read more than a minute old, which is sampled again; a capture that reached the earlier read and then stopped saving; a capture that has saved no position yet; an index a PostgreSQL capture did not write; an index last written by a capture that does not record that position, and a capture whose position is past the source's (a source restored or replaced; also a warning in the log). An answer that settles is two reads of the source about 25 seconds apart, so a coverage read on an idle PostgreSQL server costs two, and a `behind` up to four. The source's timeline is not compared: a source replaced by another whose WAL is past the capture's position reads as any source that is ahead. Dropped rows and lost events do not change this answer: the continuity chip and the capture health list say those. |
| `GET /api/schemas` | Schemas known to the index: those observed in `binlog_events` **plus** those in the latest schema snapshot, so a schema whose partitions have all been rotated out to Parquet/S3 is still listed (the archives still answer `/api/events` and `/api/recover`). `schemas` is that full union; `snapshot_only` (when present) is the subset with no live events observed — the UI labels these "snapshot only" since queries against them may return nothing; `snapshot_unavailable: true` means the snapshot half was skipped because the schema resolver failed to load (check the server log), so archive-only schemas may be missing from the list. The snapshot half is skipped under `--no-archive` or an active `--profile`, where archived data is unreachable anyway. Note this answers *which schemas this index knows of*, not *which have data in a given window* — for that, see `bintrail status`'s continuity verdict. `?schema=<name>` → that schema's tables. |
| `GET /api/events` | Event browser. Query params: `schema, table, pk, event_type, gtid, since, until, changed_column, order, limit, limit_per_pk` plus the `after`/`before` keyset cursors. `limit_per_pk` keeps only the latest N events per row, requires `pk`, and is **refused alongside a cursor**: it is a whole-result-set cap, so paging would re-anchor it to each page's remainder. `scope=live` serves the **live index only** and answers immediately (the UI's phase 1: rows in `binlog_events` are milliseconds away, an archive scan can take tens of seconds); the response then carries `scope: "live"` and `archives_pending` (never omitted; `false` is a meaningful answer). `true` means registered archives were **not** read and a follow-up full read is required before the list is complete (the warning says so, loudly); `false` means no follow-up read would add anything: either nothing is registered, or the archives are excluded for this daemon/session (a session profile always announces itself; a --no-archive daemon announces only when the window has gaps to point at). Anything else in `scope` is a 400, never a silent full read. |
| `GET /api/events/head` | `{newest_event_id}`: the highest `event_id` in the live index, `0` when it holds none (#1801). The query carries a five-second deadline, because the daemon sets no write timeout and a metadata lock or a host that went away would otherwise hold the request open for minutes. The Overview asks for it every five seconds to learn whether anything changed, and re-reads the events list only when the number moved, up or down (a stream reset deletes rows). It is tiered with `GET /api/events` and refuses a session whose data profile does not exist on the server, exactly as the list does. It carries no row data, so it is **not** audited: a list read every five seconds per open tab would have written a `query.run` to the audit trail for every one of them, and the list is still audited each time it is actually read. The number is not narrowed by a data profile: it says the index gained a row, not in which table, which the coverage card's newest-event time already gives every session. |
| `GET /api/schema-changes` | DDL history from the index's `schema_changes` table. Query params: `schema, table, ddl_type, since, until, limit`. `ddl_type` is one of `CREATE`, `ALTER`, `DROP`, `RENAME`, `TRUNCATE`, matched as a prefix of the stored type (`ALTER` matches `ALTER TABLE`), like the MCP `list_schema_changes` tool. Default limit 100, max 1000; `has_more` says whether the cap cut the list. Ordered by `detected_at, binlog_file, binlog_pos, id`, all descending, so DDLs detected in the same second keep their binlog order. Returns `{changes: [{id, detected_at, schema_name, table_name, ddl_type, statement, binlog_file, binlog_pos}], count, limit, has_more}`. The session's table deny and allow rules scope the rows by table: a `DROP` or `RENAME` that names several tables has a row for each, each scoped by its own rules; the statement is on the first table's row, and the others say which row carries it. One recorded by a version before this behavior has a single row, under its first table. Under an active access profile (a named profile, session restrictions, or the startup `--profile`) `statement` is empty on every row and `statement_withheld: true` says so, with `warnings` naming the scoping and the withholding. `422` when the index has no `schema_changes` table (an index provisioned before DDL tracking; `bintrail init` adds it). |
| `POST /api/recover` | Undo-SQL generation. JSON body with the same filter fields (requires at least `schema`; an `order` field is accepted but ignored — recover always processes oldest-first). `limit_per_pk` reverses only the latest N events for the matched row and **requires `pk`** — it is the only filter that can separate events sharing a timestamp, since `since`/`until` are second-granular (`/api/events` accepts it too, so Restore's preview can mirror the same window). Returns `{sql, statement_count, row_count, warnings, notes, generated_in_ms}`. `generated_in_ms` is the wall time from request-body decode to the finished script: filter parsing, session-profile resolution, the event fetch including any archive/Parquet leg, cascade victim synthesis when auto-detected, and SQL rendering. It **excludes** selecting and opening the target server's connection, which is a one-off cost of switching servers and can dominate a first request. Always present: `0` means the script was generated in under a millisecond, not that timing is unavailable. When the target is a foreign-key **parent** whose `DELETE` cascaded below the binlog (MySQL/MariaDB index only), cascade victims are **auto-detected** and folded into the same script; the response then also carries `{cascade_detected, victim_count, set_null_count}` (see [Recover and cascade](#cascade-recovery)). Auto-detection needs a single `table` in scope; a schema-wide undo whose window holds a DELETE or UPDATE on a table with cascading children instead gets a `warnings` entry naming those children and saying the script reverses only what was recorded (undo the parent table on its own to have them repaired); a check that fails is reported as such, though an index that never recorded foreign keys answers "no children" (#1616). |
| `POST /api/recover-cascade` | Cascade-recovery SQL generation (reverse FK `ON DELETE CASCADE` / `SET NULL` side effects). JSON body: `schema, table` (the **parent**), `pk, pks, since, until, lookback, max_depth, allow_incomplete`. Returns `{sql, statement_count, victim_count, set_null_count, complete, incomplete, generated_in_ms}` — text only, never executed. Returns `403` under an active RBAC redaction profile (see [Cascade recovery](#cascade-recovery)). |
| `GET /api/capabilities` | Reports enabled optional surfaces for the **selected server**, e.g. `{"reconstruct": true, "recover_cascade": true, "recover_cascade_baseline": false, "source": "mysql", "auth": {"password_set": true, "auth_kind": "session"}}`. The frontend uses it to show/hide gated tabs on every switch (`reconstruct` → Time-travel) and to gate the logout affordance (`auth_kind` says how this request authenticated). `recover_cascade` reports whether cascade synthesis is available (false under an RBAC redaction profile) — it gates the standalone `POST /api/recover-cascade` endpoint; the **Recover** tab's auto-detection follows the same server-side rule. `data_profile` is true while a data profile governs the request (a named startup `--profile`, even one with no rules yet, or the session's); the page then does not offer surfaces that hand out unredacted data, such as the Iceberg export command. `source` (`"mysql"` or `"postgresql"`, read from the index's `stream_state.flavor`) drives **source-aware presentation** only — never a gate; see [PostgreSQL sources](#postgresql-sources). `version` is the running build and `started_at` is when this process started (RFC 3339 UTC); the Overview's **Running for** tile reads `started_at` ([#2330](https://github.com/dbtrail/dbtrail/issues/2330)). |
| `GET /api/reconstruct` | Single-row point-in-time reconstruct (baseline-gated **per server**; 404 when not configured). Query params: `schema, table, pk, at, history, allow_gaps`. Returns `{found, deleted, state, history, baseline_time, event_count, warnings}`. Refuses with `422` when a `TRUNCATE`, `DROP`, `RENAME` or `CREATE OR REPLACE` on the table falls between the snapshot and `at`, placed by time and by the snapshot's binlog position, as the CLI and the MCP tool do: that statement wrote no row changes, so the row would show as present when it was removed. `allow_gaps` does not override it; a newer snapshot does. The same `422` when an `ALTER TABLE` in that window narrowed a column's character set and the row carries a value from before it the new set cannot hold, which the source replaced with `?` ([#2750](https://github.com/dbtrail/dbtrail/issues/2750)); a change that cannot be checked value by value comes back as a `charset_narrowing_unchecked:` entry in `warnings`. Also refuses when the index recorded a permanent capture loss in that window, or is too old to say; `allow_gaps` overrides that one and the finding comes back as a `capture_gap:` entry in `warnings`. A snapshot whose file footer cannot be read is a `500`. |
| `GET /api/servers` | List servers (masked: parsed host/port/user/dbname + `has_password`, never a DSN or password) plus `default_id`. |
| `POST /api/servers` | Add a server to the registry (validates; never runs DDL). It does not run the startup checks. A MySQL or MariaDB source with no `schemas` is the one thing it connects for, on a daemon that captures: it asks which databases the user can read and saves them as `schemas` (see "Without `--schemas`" above). A user that reads none is `400`, a source it cannot ask `502`, and nothing is saved: name `schemas` to save one that cannot be reached yet. It leaves the port for SQL clients as it is, except with the registration token, whose first server turns it on (see [Registration token](#registration-token)). |
| `POST /api/servers/check` | Supervisor only: the startup checks against the source as typed and, when none fails, save the server and start its capture, in one call (what the Connect step and `server add` use). A failed check is `200` with `ok: false` and the report, and nothing is saved. `start: false` saves the server with its capture stopped and nothing recorded to start it, so a restart does not start it either; `POST /api/servers/{id}/monitor/start` starts it later, running the checks again. The answer is then `ok: true`, `started: false`, the server and its stopped `monitor` state. Adding the first server turns the MySQL port on either way, when nothing was saved about it, as `server add` does (see "The first copy and the MySQL port" above). A MySQL or MariaDB with no `schemas` is saved with the databases its user can read, asked before the checks; the answer then holds them as `schemas_readable`, and `schemas_unlisted` the ones it reads and a list cannot hold. Neither is there when the user reads every database. A user that reads none, or a source that cannot be asked while the other checks pass, fails the `Readable databases` check. |
| `GET /api/servers/{id}` | One masked entry (prefills the edit form). |
| `PUT /api/servers/{id}` | Edit. Omitted password = keep stored; `""` = clear; value = replace. `409` for the command-line entry. |
| `DELETE /api/servers/{id}` | Remove from the registry and close its cached connection. `409` for the command-line entry. |
| `POST /api/servers/{id}/test`, `POST /api/servers/test` | Write-free reachability probe (short timeout): `{ok, server_version, dbname, latency_ms, has_index, schema_current}`. Accepts an unsaved candidate body; with `{id}`, a blank password merges the stored one. |
| `POST /api/servers/{id}/monitor/start` | Supervisor only (403 on standalone `serve`): doctor preflight → on green, record intent + provision + stream. Returns `{doctor, started, monitor}`. |
| `POST /api/servers/{id}/monitor/stop` | Supervisor only: clear intent, drain the stream (final checkpoint), release the advisory lock. |
| `POST /api/servers/{id}/source-login` | Supervisor only (403 on standalone `serve`): change the user and password a saved server is captured with, after the startup checks, and restart its capture ([details](#change-the-user-a-server-is-captured-with)). Returns `{doctor, login, capturing, monitor, error_code, error, forwarding_off}`. |
| `GET /api/servers/{id}/monitor` | Supervisor only: `{monitor: {state, last_error, since, source_connected, retrying, phase}}` — `stopped\|pending\|running\|stalled\|lost_position\|failed`. `phase` names a long startup step a `pending` stream is inside, currently only `resume_cleanup` (the pre-capture delete of changes a replayed window would save twice); absent when none is running. |
| `GET /api/servers/{id}/first-run` | Supervisor only, servers with a source: `{complete, steps: [{name, state, detail, fix}], check_error}`, the Overview's Getting started list. `state` is `waiting\|running\|done\|failed`. Each capture step is done from evidence: the server's own index database exists, the supervisor reports `source_connected` for the latest run (reset when a run starts), a schema snapshot (MySQL only), a saved stream position, and a change in the index; a later step's evidence marks the earlier ones done, and the first step not done takes the supervisor's state. `complete` is true once a backup exists for the server. A first-backup step follows the capture steps: with its job's state when backups from the web interface are enabled and the server has its own baseline location, and as `waiting` with a `detail` and `fix` when backups are turned off for the daemon or the server has no baseline location of its own (#1677). It is left out only for a PostgreSQL server with no slot or publication (the server form refuses to save one), which cannot capture either. `complete` is the backup step being done (#1801). A backup ends the list whatever the capture steps are still doing, since seeing the first change is not something anyone can make happen; a backup step that FAILED is not a done one, so it keeps the list up. A capture step that failed deliberately does not, so a finished list never comes back days later: a dead stream is reported by the Overview's own "stopped updating" note, and capture failing before any backup exists keeps the list by the same rule. The server's own backup locations are read for a complete snapshot, at most once a minute per server since an S3 location is a listing over the network, so a backup made before a restart or from the command line ends the step, and one that cannot be read is reported on the step (`detail`) instead of counting as "no backup". The job's own state comes first: a backup that failed or is running outranks an older snapshot. So the backup step also carries `snapshot_exists`, in every state (#3801): `true` when one of those locations holds a complete snapshot or this process's backup left one, `false` when they were read and hold none, and left out when they could not be read. `check_error` means the index database could not be read, and nothing is marked done from it. |
| `GET /api/rotation` | Effective global rotation policy: `{retain, interval, add_future, source, enabled}`; `source` is `"override"` (saved in the web interface) or `"default"` (daemon `--rotate-*`). With table deltas on and a copy updated on a schedule of less than a day it also carries `deltas: {min_retain, recommended_retain, too_short, note}`: the shortest retention a `PUT` accepts, the one from which table deltas work on every update, whether the retention in use is below the shortest, and the sentence the form shows. |
| `PUT /api/rotation` | Supervisor only (403 on standalone `serve`): save a global rotation override `{retain, interval, add_future}` (validated; `off` rejected). Applies live on the next cycle. With table deltas on, a retention too short for them is refused with 400 and the shortest value that saves; see **Table deltas and the retention** under Retention. |
| `GET /api/baselines` | Read-only listing of the **selected server's** baseline snapshots, grouped per snapshot: `{configured, source, kind, reconstruct, snapshots: [{time, age_hours, tables, binlog_file, binlog_pos, gtid_set, data_as_of}]}` (coordinates local-only, capped at 50 snapshots). Every configured location is listed and merged; `sources` reports each one (`source`, `kind`, `count`, `error`, and `skipped`, the number of snapshot or schema directories under it that could not be read, #1601) and `incomplete` is true when any location did not answer or answered only in part. `502` only when no location could be read at all. With `?location_only=1` it answers only `{configured, source, kind}` (the location the listing reads first: the server's own, else the daemon-wide default, a directory over a bucket) from configuration, without the schedule, the storage or the server's index; same permission as the listing, refused while a data profile is active (a named startup `--profile` even with no rules yet, or the session's, wider than the listing because the export it feeds is not redacted); any value other than `1` is a 400. MySQL clients uses it for the Iceberg export command. Since #1681 it also carries, at the top level, `local_retention: {keep_newest}` when this daemon removes snapshots past a count from the selected server's local folder, and `last_prune: {at, removed}` (RFC 3339 UTC) once a prune has removed any, read from the `.last-prune.json` the prune leaves beside the snapshots; `last_prune_failure: {at, reason}` while the most recent prune attempt on that folder failed (`reason` holds one cause per line, separated by `\n` only) (from `.last-prune-failure.json`, removed by the next attempt that succeeds); and `last_prune_error` when either record exists but cannot be read. All are omitted, never null, when there is nothing to say. Each snapshot also carries `staleness` (`ok`, `aging`, `broken` or `unknown`), the worst verdict over its tables, and the response carries the headline `staleness` over each table's newest snapshot. A table with table deltas is graded on where its chain of deltas started, the instant a restore reads events from, and `reads_from` gives the earliest such instant of the snapshot when it is not the snapshot's own time ([#1707](https://github.com/dbtrail/dbtrail/issues/1707)). Reading that instant costs one file footer per table, so it is read for the newest snapshot and for each table's newest one. An older snapshot whose tables have deltas is `unknown` unless the snapshot is already past coverage (`broken`): its start was not read, and it is never reported as `ok`. A start that cannot be read is `unknown` too. `data_as_of` is the newest change the snapshot holds, from the run that made it as this daemon recorded it ([#2201](https://github.com/dbtrail/dbtrail/issues/2201)): a full read's own time, or an update's recorded value (on the source's clock). It is omitted when no run on record says, which the Overview reads as "at least as old as capture's lag", never as current. |
| `GET /api/views.sql` | **Not JSON** — a `text/plain` DuckDB schema over the selected server's Parquet (the same output as `bintrail views`), served as a `views.sql` attachment. Nothing is executed here; the file runs in your own DuckDB. `?include_events=1` adds the `events` view over the archived change log, which is left out by default because defining it opens one Parquet footer per archived file (`bintrail views --include-events`). `?include_live=1` adds the leg over the live index (`bintrail views --include-live`), with the index host, port, database and user in the file and never its password; it requires `include_events=1`, since the leg hangs on that view, and 400s without it. 404 when archives are disabled or nothing is archived yet, 403 while an access-control profile is active, 422 when this server cannot carry the live leg (an index reached over a unix socket, or one with no `binlog_events` table), 502 when the index could not be asked, and 400 for an `include_live` or `include_events` value other than `1`/`true`/`0`/`false` (so a request that meant to ask never comes back as an archives-only file). |
| `GET /api/storage` | Process-global storage context: `{aws: {access_key_env, profile, region_env, shared_config, container_creds, web_identity, web_identity_token_readable, web_identity_role_arn}}` — presence booleans and non-secret names only, never credential values. |
| `GET /api/flashback` | Process-global: the MySQL port's saved setting, as the web interface manages it: `{enabled, listen, host, port, routing}`. `routing_on` is the saved Engine Routing switch, read from the settings file. `notice`, when present, is why nothing answers on a port that is on (a `docker-compose.yml` from before the router served it). `enabled` says the port is saved as on. It is not proof that something listens: the router (`bintrail-console router`) serves the port and follows this setting. `enabled: false` alone on standalone `serve`. `listen` is the address saved with the setting, which the panel shows; the router listens on its own `--listen`. `host` is empty on a wildcard address (the UI then uses the name it was opened with). `routing` (present when the port is on) is `{enabled: false}` in this process: the router makes the routing decisions and counts them, and `GET /api/router` carries its numbers. Never a password of the port. Also carries `source`, `can_manage`, `suggested_listen`, `has_password`, `password_created_at` and `error`. Backs the **Connect a SQL client** panel on Settings → MySQL clients. |
| `PUT /api/flashback` | `settings:write`. `{enabled, listen, routing}`, where `enabled` or `routing` must be given. `routing` (true or false) saves Engine Routing as on or off, alone or with `enabled`; it is kept while the port is off, the port itself is not touched, and no password is created. Every change starts from what the settings file holds at that moment, and a file that cannot be read is not changed (409). `enabled`: save the port as on, with `listen` as its address (omitted = the address saved last, else one with the web interface's own reach on port 3309), or as off. Nothing is bound by this process: the router opens and closes the port when it reads the change. Answers the same document as the GET plus, in the response that creates it, `password`: the port's own password, never returned again. `400` for an address that cannot be read; `409` on `serve`, or when the saved settings file cannot be read or was written by a newer version; `403` from a session with a data access policy. |
| `POST /api/flashback/password` | `settings:write`. Replaces the port's password and returns the new one once. The router closes the connections that were open when it reads the change; clients reconnect with the new password. Same refusals as the PUT. |
| `GET /api/sql-settings` | `settings:read`. Process-global: the memory each SQL-on-the-copy statement uses (#2210): `{memory, memory_bytes, value, source, saved, default, floor_mb, max_unmerged_mb, disk, no_disk, own_ceiling, no_own_ceiling, max_in_flight, host_memory_bytes, warning, can_manage, locked, error}`. `source` is `startup` (`--sql-memory` / `BINTRAIL_CONSOLE_SQL_MEMORY`, which wins), `saved` or `default`; `saved` names a saved value a startup one overrides; `max_unmerged_mb` is the changes a statement's tables may hold unmerged at that memory; `warning` is set when `max_in_flight` statements could take more than the host's memory (`host_memory_bytes`, omitted when unknown); `locked` says why `can_manage` is false; `own_ceiling` is true when each statement runs under a memory cgroup of its own, and `no_own_ceiling` is why not (#2226; both absent off Linux); `error` is why the saved file did not load. Backs the **Memory for SQL on the copy** panel on Settings → MySQL clients. |
| `GET /api/router` | `settings:read`. Process-global: the numbers of a router (`bintrail-console router`), read from it by this process when `--router-url` names it: `{configured, url, error, newer, read_at, status}`. With several routers (a list or a `dns+` address) it adds `routers` (each one's `url`, `from` for a `dns+` address, `state`: `ready`, `not_ready`, `unknown` or `no_answer`, `error`, `reasons`, `ready_unknown`, `also_at`, `counts_unknown`, `counting_since`, `copies_unreadable`, `statements`, `errors`, `refused`), `routers_total`, `routers_not_asked` and `routers_differ`, and `status` adds up the routers that answered; `error` is then set only when none did. `configured: false` alone when no address was given. `error` and no `status` when the router did not answer or answered something else; `status` is the router's own `/status` document (counts per server, the pool, its settings). One request to the router per call, at most two seconds. |
| `PUT /api/sql-settings` | `settings:write`. `{"memory":"4GB"}` saves the memory (KB/MB/GB or KiB/MiB/GiB, at least 512MB) and applies it to the next statement; `{"memory":""}` goes back to the default. Answers the GET document. `400` for a value that is not such a size (or no `memory` field); `409` when the memory was set at startup, when this console keeps no settings file, or when the saved file cannot be read. |
| `GET /api/profiles` | RBAC data-profile **names** defined on the selected server's index: `{"profiles": ["..."]}`, sorted; empty on a legacy index without the table. Vocabulary for administration panels (e.g. a settings-surface profile picker) — never the rules or flagged tables/columns behind a name. |
| `GET /api/access-profiles` | The selected server's access-profile configuration in one document: `{flags: [{schema, table, column, flag, created_at}], profiles: [{name, description, created_at}], rules: [{profile, flag, permission, created_at}]}` (`column` empty = a table-level flag). `settings:read`. `403` while an access-control profile is active (a startup `--profile`, even one with no rules yet, or the session's own data profile: the flagged tables and columns are what that profile withholds). `422` on an index without the RBAC tables. |
| `POST /api/access-profiles/flags`, `.../flags/remove` | Add / remove a flag: `{flag, schema, table, column}` (`column` optional). `settings:write`; `403` while an access-control profile is active, as for the GET. Names are trimmed. Answers with the full document. `400` with the CLI's own message on missing fields or a value past its column width, `404` when the flag to remove is not there, `409` when the flag exists under a spelling that differs only by case or accents (the stored row is named). When the write landed but the readback failed, a `500` whose message begins `The change was saved but the page could not be re-read:`. |
| `POST /api/access-profiles/profiles`, `.../profiles/remove` | Add (or re-describe) / remove a profile: `{name, description}`. `409` when the name differs from an existing profile only by case or accents (the index compares names without regard to either; the existing row is named). Removing cascades to the profile's rules. Same permission, refusals and response as the flag verbs. |
| `POST /api/access-profiles/rules`, `.../rules/remove` | Add (or replace the permission of) / remove a rule: `{profile, flag, permission}` with `permission` `allow` or `deny` (`400` otherwise, `404` for an unknown profile). Same permission, refusals and response as the flag verbs. |

Every data endpoint (`status`, `capacity`, `schemas`, `events`, `schema-changes`, `recover`,
`recover-cascade`, `capabilities`, `reconstruct`, `baselines`,
`access-profiles`) targets the
server named by the `X-Bintrail-Server` request header; without the header they
target the default entry (`storage` and `flashback` are the process-global
exceptions).
Selection is stateless — concurrent clients can each target a different server.

### Cascade recovery

On MySQL 8.x and earlier (and all MariaDB), InnoDB enforces a foreign-key `ON
DELETE CASCADE` / `ON DELETE SET NULL` *below* the binary log — only the parent
`DELETE` is logged, so the cascaded child deletes and SET-NULL updates are never
recorded as events. A plain undo of the parent `DELETE` would re-create the
parent but leave those children gone. The `ON UPDATE` cascades have the same
blind spot: only the parent `UPDATE` is logged, so undoing it alone would leave
every child foreign key pointing at the key the cascade wrote.

**Recover handles this automatically — there is no separate tab.** When you
generate undo SQL for a `DELETE` — or for an `UPDATE` of a referenced key — on a
table that is a foreign-key **parent**, the web interface detects it (one index lookup
of the recorded FK graph, matched to the referential action the reversed events
can actually trigger) and folds the invisible children into the **same** script:
`INSERT`s for the cascade-deleted children, idempotent guarded `UPDATE`s
(`… AND fk IS NULL`) for SET-NULL'd foreign keys, and guarded `UPDATE`s
(`… AND fk = <new key>`) for the foreign keys an `ON UPDATE CASCADE` rewrote, all
wrapped in `SET FOREIGN_KEY_CHECKS=0/1`. A **CASCADE detected**
banner above the result reports how many children, SET-NULL restores and FK
restores were included. Copy or download it; **nothing is ever executed.**
Detection only fires
for a MySQL/MariaDB index (PostgreSQL logical replication captures cascade
deletes as real events — no blind spot to reconstruct) and only when the matched
rows actually contain an event on the target table that its FK rules say could
have cascaded. The same engine is exposed
for scripting as `bintrail recover-cascade` and `POST /api/recover-cascade` (with
explicit `lookback` / `max-depth` knobs) — see
[query-and-recovery.md](query-and-recovery.md) for the full mechanism, the
baseline Phase-2 fallback, and the coverage limits.

**Coverage is surfaced, never hidden.** Phase-1 (live binlog window) recovery is
partial by construction — a child not touched within `lookback` (default `30d`)
and not in a baseline cannot be reconstructed. When the result is provably
partial (a coverage gap, a per-parent overflow, or hours of the baseline window
the scan can't serve — rotated out with no readable archive, or a recorded
capture loss) the warnings carry a prominent **provably partial** notice
listing every caveat — and the same caveats are embedded in the generated SQL's
preamble, so a partial recovery can never read as a full restore even after you
copy or download it.

**Under an RBAC redaction profile**, cascade synthesis is **disabled** (it does
not yet pass through the query engine's column redaction, so synthesizing child
rows could leak redacted/denied data): the parent-only undo is still generated,
but with an explicit warning that cascade children are **not** included — it is
never silently presented as a full restore. The standalone `POST
/api/recover-cascade` endpoint returns `403` in that mode. When a baseline is
configured, the `recover_cascade_baseline` capability signals that Phase-2
(recovering children untouched within the window) is active for the selected
server.

### Time-travel (reconstruct)

When `--baseline-dir` or `--baseline-s3` is set, the web interface can reconstruct a
single row's **full state at a point in time** — the baseline snapshot merged
with the binlog deltas after it — and show the row's history. PK column names are
read from the schema snapshot, so you only pass the value(s) (pipe-delimited for
composite keys). The response cleanly distinguishes three outcomes: the row's
state, the row *deleted as of T* (`deleted: true`), and *no baseline row* for
that PK (`found: false`).

Three gates protect it, all enforced at the endpoint (not just by hiding the tab):

- **Baseline required** — without `--baseline-dir`/`--baseline-s3`, `GET
  /api/reconstruct` returns 404 and the tab is hidden.
- **Archives enabled** — `--no-archive` disables reconstruct. The gap check that
  makes reconstruct fail loud can only verify coverage of rotated-out hours if
  their archives are actually fetched; with archives off, an archived-but-rotated
  hour would be skipped yet counted as covered, producing a silently-wrong state.

Unlike events/recover browsing, reconstruct treats a coverage gap between the
baseline and the target time as a **hard error (422)**, not a warning: a missing
hour means a silently-wrong reconstructed state, not just a few deltas missing
from a script. Pass `allow_gaps=true` to override (best-effort), mirroring the
CLI's `--allow-gaps`. A single row touched by more than 10,000 events in the
`[baseline, at]` window is also refused (422) rather than reconstructed from a
truncated prefix.

> **Archive-source failures fail loudly here (#377):** when several archive
> sources are configured and *any* of them fails to load, `query.FetchMerged`
> aborts the strict-mode (`allow_gaps=false`) fetch — the request returns 500
> naming the failed source — instead of folding an incomplete delta set into a
> 200. Pass `allow_gaps=true` to fall back to warn-and-continue — with the
> skipped source reported in the response `warnings` (#1281).

### Time-travel over the MySQL protocol (flashback port)

The reconstruct tab above is HTTP/browser-oriented. For a `mysql` client or an
application that speaks `AS OF` SQL, DBTrail has a MySQL-protocol port, 3309,
that serves the `_flashback` /
`_snapshot` / `_diff` virtual schemas for **every monitored server**, routed by
the connection username (the server's registry id or display name). It replaces running a separate `bintrail shim` per
per-source index: one port covers every server.

The port is not opened by `watch`. A second process serves it, the router
(`bintrail-console router`; the `router` service of the Docker stack, the
`bintrail-router` service of the packages). `watch` keeps the port's saved
setting, and the router follows it.

The port has a password of its own, created in the web interface, because
MySQL-protocol auth cannot use the web interface's password store. An access
token given to the router (`--token` / `BINTRAIL_CONSOLE_TOKEN`) is accepted
as one more password while the port is on; it does not open the port. The
port does not filter by schema: anyone with a password of the port can
read the full history of every schema on every monitored server. For per-schema
filtering, use the standalone `bintrail shim` (or `bintrail-pg flashback`) with
`allowed_schemas` on each tenant. Full setup, routing, and the `_snapshot` baseline-parity edge:
[docs/time-travel-sql.md → the MySQL port](time-travel-sql.md#the-mysql-port-multi-source).

The web interface shows the port on **Settings → MySQL clients**, in the **Connect a
SQL client** panel (#1446): when the port is on, its address, the
user rule (the server picked in the sidebar: its registry name or id, `default`
for the command-line entry), the password rule and a ready-to-copy `mysql -h <host> -P <port> -u <server> -p` line
for that server. When the port is off, the panel turns it on: an address and
a **Turn on** button, which also creates the port's own password and shows it
once (**New password** replaces it, **Turn off** turns the port off; the
router then closes the port and the connections already
open). A session
without `settings:write`, or one with a data access policy, gets no controls.
On standalone `serve` the panel says the port is not available there. At
startup, with the port on, `watch` prints a line that says the router answers
it, so a port nothing answers on points at a router that is not running.

### Coverage gaps and incomplete data

Both `/api/events` and `/api/recover` report coverage gaps (hours rotated out of
MySQL with no archive) in a `warnings` array rather than failing the request —
matching the CLI `recover`, which warns and continues so a human can review the
script. The recover screen renders those warnings prominently, so an
incomplete-coverage undo is flagged to the operator rather than silently
presented as complete.

On an archive-heavy server the default Events browse (newest first, no time
filter) is answered from the live index alone whenever the live index fills
the whole page: rotation only archives hours **older** than the oldest live
partition, so archived events cannot appear in a newest-first page the live
index already filled. When that shortcut is taken the response says so with an
entry in `notes` ("This page was answered from the live index; the registered
archives were not read…"; `/api/recover` carries the same fact in its own
words when a filled reversal window elides the archives). On `/api/events`
and `/api/recover` — and only there — `notes` is the informational sibling of
`warnings`: it carries benign audit facts — this one records a
completeness-preserving optimization, nothing is missing from the page — and
the web interface renders it as a muted line, not as an alert. Cautionary facts
(coverage gaps, a session's archive exclusion, divergence findings) stay in
`warnings`. Older pages, time filters that reach archived
hours, and pages the live index cannot fill read the archives exactly as
before.

One residual limitation: a few failure modes are logged server-side but not
surfaced to the browser (this matches the CLI `recover`, which warns to stderr
and continues; both apply only to these permissive `AllowGaps=true` endpoints —
the reconstruct endpoint fails loudly by default, and when you opt into
`allow_gaps` it reports these same conditions as response warnings instead):

- some of several configured archive sources fail to load, and
- the query planner itself fails to run (gap detection is skipped entirely).

In both cases you get results without a coverage caveat in the response. Watch
the server log when running with archives configured. (One narrower reconstruct
case remains log-only: the straddling-transaction probe re-fetches with gaps
allowed, so a source failing only during that probe is logged server-side.)
