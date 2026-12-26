# DDL Tracking and Auto-Snapshot

This page explains how DBTrail detects DDL statements (schema changes) in the binlog stream, automatically takes new schema snapshots, and tracks restore coverage so you know what can be recovered and how far back.

---

## The Problem

DBTrail maps binlog row events to column names using a schema snapshot — a point-in-time copy of `information_schema.COLUMNS` stored in the index database (see [indexing.md](indexing.md) for details). When someone runs `ALTER TABLE` on the source, the snapshot becomes stale: new columns don't have names, removed columns cause mismatches, and the parser starts skipping events. (In stream mode those skips are warn-only; file-based `bintrail index` now fails loud with a `schema gap` error instead — see [indexing.md](indexing.md).)

Before DDL tracking, the only solution was to notice the "column count mismatch" warnings in the logs, manually run `bintrail snapshot`, and hope you didn't miss too many events in between. In stream mode (continuous replication), an unattended schema change could silently break indexing for hours.

DDL tracking solves three problems:

1. **Detection**: The parser identifies DDL statements (`ALTER TABLE`, `CREATE TABLE`, MariaDB's `CREATE OR REPLACE TABLE`, `DROP TABLE`, `RENAME TABLE`, `TRUNCATE TABLE`) and emits them as events instead of just logging warnings.
2. **Auto-snapshot**: When a DDL is detected and a source database connection is available, DBTrail automatically takes a new snapshot and hot-swaps the resolver — no manual intervention needed. This works in both stream mode (always has source connection) and file mode (when `--source-dsn` is provided).
3. **Restore coverage**: The `status` command shows the time range of indexed events and warns about DDLs that weren't followed by a snapshot — whether from file-mode indexing without `--source-dsn` or from a failed auto-snapshot — so you know where recovery gaps might exist.

---

## Stream Mode: Auto-Snapshot

In stream mode (`bintrail stream`), a DDL means the source schema just changed. Since we're connected to the live server, `information_schema` has the new schema as soon as the statement commits.

When a DDL is detected, DBTrail automatically takes a new snapshot from the live server, swaps the parser over to the fresh schema, and records the DDL in the `schema_changes` table with the new `snapshot_id`. No manual intervention is needed.

### The statement commits first

MySQL sends a statement to its replicas once it is in the binary log, and commits it in its data dictionary after that. In between, `information_schema` still answers with the schema from before the statement. The gap is very short on an idle server, longer on a busy one, and with semi-synchronous replication it lasts until a replica answers (`rpl_semi_sync_source_timeout`, 10 seconds by default, if none does).

So before it takes the snapshot, DBTrail runs `SHOW CREATE TABLE` on the table the statement names (for a `RENAME TABLE`, on its new name). The server answers it only once the statement has committed ([#3732](https://github.com/dbtrail/dbtrail/issues/3732)).

- If another DDL statement on the same table is running by then and holds its lock, capture waits for that one too. No change is lost, and capture falls behind until it ends. The log says `capture is waiting for a DDL statement to finish on the source` every 10 seconds.
- `DROP TABLE` is not waited for: no rows follow for a table that is gone.
- If the server refuses `SHOW CREATE TABLE` (a missing privilege), the log says so and the snapshot is taken without the wait.

### A statement read late

The snapshot shows the source as it is when capture takes it. When capture is behind, the source may already have run a later `ALTER TABLE`, of the same table or of any other, and the rows written before that later statement do not have the columns the snapshot shows. Capture used to drop every such row change (`column count mismatch — skipping`) and count it in `stream_state.capture_skips`; it never reached the index ([#3851](https://github.com/dbtrail/dbtrail/issues/3851)). Any statement capture takes a snapshot for was enough to start it, a `CREATE TABLE` of another table included.

A statement changes only the tables it names, so capture now corrects the snapshot before it uses it:

- a table the statement does not name, whose columns are no longer the ones capture was reading it with, is stored as capture was reading it. The later statement that changed it gets its own snapshot when capture reads it;
- the table an `ALTER TABLE` names is stored with the columns it had before plus what the statement does, when the statement only adds columns, only drops them, or only modifies them without moving them.

The log says `capture is reading this statement late` and names the tables. The corrected snapshot is what `schema_changes.snapshot_id` points at, so it shows each table as that statement left it.

A column the statement adds and a later statement dropped again has no definition left to read. The row changes written while it existed are captured without that column's value.

What capture cannot work out stays as before, and its row changes are dropped and counted: an `ALTER TABLE` with `CHANGE`, `RENAME`, a `MODIFY ... FIRST` or `AFTER`, a dropped primary key column, or several kinds of clause in one statement; a `CREATE TABLE` of a table a later statement changed; a statement that cannot be read; and a capture that restarts between an `ADD COLUMN` and the `DROP COLUMN` of the same column. A snapshot taken by hand (`bintrail snapshot`) while capture is behind is not corrected either. `bintrail index` (file mode) is unchanged.

**A snapshot update never passes over such a drop.** An update of a MySQL or MariaDB table for which capture recorded a `column_count_mismatch` drop after the previous copy refuses the table as a change of its columns, and the schedule reads that table alone from the source. Before, when the later statement undid the first (`ADD COLUMN c`, then `DROP COLUMN c`), the update succeeded and the copy kept the row as it was before the dropped change. For this, capture now saves its record of drops before it writes the rows that follow them, not only at its next checkpoint, and records where each table's newest drop was (`table_last` in `stream_state.capture_skips`). A copy an earlier version already updated over such a drop is not found by this: the drop is before that copy's position.

### Error handling

A snapshot (or resolver-reload) failure **aborts the stream**. The DDL is still recorded in `schema_changes` before the abort, but without a `snapshot_id`.

This used to be best-effort: the failure was only logged, and the parser kept decoding with the old resolver. In practice that meant every row event that followed the DDL in the binlog — an unbounded burst of INSERT/UPDATE/DELETE on the altered/created table — was silently skipped as a "column count mismatch" / "table not in snapshot", while the stream checkpoint kept advancing past them. Once healthy schema tracking resumed, those events were already behind the checkpoint and could never be re-streamed: a permanent, unmarked loss.

Aborting instead means the process exits non-zero *before the DDL event itself is even emitted* to the indexer, so the durable checkpoint (which only advances off events it actually receives) stays exactly where it was *before* this DDL. A supervisor restart (`bintrail-console watch`'s monitor, or an external process manager for standalone `bintrail stream`) resumes from that checkpoint, re-reads the same DDL off the binlog, retries the snapshot, and only then decodes the rows that follow — against a fresh resolver. No gap, no silent skip.

The abort surfaces as the process's error output — `bintrail stream` prints it to stderr and exits 1; under `bintrail-console watch` the monitor logs it and applies its crash-loop backoff before retrying — so it's visible in production monitoring either way.

---

## File Mode: Auto-Snapshot or Record Only

In file mode (`bintrail index`), the behavior depends on whether `--source-dsn` is provided:

### With `--source-dsn`: Auto-Snapshot

When `--source-dsn` points to the source MySQL server, file mode behaves identically to stream mode: on DDL detection, it takes a snapshot from `information_schema`, builds a new resolver, and atomically swaps it. This is safe when indexing recent binlogs from the same server, since `information_schema` reflects the current (post-DDL) schema.

### Without `--source-dsn`: Record Only

> **Note:** since the source pre-flight became mandatory (#493), this flow now
> requires an explicit opt-out — run `bintrail index --skip-source-validation ...`.
> Without it, `index` aborts because `--source-dsn` is required; the silent
> no-source skip was removed so a non-`FULL` source can't be indexed by accident.

When no source connection is available (e.g., indexing binlogs from a decommissioned server), DBTrail records the DDL in `schema_changes` and logs a warning:

```
WARN DDL detected but --source-dsn not provided; run `bintrail snapshot` if schema changed.
```

The `snapshot_id` column is NULL for these DDLs, which the status command uses to flag potential restore coverage gaps.

---

## Restoring to Before a Snapshot Was Recorded

A snapshot is taken when capture reaches the DDL, which can be minutes or hours after the DDL ran on the source (capture behind, or catching up after a restart). When a backup is updated, or a Parquet snapshot is written for a moment (`reconstruct --output-format parquet`), DDLs on the table that ran at or after the second the backup's `CREATE TABLE` was read and at or before that moment (by the `detected_at` of their `schema_changes` rows) are checked: if the newest snapshot taken for such a DDL is newer than the one in effect at that moment, the column types, character sets and NULL-ness are also compared with it, and a difference refuses.

That snapshot read the table after the DDL, and maybe after later DDLs too, so this extra comparison can only add refusals: it may refuse a restore that would have been right, but it never lets through one the existing check would have refused. Clock skew between the source and the DBTrail host moves this window by the skew.

Decoding old rows (ENUM and SET labels, BLOB values, the width of a `BINARY` key) still uses, for each row, the newest snapshot taken at or before the row was written. Dating a snapshot at its DDL instead would be wrong under capture lag: the snapshot reads the table when capture reaches the DDL, so it can already include a later DDL. Rows written between the two DDLs would then be decoded with the later definition, and that later DDL may not be recorded yet.

---

## Restoring to Before a Column Was Added

Column names are compared with the newest schema snapshot, because it is the only record of a DDL that left nothing else behind (file mode without a source, a snapshot that failed, a statement that was not recognized). So a column added after the moment being restored would refuse the restore.

Such a column is left out of the comparison when the index proves it did not exist yet. All of this must hold, for every added column:

| What | Why |
|---|---|
| A recorded `ALTER TABLE` on this schema and table, spelled the same, adds the column | The statement ran, so the column did not exist right before it |
| That statement is later than the moment by its time, and after the restore's binlog cut by its position | The restore keeps row changes by both |
| Every DDL recorded for the table after the moment only adds columns | A `DROP`, `CHANGE`, `RENAME` or a statement that cannot be read could have removed the column in between |
| The backup recorded its binlog position | A DDL stamped before the backup may have been written after it, and only a position says |
| No DDL is recorded for the table between the backup and the moment | The table's shape moved before the moment |
| A schema snapshot from at or before the moment describes the table and does not have the column | It existed already, or nothing says it did not |
| No statement after the moment adds a column the backup already has | That column was dropped by a statement with no record |

Anything else refuses as before, and the refusal says which of these is missing. A statement is not read when it has an executable comment (`/*! ... */`), a line comment (`#` or `--`), a block comment left open, a backslash, bytes that are not UTF-8, `IF NOT EXISTS`, the `ADD COLUMN (a, b)` list form, a column defined as part of a key, a word in a column definition that a definition is not made of (another clause with no comma before it, `PARTITION BY`, an `AFTER` with no name), or a text as long as `ddl_query` holds. What is inside a string or a parenthesised group is skipped, not read.

Two cases still refuse or stay unseen:

- **No row change was captured between the moment and the `ALTER TABLE`.** The restore's cut is the first captured change after the moment, which is then past the statement, so the restore refuses.
- **Two DDLs with no record that cancel out.** A column added before the moment and dropped after it, neither recorded, then added again by a recorded statement, is not seen. The name comparison has never seen an unrecorded add and drop.

---

## Updating a Copy Past an Added Column

On a MySQL or MariaDB source, an update of the copy (the scheduled one, or `bintrail baseline refresh`) whose window holds an `ALTER TABLE ... ADD COLUMN` no longer refuses the table, so it does not end in a full read of the source ([#3520](https://github.com/dbtrail/dbtrail/issues/3520)). The table is written again from the previous copy, with the new column in the place the statement put it (`FIRST`, `AFTER`, or last):

- a row changed after the `ALTER TABLE` gets the value in its row image;
- every other row gets what MySQL gave the rows that existed when the column was added: `NULL`, or the `DEFAULT` written in the statement. A later `SET DEFAULT` does not change those rows, and the copy follows the statement, not the current default.

The published `CREATE TABLE` carries the new column. With table deltas on, that run writes a new base file and the next update starts a new chain from it.

The update fills a column in only when the statement says exactly what MySQL wrote. A column is filled in when it is:

| Column | Value for the rows that were there |
|---|---|
| nullable, with no `DEFAULT` or `DEFAULT NULL`, of any type (`ENUM`, `SET`, `JSON`, `TEXT`, `BLOB`, `DATETIME`, `DECIMAL` ...) | `NULL` |
| an integer type with a number as `DEFAULT` | that number |
| `CHAR` or `VARCHAR` with a quoted `DEFAULT` of plain ASCII that fits the column, in `utf8mb4`, `utf8mb3`, `latin1` or `ascii` | that text |
| `NOT NULL` with no `DEFAULT`, of an integer type | `0` |
| `NOT NULL` with no `DEFAULT`, `CHAR` or `VARCHAR` | an empty string |

A `COMMENT` or `VISIBLE` is fine. Everything else refuses the table as before, and the refusal adds why:

- a `DEFAULT` that is an expression or a function (`CURRENT_TIMESTAMP`, `(id + 1)`, `UUID()`), or a `DEFAULT` on a type not in the table above (a date, a decimal, an `ENUM`), or an empty string `DEFAULT`;
- a generated column, `AUTO_INCREMENT`, `SERIAL`, a column that is part of the primary key, `TIMESTAMP`, `ZEROFILL`, `INVISIBLE`, or a column with its own `CHARACTER SET` or `COLLATE`;
- any other DDL on the table inside the window, including `ALTER COLUMN ... SET DEFAULT`, `DROP` (a window that only drops columns is [handled on its own](#updating-a-copy-past-a-dropped-column)), `MODIFY` (a window that only widens columns with `MODIFY` is [handled on its own](#updating-a-copy-past-a-widened-column)), `CHANGE`, `RENAME` (a window that only renames columns is [handled on its own](#updating-a-copy-past-a-renamed-column) too) and `ADD INDEX`, or the same column added twice;
- a statement that cannot be read (the same rules as in [the section above](#restoring-to-before-a-column-was-added)), or with no binlog position, or a backup with none;
- a statement capture has not passed yet: the update reaches it once capture has saved its position at or past the statement. No row change has to come after it ([#3749](https://github.com/dbtrail/dbtrail/issues/3749)): on a source with no writes after the `ALTER TABLE`, the update ends at the statement instead of at the newest row change. Before, the table refused until a write came, and at the slot it was read again from the source. With capture by GTID (every MariaDB source, and a MySQL one with `gtid_mode=ON`) this needs a release whose capture saves its position right after an `ALTER TABLE`: before it, capture held that save until the next transaction began, and on a source with no writes the table was read again as before;
- a type, nullability or column order in the statement that differs from the newest schema snapshot;
- capture read the `ALTER TABLE` while behind the source: the schema snapshot it took then shows a column of a later `ALTER TABLE`, or something else that statement did not leave, or no snapshot was taken. Rows changed between the two statements may then be missing from the index;
- capture recorded dropped row changes (`stream_state.capture_skips`) that may be of this table, after the backup; or it has not yet saved its position up to the update, so that record may be incomplete;
- an index with no live capture on record (one loaded with `bintrail index`), or a source flavor that cannot be read;
- a system-versioned table.

An online schema change tool (`pt-online-schema-change`, `gh-ost`) ends with a `RENAME TABLE`, which still refuses. A full-table `reconstruct` to a dump refuses as before.

**The update comes right away** ([#3750](https://github.com/dbtrail/dbtrail/issues/3750)). A scheduled MySQL server does not wait for its next slot: once a minute the schedule looks at the statements capture recorded since its last look. For an `ALTER TABLE` that only adds columns, only drops them or only renames them with `RENAME COLUMN` ([#3749](https://github.com/dbtrail/dbtrail/issues/3749)), it starts an update as soon as capture has saved its position at or past the statement, which is what the update needs to fill the column in, take it out or rename it. No write has to come after the statement. Only an update, never a full read, and only when no other snapshot job is running for the server; a busy server is looked at again the next minute. If that update fails, nothing reads the table or the source in its place: the table waits for the slot, unless the slot came while the update ran and was skipped for it, in which case the failure is handled as that slot's. New tables it finds get their full read at the slot. Any other `ALTER TABLE` does not start one, because the update would refuse the table and read it again from the source; it waits for the slot as before. A `MODIFY` that widens a column does not start one either: until the update the copy answers with the same names and values, and the slot's update applies it. A MariaDB server is not looked at: its tables get the same update, at the server's slot.

### A copy updated by versions 0.169.0 to 0.175.0

Versions 0.169.0 to 0.175.0 could publish the value of an added `TEXT`, `BLOB`, `ENUM` or `SET` column as the index stores it: base64 text for `TEXT` and `BLOB` (`aGVsbG8=` for `hello`), a number for `ENUM` and `SET` ([#3817](https://github.com/dbtrail/dbtrail/issues/3817)). It happened only to rows changed right after the `ALTER TABLE`: the ones capture read after the statement and that are dated before the schema snapshot it took for it. With capture up to date that is about a second of changes; with capture behind, as long as it was behind.

A later version decodes those changes, but an update writes only the rows changed since the one before it, so a value already in the copy stays there. The update therefore checks each table, from the index alone ([#3836](https://github.com/dbtrail/dbtrail/issues/3836)):

- A table with such a change, folded by an earlier update since the table was last read from your MySQL, is updated as usual and **reported**: the update does not read it from your MySQL on its own. The warning names the table, the column and the change. It is in DBTrail's log, in the table's line of what `bintrail baseline refresh` prints, and on the Snapshots page under the schedule's last update. It comes back at every update until the table is read again.
- To have that table read again, alone, name it in `baseline-reread-stored-values` (`BINTRAIL_BASELINE_REREAD_STORED_VALUES=shop.orders`; several tables are separated by commas) and restart DBTrail. The next scheduled update refuses that table as a change of its columns, the schedule [reads that table again alone](full-reads.md), not the whole server, and the copy holds the source's values from then on. It needs `baseline-reread-refused-tables` on, which is the default. After the read the option does nothing more for that table, so it can stay or go. `bintrail baseline refresh` run by hand has no such option: take a new full snapshot.
- A table with none is updated as usual, and the files that update writes say it was checked (`bintrail.added_values_checked` in their footer), so it is not asked about again. Most tables cost one small read of `schema_changes`.

The check reads the index database only, not the archives: a change that rotation has already moved out is not seen, so it finds what the index still holds. It can also report a table whose row was changed again later, and so already holds the right value: the index says a value may be there, not that it is. To know, look at the rows the warning's change touched.

A refusal for a change of columns on a MySQL or MariaDB source ends with the statements capture recorded for the table since the copy was read, oldest first, each with when and where in the binary log it was recorded ([#3749](https://github.com/dbtrail/dbtrail/issues/3749)): `Recorded for the table since the backup: ...`. Up to three are quoted, each up to 300 bytes. A PostgreSQL refusal has none to quote: its change stream carries no statement text.

### On a PostgreSQL source

A scheduled update of a PostgreSQL copy whose table got a column with `ALTER TABLE ... ADD COLUMN` fills the column in the same way, instead of refusing the table and reading it from the source again ([#3533](https://github.com/dbtrail/dbtrail/issues/3533)). PostgreSQL's stream carries no statement text, so what proves the value is the source's own catalog, which the update reads anyway:

| Column | Value for the rows that were there |
|---|---|
| added with no default, or a default that is `NULL`, of any type, nullable, and the table not rewritten since the copy was read | `NULL` |
| added with a constant default PostgreSQL keeps for the older rows (`pg_attribute.atthasmissing`), of type `boolean`, `smallint`, `integer`, `bigint`, `numeric`, `text`, `varchar`, `char` or `uuid`, up to 1 KiB | that default, as PostgreSQL stored it |

A later `SET DEFAULT` does not change the older rows, and neither does the fill. Whether the table was rewritten is told by its `relfilenode`, which PostgreSQL changes on every rewrite: a copy records it from the full read on, so a copy read before this version fills `NULL` columns only after its next full read.

Everything else refuses as before, and the refusal adds why:

- a default PostgreSQL computes per row (`random()`, `now()`, a sequence, an identity column): the `ADD` rewrote the table;
- a date, time, `bytea`, float or other type with a default (their text depends on session settings), or a default longer than 1 KiB;
- `NOT NULL` with nothing kept for the older rows;
- any other change of the table's columns beside the `ADD` (a column dropped, retyped or renamed in the same window, or dropped and added again), another table under the name, or the table rewritten (`VACUUM FULL`, `CLUSTER`, an `ALTER` that rewrites);
- no change of the table after the `ADD` captured before the update's cut: until one is, the update does not know the column came inside its window. A table nothing writes to after the `ALTER TABLE` refuses, as in [#3112](https://github.com/dbtrail/dbtrail/issues/3112);
- capture lost changes inside the window, or the source did not answer what the older rows hold.

A column dropped, renamed or made wider on a PostgreSQL table is applied to the copy too ([#3749](https://github.com/dbtrail/dbtrail/issues/3749)): the update leaves the dropped column out, writes the renamed one under its new name, and keeps the values of the widened one, which are already the ones the new type holds. The proof is again the catalog. PostgreSQL never gives a column's position number (`pg_attribute.attnum`) to another column, so a column of the source with the number of one of the copy's is that column under whatever name and type it has now, and a number the source no longer has is a dropped column.

| Change | Applied when |
|---|---|
| `DROP COLUMN` | the column is not in the primary key |
| `RENAME COLUMN` | the column is not in the primary key, and its new name is not one the copy has for another column |
| `ALTER COLUMN ... TYPE` | from `smallint` to `integer` or `bigint`, from `integer` to `bigint`, from `varchar(n)` to a longer `varchar`, to `varchar` with no limit or to `text`, and from `numeric(p,s)` to a `numeric` with more digits and the same `s`; the column is not in the primary key |

Several of them on one table are applied together. As with an added column, a change of the table must have reached capture after the `ALTER` and before the update's cut: PostgreSQL's stream describes a table only with its next change, so an `ALTER` nothing wrote after is still refused, and the table is read again.

These refuse as before, and the refusal adds why: any other type change (a `numeric` with another scale, `char(n)`, a date or time type, to a shorter type); a change beside an added column; a column dropped and added again under its name; a table with generated columns; a table with two column names that differ only by upper and lower case; a change in the window that left a large value as it was without PostgreSQL sending it (a table not at `REPLICA IDENTITY FULL`); and changes capture lost inside the window.

**The update comes right away.** A scheduled PostgreSQL server does not wait for its next slot: once a minute the schedule looks for a table shape capture recorded since its last look, and when capture has indexed past it, it starts an update then. Only an update, never a full read, and only when no other snapshot job is running for the server. If that update fails, nothing reads the table or the source in its place: the table waits for the slot, unless the slot came while the update ran and was skipped for it, in which case the failure is handled as that slot's. New tables it finds get their full read at the slot, too. Until that update is published the PostgreSQL port sends statements on the table to the source (`copy_shape_differs`); with it, that lasts about as long as the update takes. The first change of each table after capture restarts also records a shape, which starts one such update more.

---

## Updating a Copy Past a Dropped Column

On a MySQL or MariaDB source, an update of the copy whose window holds an `ALTER TABLE ... DROP COLUMN` no longer refuses the table either ([#3749](https://github.com/dbtrail/dbtrail/issues/3749)). The table is written again from the previous copy without the column, and the source is not read. There is no value to work out: the rows keep what they had in every other column, a row changed before the statement loses the dropped column's value with the rest, and a row changed after it never had one.

The published `CREATE TABLE` has no line for the column. When an index named it, MySQL changed the index too (the column leaves every index that had it, and an index left with no column is dropped), so the copy then stores the definition capture recorded after the statement ([see below](#the-copys-definition-after-a-schema-change)); without one, the table refuses as before. With table deltas on, the run writes a new base file and the next update starts a new chain from it.

The statement must do nothing but drop columns: `DROP [COLUMN] name`, several of them, `ALGORITHM` and `LOCK`. The table refuses as before, and the refusal adds why, for:

- a dropped column of the primary key or of a unique key (in a table with no primary key, a unique key is what tells its rows apart);
- any other DDL on the table inside the window, a statement that drops a column and does something else, or a window that also adds or renames a column;
- `DROP COLUMN IF EXISTS`, and a statement that cannot be read, by the same rules as for an added column;
- a statement capture has not passed yet, or one capture read while behind the source (the schema snapshot it took then does not show the table as the statement left it), or row changes capture dropped that may be of this table: the conditions listed above for an added column, for the same reasons;
- a system-versioned table.

On a scheduled server this update comes right away, by the rule in [The update comes right away](#updating-a-copy-past-an-added-column) above: within about a minute of capture saving its position past the statement, unless another snapshot job is running for the server. The update itself never reads the source; when it fails, the table waits for its slot, as described there. When an index named the column and capture has not yet saved its position past its read of the table's definition, that update fails without publishing anything, and the slot's update takes the column out, or reads the table again if it still cannot. `reconstruct` to a dump, and a PostgreSQL source, refuse as before.

---

## Updating a Copy Past a Renamed Column

On a MySQL or MariaDB source, an update of the copy whose window holds an `ALTER TABLE ... RENAME COLUMN old TO new` no longer refuses the table either ([#3749](https://github.com/dbtrail/dbtrail/issues/3749)). The table is written again from the previous copy with the column under its new name, and the source is not read. The values are the ones the copy and the index already hold: a row no change touched keeps the value the previous copy had under the old name, a row changed before the statement has it in its row image under the old name, and a row changed after it has it there under the new one.

The published `CREATE TABLE` has the column's line under the new name, with the rest of the line as it was. When an index or a constraint named the column, MySQL renamed it there too, so the copy then stores the definition capture recorded after the statement ([see below](#the-copys-definition-after-a-schema-change)); without one, the table refuses as before. With table deltas on, the run writes a new base file and the next update starts a new chain from it.

The statement must do nothing but rename columns: `RENAME COLUMN old TO new`, several of them, `ALGORITHM` and `LOCK`. The table refuses as before, and the refusal adds why, for:

- `CHANGE [COLUMN] old new definition` that also changes the column's type or whether it can be `NULL`, moves it (`FIRST`, `AFTER`), or names a `CHARACTER SET` or a `COLLATE`. With the type and the `NULL`-ness the column has, the rename is applied, and the update publishes the definition capture recorded after the statement, because `CHANGE` writes the whole definition again (a default, a comment); when capture recorded none, the table is refused;
- a column of the primary key or of a unique key;
- a `BLOB`, `TEXT`, `JSON`, `BINARY`, `VARBINARY`, spatial, `VECTOR`, `ENUM` or `SET` column. The index stores the values of these types in a form that is read back by the column's name, with the schema snapshot in effect at the time of each change. Capture takes the snapshot of a rename when it reads the statement, so a row change indexed around it can carry one name and be read with the snapshot that has the other, and its value would reach the copy as it is stored, not as the column's value;
- a name used twice inside the window: a column renamed and then renamed again, two columns that swap names, a column renamed to a name another column had at the last copy;
- any other DDL on the table inside the window, a statement that renames a column and does something else, or a window that also adds or drops a column;
- a statement that cannot be read, by the same rules as for an added column;
- a statement capture has not passed yet or read while behind the source, or row changes capture dropped that may be of this table: the conditions listed above for a dropped column, for the same reasons;
- a system-versioned table.

A row that has a value under both names, or under neither, is not one a rename leaves behind: the update refuses the table without publishing it, as in the cases above.

On a scheduled server this update comes right away, by the rule in [The update comes right away](#updating-a-copy-past-an-added-column) above. `reconstruct` to a dump, and a PostgreSQL source, refuse as before.

---

## Updating a Copy Past a Widened Column

On a MySQL or MariaDB source, an update of the copy whose window holds an `ALTER TABLE ... MODIFY` that only widens columns no longer refuses the table ([#3749](https://github.com/dbtrail/dbtrail/issues/3749)). The table is written again from the previous copy with the column under its new type, and the source is not read. A wider type holds every value the narrower one did, unchanged, so the values are the ones the copy and the index already hold; rows changed after the statement can hold values the old type could not.

What counts as widening:

| From | To |
|---|---|
| `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT` | an integer type whose range holds the old one's: `INT` to `BIGINT`, `INT UNSIGNED` to `BIGINT UNSIGNED`, `INT UNSIGNED` to `BIGINT`. Not signed to unsigned, and not a smaller type |
| `VARCHAR(n)` | `VARCHAR(m)` with `m` at least `n`, in the same character set |

The column may also go from `NOT NULL` to `NULL`, and may be part of the primary key.

`MODIFY` replaces the column's whole definition, so the published `CREATE TABLE` has the column's line as the statement wrote it: the type, `NOT NULL`, a constant `DEFAULT`, `AUTO_INCREMENT`, a `COMMENT`. No other line changes. With table deltas on, the run writes a new base file and the next update starts a new chain from it.

The statement must do nothing but `MODIFY [COLUMN] name definition`, several of them, `ALGORITHM` and `LOCK`. The table refuses as before, and the refusal adds why, for:

- any other change of type: a narrower type, another family of types (`INT` to `VARCHAR`, `VARCHAR` to `TEXT`, `CHAR`, `DECIMAL`, a date), signed to unsigned;
- `NULL` to `NOT NULL`: the server may have changed the rows that held `NULL`, and no row change records it;
- a `VARCHAR` that had its own character set, different from the table's: a `MODIFY` that names none moves the column to the table's;
- a definition with anything else in it: `CHARACTER SET`, `COLLATE`, a `DEFAULT` that is an expression or a function, `ZEROFILL` (also on the column as it was), `INVISIBLE`, `UNIQUE`, a generated column, `FIRST` or `AFTER`;
- `CHANGE [COLUMN]` that gives the column another name, or the same name in another case, together with a new type: it renames the column as well ([a rename alone is applied](#updating-a-copy-past-a-renamed-column)). `CHANGE [COLUMN] name name definition`, with the one name twice, is read as `MODIFY name definition`;
- any other DDL on the table inside the window, a statement that modifies a column and does something else, or a window that also adds, drops or renames a column;
- a statement that cannot be read, a statement capture has not passed yet or read while behind the source, or row changes capture dropped that may be of this table: the conditions listed above for a dropped column, for the same reasons;
- a system-versioned table.

This update runs at the server's slot; it is not started early, because until then the copy answers with the same names and values. **Cost to know:** it rewrites that table in full, so it needs room for a second copy of it. `reconstruct` to a dump, and a PostgreSQL source, refuse as before.

---

## The Copy's Definition After a Schema Change

A copy's table carries the `CREATE TABLE` of the source, which a restore, a drill and an export write out. An update of the copy kept the one of the last full read unless a column changed, so after an `ALTER TABLE` that changes no column (an index, a default, a foreign key) a table restored from the copy came back with the definition it had at that read ([#3757](https://github.com/dbtrail/dbtrail/issues/3757)).

On MySQL and MariaDB, capture now reads `SHOW CREATE TABLE` after each `ALTER TABLE` it records, and after a `RENAME TABLE` for each table it gives a recorded name to (the swap gh-ost and pt-online-schema-change end with), and stores it with the statement in `schema_changes`, with the binlog position right after the read. The next update of the copy stores the definition recorded with an `ALTER TABLE` and writes the table again from the previous copy, rows unchanged; with table deltas on, that run writes a new base file and the next update starts a new chain from it. A run that stores one says `the table's definition changed since the backup file was written` in its log. Writing the table again needs room for a second copy of it, and a download when the copy is in object storage; an update that cannot do it fails for that table, names the definition in the error, and tries again at the next update.

A `RENAME TABLE` is different: an update whose window holds one is still refused for that table, because its rows changed with no row events, and the read of the table from the source that follows brings its definition with its rows. That covers a table rebuilt by gh-ost or pt-online-schema-change.

The definition is read when capture reaches the statement, which can be well after it ran when capture is behind, so it can hold later changes too. An update uses it only when it cannot be wrong about the rows:

- it is the one recorded with the table's newest schema change before the update's cut;
- no other schema change of the table is recorded after that statement and before the read: the next update uses the one read after it;
- capture has saved its position past the read, so every schema change up to there is on record;
- its column lines say what the update publishes: the same columns in the same order, each with the same type, `NULL`-ness, and character set and collation where the line names one. The table's default character set at the end of the statement is not compared.

Otherwise the table keeps the definition it has, and the log says why (`the definition capture recorded after a schema change is not used`; once at info level, by the update whose window holds the statement, and at debug level after that when the reason will not go away by itself). A definition left out because capture had not passed its read yet is stored by a later update: each table's file records which schema change its definition is current to (`bintrail.definition_from` in its footer), apart from how far its rows are. What still does not reach the copy before its next full read:

- a change that makes a column's line name another character set or collation: the columns then differ from the ones the update publishes;
- a change of the table's partitions alone (`ADD PARTITION`, `DROP PARTITION`, `REORGANIZE`): it is not worth writing the whole table again after each one, so the stored partition list is the one of the last definition stored for the table, or of its last full read;
- a statement that started more than an hour before the table's last full read and finished after it (a long `ALTER TABLE`), or one applied in that hour on a source that is a replica running hours behind: by its time it reads as older than the full read;
- a standalone `CREATE INDEX` or `DROP INDEX`, which capture does not record as a change of the table. When a later recorded change brings a definition, it holds them;
- a definition read with capture behind can hold an index that was created or dropped after the update's cut: such a change touches no row, and the next update stores the definition read after it;
- a full-table `reconstruct` to a point in time, which writes the definition the snapshot it starts from has;
- a MariaDB system-versioned table, which keeps the definition it has.

---

## The schema_changes Table

```sql
CREATE TABLE IF NOT EXISTS schema_changes (
    id              INT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    detected_at     DATETIME NOT NULL,
    binlog_file     VARCHAR(255) NOT NULL,
    binlog_pos      BIGINT UNSIGNED NOT NULL,
    gtid            VARCHAR(255) DEFAULT NULL,
    schema_name     VARCHAR(64) NOT NULL,
    table_name      VARCHAR(64) NOT NULL,
    ddl_type        VARCHAR(50) NOT NULL,
    ddl_query       TEXT NOT NULL,
    snapshot_id     INT UNSIGNED DEFAULT NULL,
    INDEX idx_detected_at (detected_at)
)
```

Key fields:

| Field | Description |
|---|---|
| `ddl_type` | One of `ALTER TABLE`, `CREATE TABLE`, `CREATE OR REPLACE TABLE`, `DROP TABLE`, `RENAME TABLE`, `TRUNCATE TABLE` |
| `ddl_query` | The DDL statement from the binlog. On a PostgreSQL source, where no statement is available, it is a marker with the time range the change happened in, followed by a description in words (see [Schema changes on PostgreSQL](postgres.md#schema-changes-on-postgresql)). For a `DROP` or `RENAME` that names several tables, it is on the first table's row, and the other tables' rows say which row carries it. A `DROP` or `RENAME` longer than the column's 65,535 bytes is cut to fit (past that it is only more names, each with its own row) |
| `snapshot_id` | The snapshot taken after this DDL. NULL when none was taken: file mode without `--source-dsn`, a failed auto-snapshot, `TRUNCATE TABLE` (which changes no table structure, so no snapshot is needed — by design, in every mode), or a change inferred on a PostgreSQL source (the stream saves the new shape itself, right after the row) |

A `DROP TABLE` or `RENAME TABLE` that names several tables records one row per table, all at the statement's own position: every table a `DROP` names, and both sides of every rename pair (the old name stops holding its rows, the new one starts holding another table's). That is what lets the destructive-DDL checks, which look one table up at a time, see a table that was not named first. `bintrail status` and `list_schema_changes` count these rows, so a `DROP` of three tables is three schema changes.

This table is created by `bintrail init` and must exist in the index database. Older index databases (created before this feature) won't have it — the status command handles this gracefully by treating a missing table as zero schema changes.

### Querying schema changes from AI (MCP)

The MCP server exposes this table as the `list_schema_changes` tool, so an AI
assistant can answer "what ALTERs hit the orders table this month?" directly.
Filters: `schema`, `table`, `ddl_type` (prefix-matched — `ALTER` matches
`ALTER TABLE`), `since`, `until`, `limit`, and `uncovered_only` — exactly the
rows behind the `status` warning: `snapshot_id` null AND the DDL is not a
`TRUNCATE TABLE`, whose null is by design (see below). Each result carries
the DDL statement (on the first table's row when a statement names several),
binlog coordinates, detection timestamp, and the
covering `snapshot_id`; a `null` there means uncovered except on a TRUNCATE
row, which says so itself via `snapshot_note`. An agent can go from the
status warning about uncovered DDLs straight to the exact rows. See
[mcp-server.md](./mcp-server.md).

---

## Restore Coverage

The `status` command includes a "Restore Coverage" section that answers the question: **what can be restored and how far back?**

### Text output

```
=== Restore Coverage ===
  Earliest event:     2026-02-28 14:00:00 UTC
  Latest event:       2026-03-02 09:45:00 UTC
  Total events:       1284567 (estimate)
  Schema changes:     3 detected
  Warning: 1 schema change(s) detected without auto-snapshot (file-mode indexing without --source-dsn, or a failed auto-snapshot) — recovery across these changes may require manual snapshot
```

The warning appears when `schema_changes` rows have `snapshot_id = NULL` for a DDL type that needs a snapshot — either a DDL detected in file mode without `--source-dsn`, or an auto-snapshot that failed (in any mode). `TRUNCATE TABLE` rows are excluded from the count: they record `snapshot_id = NULL` by design (a truncate changes no table structure, so no snapshot is taken) and are not a coverage gap. So are changes inferred on a PostgreSQL source, whose new shape the stream saves on its own. Recovery SQL generated for events spanning a genuinely uncovered DDL boundary may use incorrect column names.

The earliest and latest event are exact. The total is InnoDB's row estimate for the live index (the same figure as `Total events (est.)` under the partition table), so it can differ from a `COUNT(*)` by a few percent; reading it this way keeps `status`, the web interface and the capture daemon's `bintrail_index_events_total` gauge from scanning every retained row each time they ask. Right after the first writes, while the estimate still says 0, the total is counted exactly and the `(estimate)` and `total_events_estimated` markers are absent.

### JSON output

```json
{
  "coverage": {
    "earliest_event": "2026-02-28T14:00:00Z",
    "latest_event": "2026-03-02T09:45:00Z",
    "total_events": 1284567,
    "total_events_estimated": true,
    "schema_changes": 3,
    "uncovered_ddls": 1
  }
}
```

---

## Comparison: Stream vs File Mode

| Behavior | Stream Mode | File Mode (with `--source-dsn`) | File Mode (no `--source-dsn`) |
|---|---|---|---|
| DDL detection | Yes — from replication events | Yes — from binlog file events | Yes — from binlog file events |
| Auto-snapshot | Yes — immediate | Yes — immediate | No — no source connection |
| schema_changes record | Yes, with `snapshot_id` | Yes, with `snapshot_id` | Yes, with `snapshot_id = NULL` |
| User action needed | None | None | Run `bintrail snapshot` after DDL |
| Restore coverage warning | No (snapshot covers the DDL) | No (snapshot covers the DDL) | Yes (warns about uncovered DDLs) |

Two cases sit outside this happy-path table: a **failed auto-snapshot** (any mode) records the DDL with `snapshot_id = NULL` and counts toward the restore coverage warning; a **`TRUNCATE TABLE`** records `snapshot_id = NULL` by design in every mode and is excluded from the warning, as is a change inferred on a PostgreSQL source.
