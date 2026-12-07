# VillageSQL source

[VillageSQL](https://villagesql.com) is a fork of MySQL that adds an extension
framework. DBTrail records a VillageSQL server as a MySQL server: the same
binary log, GTIDs, checks, first copy, MySQL port, undo and point-in-time
reads.

**Supported: tables whose columns use only MySQL's own types.** A table with a
column whose type an extension defines (`UUID` from `vsql_uuid`, `INET`,
`COMPLEX` and others) is left out: its changes are not recorded, it is not in
the copy, and undo and point-in-time reads refuse it. Every other table of the
server is recorded as usual. Such a value reaches DBTrail as raw bytes it
cannot turn back into the value, so DBTrail leaves the table out rather than
keep a wrong one. `server add` and `doctor` name each such table with every
such column and its type (the check "No column of an extension type"); the
web interface and the capture log name the table and its first such column.

An `ALTER TABLE` that adds such a column leaves the table out from then on:
the next update of the copy publishes every other table without it. One that
drops it brings the table back to capture from its next change, and the copy
counts it as a new table, read at the next full read the schedule allows
(`dbtrail snapshot run <name>` reads it now). Changes an earlier version of
DBTrail stored while the table had such a column are refused by undo and
point-in-time reads.

VillageSQL calls itself alpha.

## What was tested

VillageSQL 0.0.8 on its three code bases, from the published images:

| Code base | Image | `VERSION()` | `@@villagesql_server_version` |
|---|---|---|---|
| MySQL 8.4.11 | `villagesql/server:mysql-8.4_0.0.8` (also `latest`) | `8.4.11-villagesql-0.0.8` | `mysql-8.4_0.0.8` |
| Percona Server 8.4.11 | `villagesql/server:percona-8.4_0.0.8` | `8.4.11-villagesql-0.0.8` | `percona-8.4_0.0.8` |
| MySQL 9.7.2 | `villagesql/server:mysql-9.7_0.0.8` (also `mysql-9.7_latest`) | `9.7.2-villagesql-0.0.8` | `mysql-9.7_0.0.8` |

On each one, with an application writing all the time, DBTrail 0.168.0
installed by `install-server.sh` on the same machine:

- `server add`: every check passed (one optional tip, statement capture), with the source set up as for MySQL
  ([deployment.md](./deployment.md#2-source-mysql-requirements)):
  `binlog_format=ROW`, `binlog_row_image=FULL`, `gtid_mode=ON`,
  `binlog_row_metadata=FULL`, and the grants `server add --help` prints.
- Capture: an `ALTER TABLE` on two tables, and a restart of the server while
  the application wrote. Capture reconnected by GTID by itself. Every row the
  application saw committed after capture started is in the history once,
  and so is every delete: none missing, none extra.
- The first copy with mydumper, in each lock mode: `ftwrl` (the default
  outside RDS; on the two 8.4 bases mydumper also takes
  `LOCK INSTANCE FOR BACKUP`), `lock-all` (needs `LOCK TABLES` on the
  recorded databases), and `safe-no-lock`. Under constant writes
  `safe-no-lock` stopped on the two 8.4 bases rather than make a copy from
  several moments, which is what that mode is for; with writes paused it
  completed on all three.
- The copy: after a minute of inserts, updates and deletes, the copy alone
  (`<server>@copy`) was compared with the source row by row and column by
  column, on three tables of about 20,000 rows. It was the same on all three
  bases, both in fresh mode and after a scheduled update from the recorded
  changes. One difference in how values are printed: a JSON value changed
  after the first copy is printed without spaces (`{"n":14}` where MySQL
  prints `{"n": 14}`). It is the same JSON value.
- The MySQL port: with Engine Routing on, the port asks VillageSQL for the plan
  (`EXPLAIN FORMAT=JSON`; on the 9.7 base it first sets
  `explain_json_format_version = 1`), sends a lookup by key to VillageSQL and
  an expensive report to the copy (measured with
  `BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD=500`, because the test tables were
  small). `<server>@copy` reads the copy only.
- Undo and point-in-time reads: the undo SQL for deleted rows and an
  overwritten row, run on VillageSQL, put both tables back exactly as they
  were. One row and a whole table read with `_snapshot ... AS OF` had the
  rows and values the source had at that moment, except that a
  `DATETIME(6)` value comes back without its microseconds.
- The installer: with VillageSQL listening on 3306, `install-server.sh` put
  its own history store on 3316 and did not touch VillageSQL.

## How DBTrail shows it

DBTrail names it, instead of plain MySQL: "VillageSQL (8.4)" when the web
interface first reaches the address (before any login, both 8.4 bases look
the same), and "VillageSQL 0.0.8 on Percona Server 8.4.11" in the source
connection check that `server add`, `doctor` and the web interface run, read
from `@@villagesql_server_version`. `server add` says it is VillageSQL, and
that tables with a column of an extension-defined type are left out, before
its checks.
