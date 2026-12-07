# VillageSQL source

[VillageSQL](https://villagesql.com) is a fork of MySQL that adds an extension
framework. DBTrail records a VillageSQL server as a MySQL server: the same
binary log, GTIDs, checks, first copy, MySQL port, undo and point-in-time
reads.

**Supported: tables whose columns use only MySQL's own types.** A column whose
type an extension defines (`UUID` from `vsql_uuid`, `INET`, `COMPLEX` and
others) is not supported yet: its value reaches DBTrail as raw bytes, which
DBTrail does not record correctly. Keep such tables out of the databases
DBTrail records until [#3467](https://github.com/dbtrail/dbtrail/issues/3467)
is done.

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
  `safe-no-lock` stops, as it does on MySQL, rather than make a copy from
  several moments; with writes paused it completes.
- The MySQL port: the copy answers the same rows as the source, table by
  table. With Engine Routing on, the port asks VillageSQL for the plan
  (`EXPLAIN FORMAT=JSON`; on the 9.7 base it first sets
  `explain_json_format_version = 1`), sends a lookup by key to VillageSQL and
  an expensive report to the copy (measured with
  `BINTRAIL_CONSOLE_ROUTE_COST_THRESHOLD=500`, because the test tables were
  small). `<server>@copy` reads the copy only.
- Undo and point-in-time reads: the undo SQL for deleted rows and an
  overwritten row, run on VillageSQL, put both tables back exactly as they
  were. One row and a whole table read with `_snapshot ... AS OF` matched the
  state before the change.
- The installer: with VillageSQL listening on 3306, `install-server.sh` put
  its own history store on 3316 and did not touch VillageSQL.

## How DBTrail shows it

DBTrail names it, instead of plain MySQL: "VillageSQL (8.4)" when the web
interface first reaches the address (before any login, both 8.4 bases look
the same), and "VillageSQL 0.0.8 on Percona Server 8.4.11" in the source
connection check that `server add`, `doctor` and the web interface run, read
from `@@villagesql_server_version`. `server add` says it is VillageSQL, and
that columns of extension-defined types are not supported yet, before its
checks.
