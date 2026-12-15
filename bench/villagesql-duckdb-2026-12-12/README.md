# VillageSQL and DuckDB: the test scripts (December 12, 2026)

These are the scripts behind the article "What are the two ways to use DuckDB with VillageSQL, and what does each cost?". The article compares two ways to run reports with DuckDB on VillageSQL tables:

- **vsql_duckdb**, an extension that runs DuckDB inside the VillageSQL server. It reads files, so the scripts first export the tables to Parquet.
- **DBTrail**, which reads VillageSQL's binary log and keeps a replica on a second machine, where DuckDB runs.

They also run the same reports directly on InnoDB, and the application alone, as a baseline.

The scripts are the ones that ran, with comments and messages translated to English. Private addresses are now variables. Logs and raw results are not included.

## The three tests

Each test used new machines. All three ran on December 12, 2026, in the Amazon Web Services (AWS) region us-west-2.

| Folder | What it tested |
|---|---|
| `test1-8core/` | The terminal output in the article. VillageSQL on 8 cores. Reports on InnoDB, with vsql_duckdb, and through DBTrail. It also covers the extension types (UUID, INET) and which tables each way can read. |
| `test2-fresh-and-fast/` | Most of the numbers in the article. VillageSQL on 8 cores. DBTrail in its two modes, fresh and fast, two runs of each. All report sessions ran from a third machine, over the network. |
| `test3-4core/` | VillageSQL on 4 cores with a 4 GB buffer pool. Batches b and c ran twice. |

Test 1 also has a memory test (`vsql/13_memory.sh`, `dbtrail/d11_memory.sh`) and a replica lag check (`dbtrail/c_*.sh`). The article does not use their results. We kept them so the scripts are complete.

## Machines

All machines ran Ubuntu 24.04 on Amazon Elastic Compute Cloud (Amazon EC2), with `DO_NOT_TRACK=1` set.

| Role | Folder | Instance | Details |
|---|---|---|---|
| VillageSQL | `vsql/` | c7i.2xlarge (x86, 8 vCPU, 16 GB) in tests 1 and 2. c7i.xlarge (x86, 4 vCPU, 8 GB) in test 3. | VillageSQL 8.4.11-villagesql-0.0.8, installed with the official installer (prebuilt). `innodb_buffer_pool_size` 8 GB (4 GB in test 3), `innodb_redo_log_capacity` 4 GB. gp3 disk, 150 GB, 4,000 IOPS, 300 MB/s. |
| DBTrail | `dbtrail/` | c7g.2xlarge (Arm, 8 vCPU, 16 GB) | DBTrail 0.170.0, installed with the public `install-server.sh`. gp3 disk, 100 GB. |
| Build and client | `build/` | c7i.8xlarge (x86, 32 vCPU) | Compiled vsql_duckdb 0.0.6 (DuckDB v2.0.1) and served the `.veb` file over HTTP. Ran the application and the vsql_duckdb report sessions. In test 2 it ran every report session. gp3 disk, 80 GB. |

The three machines were in one private network. A security group let only the three of them reach each other.

`install-server.sh` installs the newest DBTrail release. On that day it was 0.170.0.

## Before you run them

On each machine, the scripts work in `/root/v4` and run as root. Copy the files from that machine's folder into `/root/v4`. Also copy `r1.sql`, `r2.sql`, `d1.sql` and `d2.sql` from `vsql/` into `/root/v4` on all three machines. The report sessions read them.

Set these variables in the shell before you run the scripts:

| Variable | Where | What it is |
|---|---|---|
| `SOURCE_HOST` | build and DBTrail machines | Private address of the VillageSQL machine |
| `BUILD_HOST` | VillageSQL machine | Private address of the build machine, which serves `vsql_duckdb.veb` on port 8000 |
| `DBTRAIL_HOST` | build machine, test 2 only | Private address of the DBTrail machine. It goes in `port.cnf`, see test 2 below. |

For example: `export SOURCE_HOST=<address>`.

Passwords are never in these files. `vsql/02_restart_tuned.sh` creates them on the VillageSQL machine. `vsql/03_pw_serve.sh`, `build/b0_pw_get.sh` and `dbtrail/d0_pw_get.sh` send them to the other two machines with `nc`, inside the private network. That was our test method. Use your own way to share credentials.

Some scripts take a start time `T0` in Unix seconds. The three machines start their part at that same second, so the steps line up.

`mkclean.sh` does not measure anything. It copies a log without the lines that name passwords or tokens, so the log can leave the machine.

## Test 1: order of the steps

The prefixes show the order on each machine. Steps on different machines ran at about the same time when they share a number.

1. build: `b1_build_duckdb_ext.sh`
2. VillageSQL: `01_install_vsql.sh`, `02_restart_tuned.sh`, `03_pw_serve.sh`, `load.sh small 200 1 100`, `04_reports_direct.sh small _small`
3. DBTrail: `d1_install_dbtrail.sh`, then `d0_pw_get.sh`, `d2_add.sh small small`, `d3_reports_port.sh small _small`
4. build: `b0_pw_get.sh`, `mkapp.sh`
5. VillageSQL: `load.sh shop 200 20 250`, `04_reports_direct.sh shop`, `09_duckdb_install.sh`
6. All three, the small test: `drv_vsql.sh`, `drv_dbtrail.sh` and `drv_build.sh`, each with `<T0> small _small 20 60 30`
7. VillageSQL: `04_reports_direct.sh shop _during_copy`. At the same time, DBTrail: `chain3.sh <unix_second>`. It adds `shop` and takes its first copy, waits for the small test to end, runs `dD_tail.sh small`, removes the server `small`, and runs `d3_reports_port.sh shop`.
8. All three, the long run: `drv_vsql.sh`, `drv_dbtrail.sh` and `drv_build.sh`, each with `<T0> shop '' 60 340 300`
9. DBTrail: `dD_tail.sh shop`
10. Extension types. VillageSQL: `e06_ext_setup.sh`. DBTrail: `d2_add.sh ext ext`, `d2_add.sh ctl ctl`, `d5_ext_port.sh 1_first_copy`. VillageSQL: `e07_ext_dml.sh`. DBTrail: `d5_ext_port.sh 2_after_dml`, `d6_ext_more.sh`, `dx_index_web.sh a`, `d6b_ext_history.sh`. VillageSQL: `e08_ext_uuid_pk.sh`. DBTrail: `d7_after_uuid_pk.sh a '<time>'`
11. DBTrail, replica lag: `c_run.sh`, then `c_x.sh fin`, `dx_index_web.sh b`, `d7_after_uuid_pk.sh b '<time>'`, `dj_journal.sh '<time>'`, `dD_tail.sh fin`

In the long run, counted from `T0`:

| Second | Step |
|---|---|
| 0 | The application alone |
| 70 | A test export, and single reports with vsql_duckdb |
| 130 | Batch a: reports on InnoDB. At 154 s, `d9_reports_copy_only.sh` |
| 490 | Batch b: reports with vsql_duckdb. The export runs 15 s after the batch starts. |
| 875 | Age of the data vsql_duckdb read in batch b |
| 885 | Batch c: reports through DBTrail |
| 1,245 | Memory test with vsql_duckdb |
| 1,405 | Memory test through DBTrail |

`d6b_ext_history.sh` has the clock time of our run written in it (`2026-12-12 14:00:00`). The `'<time>'` arguments also took clock times from our run. Change them for yours.

## Test 2: order of the steps

Test 2 used the scripts of test 1 for setup. The new scripts start with `y_`. `build/y_batch.sh` runs one batch from the build machine. Its types are `alone` (no reports), `b` (vsql_duckdb), `c` (DBTrail port as `shop`, in whichever mode is set) and `e` (DBTrail port as `shop@copy`, the replica only).

Two steps were commands, not scripts:

- On the DBTrail machine, the port listened on all addresses, so the build machine could reach it:

  ```
  echo 'BINTRAIL_ROUTER_LISTEN=0.0.0.0:3309' >> /etc/bintrail/bintrail-console.env
  systemctl restart bintrail-router
  ```

- The build machine needs `/root/v4/port.cnf`. It is a copy of `/root/.config/dbtrail/port.cnf` from the DBTrail machine, with only the `host=` line changed to `DBTRAIL_HOST`. We sent it over the private network with `nc` and never printed it.

The order:

1. build: `b1_build_duckdb_ext.sh`. DBTrail: `d1_install_dbtrail.sh`. VillageSQL: `01_install_vsql.sh`, `02_restart_tuned.sh`, `load.sh small 200 1 100`, `load.sh shop 200 20 250`, `04_reports_direct.sh small _small`, `04_reports_direct.sh shop`
2. All three: `03_pw_serve.sh`, `d0_pw_get.sh`, `b0_pw_get.sh`, `mkapp.sh`. DBTrail: `d2_add.sh small small`
3. DBTrail: the port listens on `0.0.0.0:3309`. The build machine gets `port.cnf`.
4. Small test, single reports: `09_duckdb_install.sh`, `10_export.sh test_small small`, `11_reports_duckdb.sh small _small`, `y_singles.sh small_fresh small`, `y_singles_duck.sh small small`, `y_mode.sh small show small_0`
5. Small test, short batches on the database `small` (application 40 to 45 s, reports 12 s): `b_small`, then `c_small` (fresh), `y_mode.sh small fast`, `y_singles.sh small_fast`, `d_small` (fast), `e_small` (fast, as `@copy`), `y_mode.sh small fresh`, `y_singles.sh small_fresh2`. Our notes give the labels and lengths of these batches, not every argument.
6. VillageSQL and build: `10_export.sh test shop`, `11_reports_duckdb.sh shop`, `y_singles_duck.sh shop shop`
7. DBTrail: `dbtrail server remove small --yes`, then `d2_add.sh shop shop`
8. DBTrail and build: `y_mode.sh shop show shop_0`, `y_singles.sh shop_fresh`, `y_mode.sh shop fast shop_fast`, `y_singles.sh shop_fast`, `y_mode.sh shop fresh shop_fresh`
9. The application alone. build: `y_batch.sh alone alone 340 0 0`. VillageSQL: `y_origin.sh <T0> alone alone 342`
10. vsql_duckdb. build: `y_batch.sh b b 365 45 300`. VillageSQL: `y_origin.sh <T0> b b 367`
11. Five DBTrail batches, in this order:

| Label | Mode set before it | build | VillageSQL | DBTrail |
|---|---|---|---|---|
| c1 | fresh (`y_mode.sh shop show pre_c1`) | `y_batch.sh c c1 365 45 300` | `y_origin.sh <T0> c1 c 367` | `y_dbt.sh <T0> c1 367 shop` |
| d1 | fast (`y_mode.sh shop fast pre_d1`) | `y_batch.sh c d1 365 45 300` | `y_origin.sh <T0> d1 c 367` | `y_dbt.sh <T0> d1 367 shop` |
| d2 | fast (`y_mode.sh shop show pre_d2`) | `y_batch.sh c d2 365 45 300` | `y_origin.sh <T0> d2 c 367` | `y_dbt.sh <T0> d2 367 shop` |
| c2 | fresh (`y_mode.sh shop fresh pre_c2`) | `y_batch.sh c c2 365 45 300` | `y_origin.sh <T0> c2 c 367` | `y_dbt.sh <T0> c2 367 shop` |
| e | fast (`y_mode.sh shop fast pre_e`) | `y_batch.sh e e 365 45 300` | `y_origin.sh <T0> e c 367` | `y_dbt.sh <T0> e 367 shop` |

Our notes record the arguments of batch c1 in full. For d1, d2, c2 and e they record only the label, so the arguments in those rows follow c1.

Before each of these batches, the build machine ran `y_singles.sh pre_<label>`.

12. DBTrail: `y_mode.sh shop fresh fin`. Then `y_win.sh <label> <first report> <last report>` on each batch, and `mkclean.sh` on the logs.

Each DBTrail batch started at a fixed time. DBTrail rewrites the replica files every 5 minutes. The application started 15 s before a refresh, and the reports 45 s after the application. The mode changed 240 s before the refresh, and the `pre_` single reports ran 220 s before it.

## Test 3: order of the steps

Test 3 used the scripts of test 1. Only `vsql/02_restart_tuned.sh` changed: the buffer pool is 4 GB. The new scripts start with `x_`. They take samples next to the test, repeat batches b and c, or summarize logs. They do not change any measurement.

1. VillageSQL: `01_install_vsql.sh`, `02_restart_tuned.sh`, `load.sh small 200 1 100`, `load.sh shop 200 20 250`, `04_reports_direct.sh small _small`, `04_reports_direct.sh shop`
2. build: `b1_build_duckdb_ext.sh`. DBTrail: `d1_install_dbtrail.sh`
3. VillageSQL: `03_pw_serve.sh`. DBTrail: `d0_pw_get.sh`, `d2_add.sh small small`, `d3_reports_port.sh small _small`. build: `b0_pw_get.sh`, `mkapp.sh`
4. VillageSQL: `09_duckdb_install.sh`
5. All three, the small test: `drv_vsql.sh`, `drv_dbtrail.sh` and `drv_build.sh` with `<T0> small _small 20 40 10`. Next to them, VillageSQL: `x_guard.sh <T0> _small 20 40 10`, and DBTrail: `x_guard_d.sh <T0> _small 20 40 10`
6. DBTrail: `x_chain_shop.sh`. At the same time, VillageSQL: `04_reports_direct.sh shop _during_copy`
7. All three, the long run: the same three with `<T0> shop '' 340 340 300`, plus `x_guard.sh <T0> '' 340 340 300` and `x_guard_d.sh <T0> '' 340 340 300`
8. All three, the repeat of batches b and c: `x_rep_vsql.sh <T0> _r2`, `x_rep_build.sh <T0> _r2`, `x_rep_dbtrail.sh <T0> _r2`
9. Summaries: `x_app.sh`, `x_win_d.sh` and `x_win.sh` on each batch, `dD_tail.sh fin`. `x_bufferpool.sh` was pasted into the terminal by hand at the end.

`x_guard.sh` and `x_guard_d.sh` stop the run after batch c, so test 3 has no memory test.

In the long run, counted from `T0`:

| Second | Step |
|---|---|
| 0 | The application alone, for 340 s |
| 350 | A test export, and single reports with vsql_duckdb |
| 410 | Batch a: reports on InnoDB. At 434 s, `d9_reports_copy_only.sh` |
| 770 | Batch b: reports with vsql_duckdb |
| 1,155 | Age of the data vsql_duckdb read in batch b |
| 1,165 | Batch c: reports through DBTrail |
| 1,505 | End |

In the repeat, counted from its own `T0`: batch b at 0 s, age of batch b at 385 s, batch c at 395 s.

## Notes

- `vsql/e06_ext_setup.sh`, `vsql/e07_ext_dml.sh` and `dbtrail/c_run.sh` insert addresses such as `192.168.1.10` and `10.0.0.7` into an INET column. They are test data, not machine addresses.
- In test 1 some comments and messages say "part C" or "part D". Part C is the replica lag check. Part D is a look at the DBTrail service log.

Each test ran once.

Amazon EC2 is a trademark of Amazon.com, Inc. or its affiliates. DBTrail is not affiliated with AWS. VillageSQL and vsql_duckdb are the work of the VillageSQL project.
