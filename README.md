<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/dbtrailheader-dark.png">
  <img src="docs/img/dbtrailheader-light.png" alt="Heavy reports, from minutes to seconds. Your reports run on a columnar copy that DBTrail keeps up to date, not on your server. Connect with the client you already use. For PostgreSQL 15 to 18, RDS and Aurora; for MySQL 8.0+, RDS, Aurora, Percona and MariaDB." width="100%">
</picture>

**DBTrail is an open source replica built for reports: heavy PostgreSQL and MySQL queries come back in seconds, without touching production.**

**Install it: [PostgreSQL →](#postgresql)** &nbsp;&nbsp; **[MySQL and MariaDB →](#mysql-and-mariadb)**

[![Release](https://img.shields.io/github/v/release/dbtrail/dbtrail)](https://github.com/dbtrail/dbtrail/releases/latest)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![CI](https://github.com/dbtrail/dbtrail/actions/workflows/ci.yml/badge.svg)](https://github.com/dbtrail/dbtrail/actions)
[![Ask DeepWiki](https://img.shields.io/badge/Ask-DeepWiki-blue)](https://deepwiki.com/dbtrail/dbtrail)

[Website](https://dbtrail.com) · [Quick Start](https://www.dbtrail.com/docs/quickstart/) · [Docs](https://www.dbtrail.com/docs/) · [Blog](https://blog.dbtrail.com)

</div>

## What you can do

### Get answers now

- **From 225 seconds to 8.** Our heaviest test report, on MySQL. On PostgreSQL, from 42 to 7. <sub>[MySQL](https://www.dbtrail.com/docs/guides/query-with-a-mysql-client/routing/#numbers) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/reports-slow-the-primary/)</sub>
- **Run the big report at noon.** Your application won't feel it. <sub>[MySQL](https://www.dbtrail.com/docs/guides/query-with-a-mysql-client/routing/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/forwarding/)</sub>
- **Count the sale from a few seconds ago.** It is already in the report. <sub>[MySQL](https://www.dbtrail.com/docs/guides/query-with-a-mysql-client/routing/how-it-decides/#how-current) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/freshness/)</sub>
- **Keep your tools.** `psql`, `mysql`, Metabase, Grafana, your own application. <sub>[MySQL](https://www.dbtrail.com/docs/guides/dashboards/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/bi-tools/)</sub>
- **Make your application faster.** Without touching its code. <sub>[MySQL](https://www.dbtrail.com/docs/guides/query-with-a-mysql-client/routing/proxysql/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/proxy/)</sub>
- **Ask from your browser.** No client to install. <sub>[How](docs/console.md#sql-in-the-browser)</sub>
- **Ask 16 servers one question.** Get one answer. <sub>[MySQL](https://www.dbtrail.com/docs/guides/query-several-servers/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/several-servers/)</sub>
- **Delete old rows, keep them in your reports.** <sub>[MySQL](https://www.dbtrail.com/docs/guides/reports-over-purged-rows/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/purged-rows/)</sub>

### Go back in time

- **Undo a wrong `DELETE`.** Only the rows you lost come back. <sub>[MySQL](https://www.dbtrail.com/docs/guides/recovery/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#undo)</sub>
- **See a row as it was yesterday at 14:30.** <sub>[MySQL](https://www.dbtrail.com/docs/guides/recovery/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#see-a-row)</sub>
- **Get a whole table back as it was.** You pick the second. <sub>[MySQL](https://www.dbtrail.com/docs/guides/pitr/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#pitr)</sub>
- **Know what changed.** Every row, every table, and when. <sub>[MySQL](https://www.dbtrail.com/docs/guides/schema-changes/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/schema-changes/)</sub>
- **Know today that you can restore tomorrow.** <sub>[MySQL](https://www.dbtrail.com/docs/guides/verify/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#verify)</sub>

### Put AI on your data

- **Ask Claude what was deleted in the last hour.** And get the SQL that puts it back. <sub>[How](https://www.dbtrail.com/docs/claude/setup/)</sub>
- **Let AI agents ask anything.** Your production database never hears them. <sub>[MySQL](https://www.dbtrail.com/docs/guides/replica-for-ai-agents/)</sub>

### Keep it yours

- **Nothing to install in your database.** Nothing to migrate. <sub>[MySQL](https://www.dbtrail.com/docs/install/#prepare) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/install/)</sub>
- **Let the team ask, hide the salaries.** You choose the tables and columns nobody sees. <sub>[How](docs/console.md#hiding-tables-and-columns-from-sql)</sub>
- **Run it where you run everything.** Linux, Docker, Kubernetes. With MySQL, Amazon ECS too. <sub>[MySQL](https://www.dbtrail.com/docs/install/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/install/)</sub>
- **Lose a Kubernetes node.** Not your history. <sub>[MySQL](https://www.dbtrail.com/docs/guides/kubernetes/#standby)</sub>
- **Open your data anywhere.** DuckDB, Spark, Trino, Athena, Snowflake. <sub>[MySQL](https://www.dbtrail.com/docs/guides/export-to-iceberg/)</sub>
- **Hear about a problem first.** Alerts in the monitoring you already have. <sub>[MySQL](https://www.dbtrail.com/docs/monitoring/alerts/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/operate/#metrics)</sub>

## PostgreSQL

On a Linux server:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo DBTRAIL_FOR=postgres sh
```

Or with Docker:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-postgres.sh | sh
```

Now connect your database and run your first report: **[three more steps to paste →](https://www.dbtrail.com/docs/postgresql/quickstart/#connect)**

PostgreSQL 15 to 18, Amazon RDS and Aurora.

## MySQL and MariaDB

On a Linux server:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo sh
```

Or with Docker:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install.sh | sh
```

Now connect your database and run your first report: **[three more steps to paste →](https://www.dbtrail.com/docs/quickstart/#connect)**

MySQL and Percona Server 8.0, 8.4 and 9.7, MariaDB 10.11 and newer, Amazon RDS and Aurora, [VillageSQL](docs/villagesql.md).

MongoDB is [experimental](https://www.dbtrail.com/docs/guides/mongodb/).

## Before production

- Keep your backups and your replicas. DBTrail is neither.
- History starts the day you install it. Without an S3 bucket it keeps the last 48 hours.
- Each installation serves PostgreSQL, or MySQL and MariaDB. Not both.

The rest: limits with [MySQL](https://www.dbtrail.com/docs/limitations/) and with [PostgreSQL](https://www.dbtrail.com/docs/postgresql/limitations/).

## Privacy

DBTrail runs on your machines and sends us none of your data: no rows, no
names, no queries. Release builds do report which command ran and whether it
worked. `bintrail telemetry off` turns that off.
[Every field it sends](docs/TELEMETRY.md) · [Privacy policy](PRIVACY.md)

## More

[Docs](https://www.dbtrail.com/docs/) · [Demo in 30 seconds](docs/demo.md) · [Command line and operator reference](docs/) · [Support](docs/SUPPORT.md) · [Contributing](.github/CONTRIBUTING.md)

Built by Daniel Guzman-Burgos, former MySQL Technical Lead at Percona.
Free for any use, including commercial: [Apache-2.0](LICENSE).
Want it operated for you? [dbtrail.com](https://dbtrail.com)
