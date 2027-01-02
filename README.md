<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/dbtrailheader-dark.png">
  <img src="docs/img/dbtrailheader-light.png" alt="Heavy reports, from minutes to seconds. Your reports run on a columnar copy that DBTrail keeps up to date, not on your server. Connect with the client you already use. For PostgreSQL 15 to 18, RDS and Aurora; for MySQL 8.0+, RDS, Aurora, Percona and MariaDB." width="760">
</picture>

**DBTrail is a replica of your MySQL or PostgreSQL that runs on DuckDB.**

**Install: [PostgreSQL](#postgresql) · [MySQL and MariaDB](#mysql-and-mariadb)**

[![Release](https://img.shields.io/github/v/release/dbtrail/dbtrail)](https://github.com/dbtrail/dbtrail/releases/latest)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![CI](https://github.com/dbtrail/dbtrail/actions/workflows/ci.yml/badge.svg)](https://github.com/dbtrail/dbtrail/actions)
[![Ask DeepWiki](https://img.shields.io/badge/Ask-DeepWiki-blue)](https://deepwiki.com/dbtrail/dbtrail)

</div>

Like any replica, it follows your primary. Unlike the others, it is an analytical database:

- **Faster reports.** Heavy queries usually finish sooner than on the primary or a normal replica.
- **Zero-ETL.** No connector, no pipeline.
- **Near real time.** Usually seconds behind.
- **Same client.** Connect with `mysql`, `psql` or your BI tool, as you would to any replica.
- **Time travel, row by row.** See or undo one row. Point-in-time recovery brings back a whole server.

Free and open source. [Everything it does](docs/features.md)

## PostgreSQL

Linux:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo DBTRAIL_FOR=postgres sh
```

Docker:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-postgres.sh | sh
```

**[Connect your database →](https://www.dbtrail.com/docs/postgresql/quickstart/#connect)** &nbsp; 15 to 18 · RDS · Aurora

## MySQL and MariaDB

Linux:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install-server.sh | sudo sh
```

Docker:

```sh
curl -fsSL https://raw.githubusercontent.com/dbtrail/dbtrail/main/install.sh | sh
```

**[Connect your database →](https://www.dbtrail.com/docs/quickstart/#connect)** &nbsp; MySQL and Percona 8.0, 8.4, 9.7 · MariaDB 10.11+ · RDS · Aurora

## How do I...

- connect Metabase or Grafana? [PostgreSQL](https://www.dbtrail.com/docs/postgresql/bi-tools/) · [MySQL](https://www.dbtrail.com/docs/guides/dashboards/)
- undo a `DELETE`? [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#undo) · [MySQL](https://www.dbtrail.com/docs/guides/recovery/)
- query several servers? [PostgreSQL](https://www.dbtrail.com/docs/postgresql/several-servers/) · [MySQL](https://www.dbtrail.com/docs/guides/query-several-servers/)
- ask Claude? [Here](https://www.dbtrail.com/docs/claude/setup/)
- try it without my database? [Here](docs/demo.md)
- know its limits? [PostgreSQL](https://www.dbtrail.com/docs/postgresql/limitations/) · [MySQL](https://www.dbtrail.com/docs/limitations/)

---

Keep your backups: DBTrail is not one. Your data stays with you. Usage statistics: [what is sent](docs/TELEMETRY.md), `bintrail telemetry off` to stop. [Privacy](PRIVACY.md)

[Docs](https://www.dbtrail.com/docs/) · [Reference](docs/) · [Support](docs/SUPPORT.md) · [Contributing](.github/CONTRIBUTING.md) · [Managed service](https://dbtrail.com) · [Apache-2.0](LICENSE)
