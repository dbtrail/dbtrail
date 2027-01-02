<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/dbtrailheader-dark.png">
  <img src="docs/img/dbtrailheader-light.png" alt="Heavy reports, from minutes to seconds. Your reports run on a columnar copy that DBTrail keeps up to date, not on your server. Connect with the client you already use. For PostgreSQL 15 to 18, RDS and Aurora; for MySQL 8.0+, RDS, Aurora, Percona and MariaDB." width="760">
</picture>

**DBTrail is a copy of your database made for reports.**<br>
It stays seconds behind and remembers every change.

**Install: [PostgreSQL](#postgresql) · [MySQL and MariaDB](#mysql-and-mariadb)**

[![Release](https://img.shields.io/github/v/release/dbtrail/dbtrail)](https://github.com/dbtrail/dbtrail/releases/latest)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![CI](https://github.com/dbtrail/dbtrail/actions/workflows/ci.yml/badge.svg)](https://github.com/dbtrail/dbtrail/actions)
[![Ask DeepWiki](https://img.shields.io/badge/Ask-DeepWiki-blue)](https://deepwiki.com/dbtrail/dbtrail)

</div>

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/readme-where-dark.png">
  <img src="docs/img/readme-where-light.png" alt="Your database sends its changes to DBTrail, a copy made for reports, seconds behind. Metabase, Grafana, psql, mysql and Claude ask DBTrail, not your database." width="760">
</picture>
</p>

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/readme-speed-dark.png">
  <img src="docs/img/readme-speed-light.png" alt="The same report on the same data, 4 CPUs each: 225 seconds on a MySQL replica, 7.9 seconds on DBTrail." width="760">
</picture>
</p>

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/readme-undo-dark.png">
  <img src="docs/img/readme-undo-light.png" alt="A DELETE removed two rows at 14:31. At 14:33 they are back: DBTrail writes the SQL, you run it." width="760">
</picture>
</p>

## Features

- PostgreSQL, MySQL and MariaDB
- Works with the tools you have: only the port changes
- Any row, any table, as it was yesterday at 14:30
- One query over 16 servers
- Purged rows still count in reports
- Linux, Docker or Kubernetes
- Nothing to install in your database
- Free and open source

[All of them](docs/features.md)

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
