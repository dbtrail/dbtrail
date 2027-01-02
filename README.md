<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/dbtrailheader-dark.png">
  <img src="docs/img/dbtrailheader-light.png" alt="Heavy reports, from minutes to seconds. Your reports run on a columnar copy that DBTrail keeps up to date, not on your server. Connect with the client you already use. For PostgreSQL 15 to 18, RDS and Aurora; for MySQL 8.0+, RDS, Aurora, Percona and MariaDB." width="760">
</picture>

[![Release](https://img.shields.io/github/v/release/dbtrail/dbtrail)](https://github.com/dbtrail/dbtrail/releases/latest)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![CI](https://github.com/dbtrail/dbtrail/actions/workflows/ci.yml/badge.svg)](https://github.com/dbtrail/dbtrail/actions)
[![Ask DeepWiki](https://img.shields.io/badge/Ask-DeepWiki-blue)](https://deepwiki.com/dbtrail/dbtrail)

</div>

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

## What you get

- A 225-second report in 8 seconds
- 16 servers, one query
- Undo a `DELETE`
- Any row as it was yesterday at 14:30
- Purge old rows, still report on them
- Ask Claude what changed
- Metabase, Grafana, `psql`, `mysql`. Only the port changes

**[Everything it does →](docs/features.md)**

---

Not a backup. Limits: [PostgreSQL](https://www.dbtrail.com/docs/postgresql/limitations/) · [MySQL](https://www.dbtrail.com/docs/limitations/)

Your data stays with you. Usage statistics: [what is sent](docs/TELEMETRY.md), `bintrail telemetry off` to stop. [Privacy](PRIVACY.md)

[Docs](https://www.dbtrail.com/docs/) · [30-second demo](docs/demo.md) · [Reference](docs/) · [Support](docs/SUPPORT.md) · [Contributing](.github/CONTRIBUTING.md) · [Managed service](https://dbtrail.com) · [Apache-2.0](LICENSE)
