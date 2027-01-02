# Everything DBTrail does

## Reports

- A 225-second report in 8 seconds: [MySQL](https://www.dbtrail.com/docs/guides/query-with-a-mysql-client/routing/#numbers) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/reports-slow-the-primary/)
- Big reports at noon, application untouched: [MySQL](https://www.dbtrail.com/docs/guides/query-with-a-mysql-client/routing/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/forwarding/)
- Data seconds old, not last night's: [MySQL](https://www.dbtrail.com/docs/guides/query-with-a-mysql-client/routing/how-it-decides/#how-current) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/freshness/)
- `psql`, `mysql`, Metabase, Grafana, with only the port changed: [MySQL](https://www.dbtrail.com/docs/guides/dashboards/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/bi-tools/)
- A faster application, same code: [MySQL](https://www.dbtrail.com/docs/guides/query-with-a-mysql-client/routing/proxysql/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/proxy/)
- SQL in the browser: [How](console.md#sql-in-the-browser)
- 16 servers, one query: [MySQL](https://www.dbtrail.com/docs/guides/query-several-servers/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/several-servers/)
- Purge old rows, still report on them: [MySQL](https://www.dbtrail.com/docs/guides/reports-over-purged-rows/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/purged-rows/)

## Time travel

- Undo a `DELETE`: [MySQL](https://www.dbtrail.com/docs/guides/recovery/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#undo)
- See a row as it was yesterday at 14:30: [MySQL](https://www.dbtrail.com/docs/guides/recovery/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#see-a-row)
- Restore a table to the second: [MySQL](https://www.dbtrail.com/docs/guides/pitr/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#pitr)
- Every schema change, on record: [MySQL](https://www.dbtrail.com/docs/guides/schema-changes/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/schema-changes/)
- Test your restores before you need them: [MySQL](https://www.dbtrail.com/docs/guides/verify/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/recovery/#verify)

## AI

- Ask Claude what changed: [How](https://www.dbtrail.com/docs/claude/setup/)
- Let AI agents query, away from production: [MySQL](https://www.dbtrail.com/docs/guides/replica-for-ai-agents/)

## Yours

- Nothing to install in your database: [MySQL](https://www.dbtrail.com/docs/install/#prepare) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/install/)
- Hide tables and columns: [How](console.md#hiding-tables-and-columns-from-sql)
- Linux, Docker, Kubernetes: [MySQL](https://www.dbtrail.com/docs/install/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/install/)
- Amazon ECS: [MySQL](https://www.dbtrail.com/docs/guides/amazon-ecs/)
- Lose a Kubernetes node, not your history: [MySQL](https://www.dbtrail.com/docs/guides/kubernetes/#standby)
- DuckDB, Spark, Trino, Athena, Snowflake: [MySQL](https://www.dbtrail.com/docs/guides/export-to-iceberg/)
- Alerts when something breaks: [MySQL](https://www.dbtrail.com/docs/monitoring/alerts/) · [PostgreSQL](https://www.dbtrail.com/docs/postgresql/operate/#metrics)
- MongoDB, experimental: [How](https://www.dbtrail.com/docs/guides/mongodb/)
