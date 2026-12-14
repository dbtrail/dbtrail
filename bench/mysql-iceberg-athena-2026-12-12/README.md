# MySQL to Iceberg for Amazon Athena: how to repeat our test

These are the scripts behind the article
[How do I get my MySQL tables into Iceberg for Athena and keep them up to date?](https://blog.dbtrail.com/mysql-tables-to-iceberg-athena-up-to-date/).
They ran on December 12, 2026, in AWS us-west-2. Names of our own AWS resources are replaced
with variables. Set them before you run anything:

```
export BUCKET=<your S3 bucket>          # warehouse, dump files and Athena results
export WORKGROUP=<your Athena workgroup> # its results folder in $BUCKET
```

## What we ran on

| Part | What |
|---|---|
| Source | Amazon RDS for MySQL 8.4.13, `db.r7g.xlarge`, gp3 100 GB, one zone, no public access, automated backups on |
| DBTrail | Amazon EC2 `c7g.2xlarge` (8 vCPU, 16 GB), gp3 200 GB, Ubuntu 24.04 arm64, DBTrail 0.170.0 |
| Client | Amazon EC2 `c7g.4xlarge`, gp3 100 GB, Ubuntu 24.04 arm64: the application, the MySQL queries and DuckDB 2.0.1 |
| Catalog | AWS Glue Data Catalog, us-west-2 |
| Queries | Amazon Athena, engine version 3, one workgroup with results in `s3://$BUCKET/athena-results/` |

All three in one VPC and one security group that allows traffic only from itself. Both EC2
machines run with an instance profile whose policy is `iam-policy.json` (replace `<BUCKET>`
and `<ACCOUNT_ID>`; the last statement only lets `setup.sh` read the master password of the
RDS instance from AWS Secrets Manager). Each machine had, at boot:

```
apt-get install -y mysql-client python3-boto3 bc unzip
echo DO_NOT_TRACK=1 >> /etc/environment
mkdir -p /root/l2/logs /root/l2/out      # the scripts run from /root/l2
```

## Order of the runs (`main/`)

Every script starts with a comment that says what it does and its arguments.

1. Client and DBTrail machine: `setup.sh <rds endpoint> <secret arn> [client]` writes the
   `mysql` client settings and, on the client, installs DuckDB.
2. Client: `load.sh` loads 40 million orders and 800,000 customers into schema `lakeshop`.
   `mkapp.sh` writes the application's statements.
3. DBTrail machine: `install.sh` (the public installer), then `addserver.sh lakeshop`
   (DBTrail's MySQL user, `server add --no-forward` and the first copy).
4. DBTrail machine: `export.sh lakeshop <tag>` is the first export to Iceberg.
5. Client: `four.sh <tag> lakeshop mysql` runs the four questions (`q1.sql` to `q4.sql`, and
   `q3.athena.sql` and `q4.athena.sql` for Athena) in Athena and MySQL, and `md5.sh` hashes
   the rows. DBTrail machine: `fourport.sh <tag>` runs them on DBTrail's MySQL port.
6. Client: `app.sh <seconds> <tag>` writes (we ran it for 18 minutes) while, on the DBTrail
   machine, `exportloop.sh lakeshop <tag> 5m` exports every five minutes. `lag.py` and `afterexport.sh`
   read the newest order in MySQL and in Athena. `appstats.py` summarizes the rounds.
7. Client: `updel.sh change`, then one export, then `updel.sh check`.
8. Client: `dump.sh` is the alternative, a full dump to Parquet with DuckDB (`dump.sql`), the
   upload and one `CREATE EXTERNAL TABLE` per table, in the Athena database `lakedump`. Then `four.sh <tag> lakedump`.
9. The `ALTER TABLE` case runs on its own 1,000,000-row schema: `small.sh`, `smalldelta.sh`,
   `smallalter.sh`, `smallcheck.sh`.
10. `s3size.py` lists the bytes in the warehouse. `pscheck.sh` checks what `ps` shows while
    the loop runs.

## The compaction measurement (`compaction/`)

Run the same day on a separate setup: MySQL 8.0.46 from Ubuntu 24.04 on an EC2 `c7g.xlarge`
as the source (`load.sh` with the same loader, kept as `load_l2_original.sh`, and `users.sh`),
and DBTrail on a `c7g.2xlarge`. `install.sh` and `addserver.sh` set up DBTrail 0.170.0.
`build.sh 3495c96752972aa6a2f7516187731f956fb710f2` builds the export program from the
public repository at the commit that has the compaction fix later released in 0.171.0.
`delta.sh` writes one round, `exp.sh` exports it with compaction off, seven times, and
`compact.sh` then runs one export with `--compact-after 1`. `check.sh` gives the numbers
compared with Athena. `envfile.py` writes the connection settings that `exp.sh` reads.
With DBTrail 0.171.0 or later you can use `sudo dbtrail export iceberg ... --compact-after 1`
instead of `build.sh` and `exp.sh`.

## Notes

- Passwords are generated on the machines into files with mode 600 and are never printed.
  Log lines that name a password, token, secret or connection string were left out.
- Each test ran once.
- Amazon Athena, AWS Glue, Amazon S3, Amazon RDS, Amazon EC2 and AWS Secrets Manager are
  trademarks of Amazon.com, Inc. or its affiliates. DBTrail is not affiliated with AWS.
