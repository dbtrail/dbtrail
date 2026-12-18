# A PostgreSQL row as it was before a wrong UPDATE: how to repeat our test

These are the scripts behind the article
[Can PostgreSQL show a row as it was before a wrong UPDATE?](https://blog.dbtrail.com/time-travel-for-postgresql-one-select-vs-a-full-restore-vs-replaying-the-wal/).
They ran on December 17, 2026, in AWS us-west-2, with DBTrail 0.171.0. Names of our own AWS
resources are replaced with placeholders in angle brackets (`<vpc-id>`, `<subnet-in-az-b>`, ...).
Set them before you run anything.

## What we ran on

| Part | What |
|---|---|
| Source | Amazon RDS for PostgreSQL 17.12, `db.t4g.medium`, gp3 20 GB, one zone, automated backups kept 1 day, a parameter group with `rds.logical_replication=1` and `max_slot_wal_keep_size=10240` given at creation |
| DBTrail | Amazon EC2 `m7g.xlarge` (4 vCPU, 16 GB), gp3 40 GB, Ubuntu 24.04 arm64, DBTrail 0.171.0, Ubuntu's `psql` 16.16 |
| Restore | Amazon RDS point-in-time restore into a new `db.t4g.medium`, same subnet group, security group and parameter group |

Both in one VPC. Every resource carries the tag `Name=pg-time-travel-1217`.

## Order of the runs

Every script starts with a comment that says where it runs and what it needs.

1. `01-aws-create.sh` (from a machine with the AWS CLI): parameter group, subnet group, security
   groups, the RDS instance and the EC2 machine. The master password is made in AWS and kept in
   SSM Parameter Store; nothing prints it. `00-ec2-user-data.sh` is the EC2 machine's first boot.
2. `03-load-orders.sql` (as the RDS master user, database `shop`): 1,000,000 orders, about 600 of
   them paid within the last day, among them order 9001.
3. `02-install-dbtrail.sh` (DBTrail machine): the quickstart's install line, pinned to v0.171.0.
4. `04-connect-source.sh`: the quickstart's step 2 for RDS. The first `server add` prints the SQL
   block to paste; the script runs it and then `server add` again.
5. `05-first-copy.sh`: the first copy (`dbtrail snapshot run shop`).
6. `06-accident-and-as-of.sh`: the refund script with a WHERE that is too broad, then the row as
   it was through DBTrail's PostgreSQL port (`_snapshot` and `_flashback`, before and after).
7. `07-rds-point-in-time-restore.sh`: waits until RDS can restore to the moment before the UPDATE,
   restores into a new instance and reads order 9001 there.
8. `08-status-and-logs.sh`: the port's status and the services' log.
9. `09-aws-delete-and-verify.sh`: deletes everything and lists what is left.

The measurement made the AWS calls through the AWS API (boto3). The scripts give the same calls
as AWS CLI commands. Every DBTrail command ran with `DO_NOT_TRACK=1`, which turns off DBTrail's
telemetry.

Amazon RDS and Amazon EC2 are trademarks of Amazon.com, Inc. or its affiliates. DBTrail is not
affiliated with AWS.
