#!/bin/bash
# The fair alternative: RDS point-in-time restore of the source to a moment
# just before the UPDATE, into a new instance of the same class, then read row 9001 there.
# The measurement ran these calls through the AWS API (boto3); same calls here as AWS CLI.
set -eu
N=pg-time-travel-1217
T_BEFORE='<t_before_utc, e.g. 2026-12-17T22:00:00Z>'   # from 06-times.txt
RDS_SG=<rds-security-group-id>

# RDS can only restore up to LatestRestorableTime, which trails now by about 5 minutes.
# Wait until it passes T_BEFORE (this wait is part of the real cost).
until [ "$(aws rds describe-db-instances --db-instance-identifier $N \
          --query 'DBInstances[0].LatestRestorableTime' --output text)" \> "$T_BEFORE" ]; do sleep 15; done
aws rds describe-db-instances --db-instance-identifier $N \
  --query 'DBInstances[0].[EarliestRestorableTime,LatestRestorableTime]'

start=$(date +%s)
aws rds restore-db-instance-to-point-in-time --source-db-instance-identifier $N \
  --target-db-instance-identifier $N-restored --restore-time "$T_BEFORE" \
  --db-instance-class db.t4g.medium --no-multi-az --availability-zone us-west-2b \
  --db-subnet-group-name $N --vpc-security-group-ids $RDS_SG --db-parameter-group-name $N \
  --no-publicly-accessible --tags Key=Name,Value=$N
aws rds wait db-instance-available --db-instance-identifier $N-restored
echo "restore_seconds=$(( $(date +%s) - start ))"

# On the DBTrail machine (it reaches the restored instance through the same group):
#   PGHOST=<restored-rds-host> PGDATABASE=shop PGUSER=postgres psql -X -e \
#     -c '\timing on' -c 'SELECT id, customer, amount, status FROM orders WHERE id = 9001'

aws rds delete-db-instance --db-instance-identifier $N-restored \
  --skip-final-snapshot --delete-automated-backups
