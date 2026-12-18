#!/bin/bash
# Delete everything the test created, then prove nothing named pg-time-travel-1217 is left.
# The measurement ran these calls through the AWS API (boto3); same calls here as AWS CLI.
# Order matters: the instances first; the parameter group, subnet group and security
# groups can only go once no instance uses them.
set -u
N=pg-time-travel-1217
export AWS_REGION=us-west-2
BUCKET=<bucket-used-to-copy-results>

aws ec2 terminate-instances --instance-ids <dbtrail-instance-id>
aws rds delete-db-instance --db-instance-identifier $N --skip-final-snapshot --delete-automated-backups
# (the restored instance was deleted the same way right after its row was read)
aws ssm delete-parameter --name /$N/master
aws s3 rm --recursive s3://$BUCKET/$N/

aws rds wait db-instance-deleted --db-instance-identifier $N
aws rds delete-db-parameter-group --db-parameter-group-name $N
aws rds delete-db-subnet-group --db-subnet-group-name $N
aws ec2 wait instance-terminated --instance-ids <dbtrail-instance-id>
for g in $N-rds $N-ec2; do
  aws ec2 delete-security-group --group-id "$(aws ec2 describe-security-groups --filters Name=group-name,Values=$g --query 'SecurityGroups[0].GroupId' --output text)"
done

# Proof: every line should print nothing (the EC2 shows as "terminated" for about an hour).
aws rds describe-db-instances --query "DBInstances[?contains(DBInstanceIdentifier,'$N')].DBInstanceIdentifier"
aws rds describe-db-snapshots --snapshot-type automated --query "DBSnapshots[?contains(DBSnapshotIdentifier,'$N')].DBSnapshotIdentifier"
aws rds describe-db-snapshots --snapshot-type manual --query "DBSnapshots[?contains(DBSnapshotIdentifier,'$N')].DBSnapshotIdentifier"
aws rds describe-db-instance-automated-backups --query "DBInstanceAutomatedBackups[?contains(DBInstanceIdentifier,'$N')].DBInstanceIdentifier"
aws rds describe-db-parameter-groups --query "DBParameterGroups[?contains(DBParameterGroupName,'$N')].DBParameterGroupName"
aws rds describe-db-subnet-groups --query "DBSubnetGroups[?contains(DBSubnetGroupName,'$N')].DBSubnetGroupName"
aws ec2 describe-instances --filters Name=tag:Name,Values=$N --query 'Reservations[].Instances[].[InstanceId,State.Name]'
aws ec2 describe-volumes --filters Name=tag:Name,Values=$N --query 'Volumes[].VolumeId'
aws ec2 describe-security-groups --filters "Name=group-name,Values=$N*" --query 'SecurityGroups[].GroupId'
aws ssm describe-parameters --parameter-filters "Key=Name,Option=BeginsWith,Values=/$N" --query 'Parameters[].Name'
aws s3 ls s3://$BUCKET/$N/
