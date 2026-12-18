#!/bin/bash
# The AWS side, as AWS CLI commands. The measurement ran the same calls through
# the AWS API (boto3); these lines are their equivalent, with placeholders.
# Region us-west-2. Every resource carries the tag Name=pg-time-travel-1217.
set -eu
N=pg-time-travel-1217
VPC=<vpc-id>
SUBNET_A=<subnet-in-az-b>          # the EC2 and the RDS instance share this AZ
SUBNET_B=<subnet-in-az-c>
TAGS="Key=Name,Value=$N"

# The master password: made in AWS, kept as a SecureString, never printed.
aws ssm put-parameter --name "/$N/master" --type SecureString --tags "$TAGS" \
  --value "$(aws secretsmanager get-random-password --password-length 32 --exclude-punctuation --query RandomPassword --output text)"

# Parameter group: the two lines of https://www.dbtrail.com/docs/postgresql/managed
# Given to the instance when it is created, so no reboot is needed.
aws rds create-db-parameter-group --db-parameter-group-name $N \
  --db-parameter-group-family postgres17 --description "DBTrail: logical replication" --tags "$TAGS"
aws rds modify-db-parameter-group --db-parameter-group-name $N \
  --parameters "ParameterName=rds.logical_replication,ParameterValue=1,ApplyMethod=pending-reboot" \
               "ParameterName=max_slot_wal_keep_size,ParameterValue=10240,ApplyMethod=pending-reboot"

# Network: the DBTrail machine's group, and the database's group that lets it in on 5432.
EC2_SG=$(aws ec2 create-security-group --group-name $N-ec2 --description "$N dbtrail box" --vpc-id $VPC \
  --tag-specifications "ResourceType=security-group,Tags=[{$TAGS}]" --query GroupId --output text)
RDS_SG=$(aws ec2 create-security-group --group-name $N-rds --description "$N rds" --vpc-id $VPC \
  --tag-specifications "ResourceType=security-group,Tags=[{$TAGS}]" --query GroupId --output text)
aws ec2 authorize-security-group-ingress --group-id $RDS_SG --protocol tcp --port 5432 --source-group $EC2_SG
aws rds create-db-subnet-group --db-subnet-group-name $N --db-subnet-group-description $N \
  --subnet-ids $SUBNET_A $SUBNET_B --tags "$TAGS"

# The source: RDS for PostgreSQL 17.12, db.t4g.medium, 20 GB gp3, one AZ,
# automated backups kept 1 day (what point-in-time restore needs).
aws rds create-db-instance --db-instance-identifier $N --db-instance-class db.t4g.medium \
  --engine postgres --engine-version 17.12 --master-username postgres \
  --master-user-password "$(aws ssm get-parameter --name /$N/master --with-decryption --query Parameter.Value --output text)" \
  --allocated-storage 20 --storage-type gp3 --no-multi-az --availability-zone us-west-2b \
  --db-subnet-group-name $N --vpc-security-group-ids $RDS_SG --db-parameter-group-name $N \
  --backup-retention-period 1 --no-publicly-accessible --db-name shop --storage-encrypted \
  --copy-tags-to-snapshot --tags "$TAGS"

# The DBTrail machine: Graviton m7g.xlarge, Ubuntu 24.04, 40 GB gp3, reached by SSM only.
AMI=$(aws ssm get-parameter --name /aws/service/canonical/ubuntu/server/24.04/stable/current/arm64/hvm/ebs-gp3/ami-id --query Parameter.Value --output text)
aws ec2 run-instances --image-id $AMI --instance-type m7g.xlarge --subnet-id $SUBNET_A \
  --security-group-ids $EC2_SG --iam-instance-profile Name=<profile-with-ssm-and-s3> \
  --instance-initiated-shutdown-behavior terminate --metadata-options HttpTokens=required \
  --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=40,VolumeType=gp3,DeleteOnTermination=true}' \
  --tag-specifications "ResourceType=instance,Tags=[{$TAGS}]" "ResourceType=volume,Tags=[{$TAGS}]" \
  --user-data file://00-ec2-user-data.sh
