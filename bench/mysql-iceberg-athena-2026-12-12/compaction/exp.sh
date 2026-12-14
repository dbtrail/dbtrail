#!/bin/bash
# exp.sh <server> <tag> [flags]: one `bintrail export iceberg` to Glue + S3, called directly (the way of lakehouse-l1, 0.168.0),
# with the index DSN in the environment (never on the command line). BIN=/opt/bt-main/bintrail (the build from main) unless set.
cd /root/c; S=$1; tag=$2; shift 2; BIN=${BIN:-/opt/bt-main/bintrail}; . /root/c/env.$S
W=s3://${BUCKET:?set BUCKET}/iceberg
{ echo "== $(date -u +%FT%TZ)  DO_NOT_TRACK=1 AWS_REGION=us-west-2 $BIN export iceberg --baseline-dir $BASELINE_DIR --catalog glue --warehouse $W --tables $S.orders,$S.customers $*"
s=$(date +%s.%N)
DO_NOT_TRACK=1 AWS_REGION=us-west-2 $BIN export iceberg --baseline-dir $BASELINE_DIR --catalog glue --warehouse $W --tables $S.orders,$S.customers "$@" 2>> logs/export_$tag.err
echo "exit $?"; echo "took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-7) s, ended $(date -u +%T)"; } >> logs/export_$tag.log 2>&1
