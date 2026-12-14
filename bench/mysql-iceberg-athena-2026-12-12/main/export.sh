#!/bin/bash
# export.sh <server> <log tag> [extra flags]: one `sudo dbtrail export iceberg <server> --catalog glue` (the 0.170.0 command).
# Nothing is read from DBTrail's files here: the command finds the index and the snapshot by the server's name.
# DO_NOT_TRACK=1 is this test's own (telemetry off); a reader does not need it.
cd /root/l2; S=$1; tag=$2; shift 2
{ echo "== $(date -u +%FT%TZ)  sudo DO_NOT_TRACK=1 AWS_REGION=us-west-2 dbtrail export iceberg $S --catalog glue --warehouse s3://${BUCKET:?set BUCKET}/iceberg $*"
s=$(date +%s.%N)
sudo DO_NOT_TRACK=1 AWS_REGION=us-west-2 dbtrail export iceberg $S --catalog glue --warehouse s3://${BUCKET:?set BUCKET}/iceberg "$@" 2>> logs/export_$tag.err
echo "exit $?"; echo "took $(echo "$(date +%s.%N) - $s" | bc | cut -c1-7) s, ended $(date -u +%T)"; } >> logs/export_$tag.log 2>&1
