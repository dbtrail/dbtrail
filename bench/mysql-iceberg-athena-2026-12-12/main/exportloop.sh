#!/bin/bash
# exportloop.sh <server> <log tag> <every> [extra flags]: `sudo dbtrail export iceberg <server> --catalog glue --every <every> --format json`, left running.
# One JSON report per run on stdout; each line is stamped with the UTC time it was printed (= when that run ended).
# Stop it with: pkill -TERM -x bintrail
cd /root/l2; S=$1; tag=$2; E=$3; shift 3
echo "== started $(date -u +%FT%TZ)  sudo DO_NOT_TRACK=1 AWS_REGION=us-west-2 dbtrail export iceberg $S --catalog glue --warehouse s3://${BUCKET:?set BUCKET}/iceberg --every $E --format json $*" >> logs/exportloop_$tag.jsonl
sudo DO_NOT_TRACK=1 AWS_REGION=us-west-2 dbtrail export iceberg $S --catalog glue --warehouse s3://${BUCKET:?set BUCKET}/iceberg --every $E --format json "$@" 2>> logs/exportloop_$tag.err \
  | while IFS= read -r line; do echo "$(date -u +%T) $line"; done >> logs/exportloop_$tag.jsonl
echo "== loop ended $(date -u +%FT%TZ)" >> logs/exportloop_$tag.jsonl
