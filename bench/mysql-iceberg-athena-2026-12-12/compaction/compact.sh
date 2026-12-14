#!/bin/bash
# compact.sh <server> <tag> <limit> [flags]: one export with --compact-after 1 (the source quiet, so the run only compacts),
# measured with /usr/bin/time -v, under a 45-minute timeout.
#   <limit> = none        : the whole machine (c7g.2xlarge, 8 vCPU, 16 GB)
#   <limit> = 8G / 4G ... : inside a systemd scope with MemoryMax=<limit>, MemorySwapMax=0 and CPUs 0-1 (2 vCPU), to emulate a smaller machine
# Beside it, every second: memory (RSS) of the export, of bintrail-console and of the history store's mysqld; disk used on /; size of /tmp.
cd /root/c; S=$1; tag=$2; lim=$3; shift 3; BIN=${BIN:-/opt/bt-main/bintrail}; . /root/c/env.$S
W=s3://${BUCKET:?set BUCKET}/iceberg
L=logs/compact_$tag
( while sleep 1; do e=$(pgrep -f "^$BIN export iceberg" | head -1)
  c=$(pgrep -x bintrail-consol | head -1); m=$(pgrep -u dbtrail-history -x mysqld | head -1); m=${m:+$(ps -o rss= -p $m)}
  echo "$(date -u +%T) export_rss_kb ${e:+$(ps -o rss= -p $e)} console_rss_kb ${c:+$(ps -o rss= -p $c)} history_mysqld_rss_kb $m disk_used_b $(df -B1 --output=used / | tail -1) tmp_b $(du -sb /tmp 2>/dev/null | cut -f1)"
  done > $L.samples ) & SMP=$!
{ echo "== $(date -u +%FT%TZ) compact $S tag=$tag limit=$lim bin=$BIN"; $BIN --version
echo "GOMEMLIMIT in env: ${GOMEMLIMIT:-unset}  GOGC: ${GOGC:-unset}  nproc: $(nproc)"; free -b | head -2
CMD=(timeout 2700 /usr/bin/time -v env DO_NOT_TRACK=1 AWS_REGION=us-west-2 $BIN export iceberg --baseline-dir $BASELINE_DIR --catalog glue --warehouse $W --tables $S.orders,$S.customers --compact-after 1 "$@")
if [ "$lim" != none ]; then CMD=(systemd-run --quiet --scope --unit=cmp-$tag -p MemoryMax=$lim -p MemorySwapMax=0 -p AllowedCPUs=0-1 "${CMD[@]}"); fi
echo "command: ${CMD[*]}"
"${CMD[@]}" > $L.out 2> $L.err; rc=$?
echo "exit $rc ($( [ $rc = 124 ] && echo 'TIMEOUT 45 min' ))"; date -u
echo "-- summary (stdout)"; cat $L.out
echo "-- /usr/bin/time -v"; grep -E 'Elapsed|Maximum resident|Percent of CPU|User time|System time|Exit status|signal|File system' $L.err
echo "-- peak RSS of the export in the 1 s samples (kB)"; awk '{print $3}' $L.samples | sort -n | tail -1
echo "-- disk used on /: min and max during the run (bytes)"; awk '{print $9}' $L.samples | sort -n | sed -n '1p;$p'
echo "-- kernel OOM lines since boot"; journalctl -k --no-pager | grep -i -E 'out of memory|oom' | tail -5
} > $L.log 2>&1
kill $SMP; echo COMPACT_DONE >> $L.log
