#!/bin/bash
# compact.sh <tag>: one export with --compact-after 1 (compaction of the whole table), 5 minute cap, memory sampled every 2 s
cd /root/l2; tag=${1:-compact}
( while sleep 2; do p=$(pgrep -x bintrail) && echo "$(date -u +%T) rss_kb $(ps -o rss= -p $p)"; done > logs/${tag}_rss.log ) & W=$!
timeout 300 ./scripts/export.sh lakeshop $tag --compact-after 1 --tables lakeshop.orders,lakeshop.customers
echo "timeout exit $?" >> logs/export_$tag.log; pkill -x bintrail; kill $W
sort -k3 -n logs/${tag}_rss.log | tail -1 >> logs/export_$tag.log; echo COMPACT_DONE >> logs/export_$tag.log
