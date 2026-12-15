#!/bin/bash
# mkclean.sh <file...>: copies each log to clean/ without the lines that name passwords or tokens, and prints the bytes and sha256 of each copy.
cd /root/v4; mkdir -p clean
for f in "$@"; do grep -a -v -i -E 'passw|token|secret|bfp_|dsn' "$f" | sed 's/[ 	]*$//' > "clean/$f"; echo "$(wc -c < clean/$f) $(sha256sum < clean/$f | cut -c1-64) $f (original $(wc -c < $f) bytes)"; done
