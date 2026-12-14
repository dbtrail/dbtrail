#!/usr/bin/env python3
# lag.py <minutes> <out.tsv>: once a minute, newest order in MySQL and in Athena (Iceberg), and what the warehouse holds in S3.
# Columns: utc time of the Athena answer | mysql max(id) | mysql max(created_at) | athena max(id) | athena max(created_at)
#          | orders behind | seconds behind (answer time - athena max(created_at)) | athena engine ms | athena bytes scanned
#          | S3 objects under iceberg/lakeshop | S3 bytes under iceberg/lakeshop
import boto3, subprocess, sys, time, datetime
sys.path.insert(0, "/root/l2/scripts")
from athena import run

import os; B = os.environ["BUCKET"]
s3 = boto3.client("s3", region_name="us-west-2")
end = time.time() + 60 * int(sys.argv[1])
out = open(sys.argv[2], "a")
while time.time() < end:
    t0 = time.time()
    my = subprocess.run(["mysql", "lakeshop", "-N", "-e", "SELECT MAX(id), MAX(created_at) FROM orders"],
                        capture_output=True, text=True).stdout.strip().split("\t")
    info, rows = run("lakeshop", "SELECT max(id), max(created_at) FROM orders")
    now = datetime.datetime.utcnow()
    n = size = 0
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix="iceberg/lakeshop/"):
        for o in p.get("Contents", []):
            n += 1; size += o["Size"]
    if rows:
        aid, ats = rows[0][0], rows[0][1][:19]
        behind = int(my[0]) - int(aid)
        secs = (now - datetime.datetime.strptime(ats, "%Y-%m-%d %H:%M:%S")).total_seconds()
        line = [now.strftime("%H:%M:%S"), my[0], my[1], aid, ats, behind, round(secs), info["engine_ms"], info["bytes"], n, size]
    else:
        line = [now.strftime("%H:%M:%S"), my[0], my[1], "ATHENA " + info["state"], info["reason"][:200], "", "", "", "", n, size]
    out.write("\t".join(str(x) for x in line) + "\n"); out.flush()
    time.sleep(max(0, 60 - (time.time() - t0)))
