#!/usr/bin/env python3
# s3size.py [prefix]: objects and bytes under the warehouse, per table and per folder (data/ and metadata/)
import boto3, sys, collections
import os; B = os.environ["BUCKET"]; pre = sys.argv[1] if len(sys.argv) > 1 else "iceberg/"
n = collections.Counter(); b = collections.Counter()
for p in boto3.client("s3", region_name="us-west-2").get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=pre):
    for o in p.get("Contents", []):
        k = "/".join(o["Key"].split("/")[:4]); n[k] += 1; b[k] += o["Size"]
for k in sorted(n): print("%-45s %6d objects %14d bytes" % (k, n[k], b[k]))
print("%-45s %6d objects %14d bytes" % ("TOTAL " + pre, sum(n.values()), sum(b.values())))
