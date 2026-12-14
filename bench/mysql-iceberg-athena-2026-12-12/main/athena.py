#!/usr/bin/env python3
# athena.py <database> <file.sql> [out.tsv]   run one statement in Athena, print time, bytes and cost, save rows as TSV
# athena.py <database> -e "<sql>"             same, rows printed to stdout
# Cost: 5 USD per TB (2^40 bytes) scanned, 10 MB minimum per query.
import boto3, sys, time

import os; WG = os.environ.get("WORKGROUP", "primary")
a = boto3.client("athena", region_name="us-west-2")


def run(db, sql):
    t0 = time.time()
    qid = a.start_query_execution(QueryString=sql, QueryExecutionContext={"Database": db, "Catalog": "AwsDataCatalog"},
                                  WorkGroup=WG)["QueryExecutionId"]
    while True:
        q = a.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        if q["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(0.2)
    wall = time.time() - t0
    st = q.get("Statistics", {})
    rows = []
    if q["Status"]["State"] == "SUCCEEDED":
        first = True
        for page in a.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
            for r in page["ResultSet"]["Rows"]:
                rows.append([c.get("VarCharValue", "NULL") for c in r["Data"]])
        up = sql.lstrip().upper()
        if rows and (up.startswith("SELECT") or up.startswith("WITH")):
            rows = rows[1:]  # header
    b = st.get("DataScannedInBytes", 0)
    info = {
        "state": q["Status"]["State"], "reason": q["Status"].get("StateChangeReason", ""),
        "engine_ms": st.get("EngineExecutionTimeInMillis"), "total_ms": st.get("TotalExecutionTimeInMillis"),
        "queue_ms": st.get("QueryQueueTimeInMillis"), "planning_ms": st.get("QueryPlanningTimeInMillis"),
        "bytes": b, "usd": max(b, 10 * 1024 * 1024) * 5.0 / 2 ** 40, "client_wall_s": round(wall, 2), "id": qid,
    }
    return info, rows


if __name__ == "__main__":
    db = sys.argv[1]
    if sys.argv[2] == "-e":
        sql, out = sys.argv[3], None
    else:
        sql, out = open(sys.argv[2]).read().strip().rstrip(";"), (sys.argv[3] if len(sys.argv) > 3 else None)
    info, rows = run(db, sql)
    print("athena: %(state)s engine %(engine_ms)s ms, total %(total_ms)s ms (queue %(queue_ms)s, planning %(planning_ms)s), "
          "scanned %(bytes)s bytes, %(usd).8f USD, client wall %(client_wall_s)s s, id %(id)s" % info)
    if info["reason"]:
        print("reason:", info["reason"])
    text = "".join("\t".join(r) + "\n" for r in rows)
    if out:
        open(out, "w").write(text)
    else:
        sys.stdout.write(text)
    sys.exit(0 if info["state"] == "SUCCEEDED" else 1)
