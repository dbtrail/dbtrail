#!/usr/bin/env python3
# envfile.py <server>: writes /root/c/env.<server> (0600) with the index DSN and the snapshot folder DBTrail keeps for that server,
# read from /var/lib/bintrail/console-servers.yaml, the same place `dbtrail export iceberg` reads them. Prints only the folder and the key names.
import os, sys, yaml
name = sys.argv[1]
doc = yaml.safe_load(open("/var/lib/bintrail/console-servers.yaml"))
servers = doc.get("servers", doc) if isinstance(doc, dict) else doc
found = None
for s in (servers if isinstance(servers, list) else []):
    if s.get("name") == name: found = s
if not found:
    print("server not found; top-level keys:", list(doc) if isinstance(doc, dict) else type(doc)); sys.exit(1)
print("keys:", sorted(found))
os.umask(0o077)
with open("/root/c/env.%s" % name, "w") as f:
    f.write("export BINTRAIL_INDEX_DSN='%s'\n" % found["index_dsn"])
    f.write("export BASELINE_DIR='%s'\n" % found["baseline_dir"])
print("baseline_dir", found["baseline_dir"])
