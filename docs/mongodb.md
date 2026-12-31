# MongoDB source (experimental)

> **Experimental.** What is stored and how it is used can change from one version
> to the next, with no way to convert what an earlier version stored. Do not rely
> on it to recover data. It is a program apart, not part of the web interface.
> Progress: [#3940](https://github.com/dbtrail/dbtrail/issues/3940).

`bintrail-mongo` reads a MongoDB change stream and stores every change, with the
document before and after it, in a MySQL index. You can then ask what happened to
a document, and when.

What works today:

- Capturing inserts, updates, replaces and deletes, and recording when a collection
  is dropped or renamed.
- `query`, `status` and `rotate`.
- Undoing changes, with a script for `mongosh`.
- Copying the collections to Parquet files, and SQL reports on them, from the
  terminal or a dashboard.

The commands of `bintrail` that do not work with a MongoDB index yet (`recover`,
`reconstruct`, `verify`, `shim`, `views`, `export iceberg`) say so and write
nothing.

## What you need

- **MongoDB 6.0.9 or newer, as a replica set.** One member is enough: start
  `mongod` with `--replSet rs0` and run `rs.initiate()` once. A sharded cluster
  also works, through `mongos`. See [what was tested](#what-was-tested).
- **An account that can read what you capture**, with the `read` role on the
  database. To capture several databases, or all of them, it needs
  `readAnyDatabase`:

  ```js
  db.getSiblingDB("admin").createUser({user: "dbtrail", pwd: "secret", roles: [{role: "readAnyDatabase", db: "admin"}]})
  ```

  Undoing changes needs an account that can write; the script runs with yours.
- **A MySQL 8.0 or newer database for the index**, one for each MongoDB source.
- **The images turned on** in each collection, so that MongoDB sends the document
  before and after a change:

  ```js
  db.runCommand({collMod: "orders", changeStreamPreAndPostImages: {enabled: true}})
  ```

  Without them the updates and deletes of that collection are skipped. The log
  gives the command for each collection that lacks them, and `status` reports
  capture as degraded. `bintrail-mongo` never changes a setting of your MongoDB.

  MongoDB keeps the images on its own disk. By default it removes one when the
  oplog no longer has its change. To remove them sooner:

  ```js
  db.adminCommand({setClusterParameter: {changeStreamOptions: {preAndPostImages: {expireAfterSeconds: 86400}}}})
  ```

  Allow more time than capture could be stopped for.

## Install

For Linux on amd64 and arm64, from the first release after 0.178.0. Download
`bintrail-mongo_<version>_linux_<arch>.tar.gz` from the
[releases](https://github.com/dbtrail/dbtrail/releases); the program is the file
`bintrail-mongo` inside. Or use the image:

```sh
docker run --rm ghcr.io/dbtrail/bintrail-mongo:latest --version
```

It runs as the user 999, which has to be able to write in the folder of the copies.
From source, on any system: `make build-mongo`.

There is no deb or rpm and no service file: run `stream` under whatever restarts
your other services (systemd, or `docker run --restart unless-stopped`).

## Capture

```sh
export BINTRAIL_MONGO_URI='mongodb://dbtrail:secret@mongo1:27017/?replicaSet=rs0'
./bintrail-mongo stream \
  --index-dsn 'dbtrail:secret@tcp(127.0.0.1:3306)/mongo_index' \
  --server-id 1 \
  --schemas shop
```

`--schemas` names databases and `--tables` names collections (`shop.orders`). With
neither, all are captured except MongoDB's own.

Stop it with Ctrl+C. Started again, it goes on from where it was: the changes and
the position are stored in one transaction, so none is lost and none is stored
twice, even if the process was killed.

**If MongoDB goes away**, for an election, a restart or a network cut, capture
waits and goes on where it was, however long it takes. The log says
`MongoDB is not answering` at each attempt. This is for a capture that is
running: `stream` started while MongoDB is down ends with an error.

**If it is stopped for longer than the oplog keeps its changes**, the position is
gone. The command says so and stops, and `status` shows the loss. `--reset` starts
again from now.

## Ask

```sh
./bintrail-mongo query --index-dsn "..." --schema shop --table orders --pk 65a1b2c3d4e5f60718293a4b
./bintrail-mongo status --index-dsn "..."
```

## How a document is stored

The database is the schema, the collection is the table, and each top-level field
is a column whose value is JSON.

Values that JSON has no type for are written as MongoDB
[Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/),
so none loses its type:

| In MongoDB | In the index |
|---|---|
| `NumberInt(5)` | `5` |
| `5.0` (double, what mongosh writes for a number with decimals) | `5.0` |
| `NumberLong(5)` | `{"$numberLong": "5"}` |
| `NumberDecimal("1.10")` | `{"$numberDecimal": "1.10"}` |
| `ObjectId("65a1...")` | `{"$oid": "65a1..."}` |
| `ISODate("2026-01-01")` | `{"$date": "2026-01-01T00:00:00.000Z"}` |

The `_id` is the primary key, which is what `--pk` takes:

| `_id` | `--pk` |
|---|---|
| `ObjectId("65a1b2c3d4e5f60718293a4b")` | `65a1b2c3d4e5f60718293a4b` |
| `"order-1"` | `order-1` |
| `5`, `5.0` or `NumberLong(5)`, which are one key in MongoDB | `5` |
| `"5"`: text that reads like another type | `'"5"'`, with the double quotes |
| `{a: 1, b: "x"}` | `'{"a":1,"b":"x"}'` |

## Undo changes

`recover` writes a script for `mongosh`. It does not touch MongoDB: read the script
and run it yourself.

```sh
./bintrail-mongo recover \
  --index-dsn 'dbtrail:secret@tcp(127.0.0.1:3306)/mongo_index' \
  --schema shop --table orders --event-type DELETE \
  --since '2026-12-31 14:00:00' --until '2026-12-31 14:10:00' \
  --output undo.js

mongosh 'mongodb://mongo1:27017/?replicaSet=rs0' undo.js
```

- The changes are undone newest first. A deleted document is put back, an inserted
  one is removed, and the fields that an update changed get the value they had. The
  other fields of that document stay as they are now.
- **Before each change the script checks that the document is as the change left
  it, and it stops at the first one that is not.** Then choose: a longer range that
  takes in the later changes, or a narrower one that leaves that document out.
- It works in transactions of 1,000 changes, so up to that many are undone all
  together or not at all. After a stop it says how many are done and how to go on.
- `--pk`, `--gtid` (one MongoDB transaction) and `--limit` (1,000, the newest) also
  choose the changes. `--dry-run` prints the script.
- Every value comes back with its BSON type, and the fields of a restored document
  in their order. One case is different: a field that an update had removed comes
  back as the last one of its document.
- A collection that was dropped or renamed is not undone, nor are the changes that
  capture could not store, which `status` counts.
- A document of yours that looks like Extended JSON, such as `{"$oid": "..."}` stored
  as an object, comes back as the value it looks like.

## Copy the collections

```sh
./bintrail-mongo baseline \
  --index-dsn 'dbtrail:secret@tcp(127.0.0.1:3306)/mongo_index' \
  --output /var/lib/dbtrail/mongo
```

It reads every collection that `stream` captures and writes
`<output>/<timestamp>/<database>/<collection>.parquet`, which the
[SQL reports](#sql-reports) read.

- **Start `stream` first and leave it running.** MongoDB is not stopped or locked
  while the copy reads, so the copy is of no single instant. The changes captured
  meanwhile complete it, and the command says when capture has not reached that
  point yet.
- **Columns** are chosen from 5,000 documents of each collection taken at random. A
  field gets the type most of its values have, a nested object is a `STRUCT` and an
  array is a list. What has no column (a rare field, a new one, a value of another
  type) goes to the column `_rest` as Extended JSON, so no value is dropped. `_pk`
  is the document's key as the index writes it.
- `null` and a field that is absent are both `NULL`.
- A connection that breaks continues where it was. A command that is stopped does
  not: delete its folder, marked `_INCOMPLETE`, and start again.
- A collection whose name has a `/` or a `\`, or is too long for a file name, is left
  out, and the command says so.

Measured on one 4-CPU machine that also ran MongoDB and the index: 246,000
documents (0.8 GB of BSON, GitHub events and npm packages) in 12 seconds and 1.5 GB
of memory. Wide documents take the most memory, here about 860 columns; a lower
`--parallelism` (4 by default) takes less.

## SQL reports

Bring the copy up to date with the captured changes, and leave it running:

```sh
./bintrail-mongo refresh --interval 1m \
  --index-dsn 'dbtrail:secret@tcp(127.0.0.1:3306)/mongo_index' \
  --baseline-dir /var/lib/dbtrail/mongo
```

Then ask. Neither command reads MongoDB:

```sh
./bintrail-mongo sql --baseline-dir /var/lib/dbtrail/mongo --schema shop \
  "SELECT customer.city, count(*), sum(total) FROM orders GROUP BY ALL ORDER BY 3 DESC"
```

- Each database is a schema and each collection a table. A nested object is read
  with dots (`customer.city`), an array is a list (`tags[1]`, `unnest(tags)`) and
  what has no column is in `_rest` (`_rest->>'$.coupon'`). The language is DuckDB's
  SQL, one read-only statement at a time.
- For tools that write their own SQL, a field inside a nested object is also a
  column with the whole name, `"customer.city"`, and each array is also a table,
  `"orders.items"`, with a row for each element: `_pk` joins it to its document and
  `_pos` is its place, from 1. An array inside another array's elements has no table
  of its own. A collection that already has the name keeps it.
- The answer is of the last refresh, all the collections at the same moment, never
  half a transaction. The time is written on standard error.
- `--format` gives `table`, `json` or `csv`. `--limit` (1,000 rows), `--timeout`
  (60 s), `--threads` (2) and `--memory-limit` (2 GB) bound a statement.
- The columns are the ones chosen when the collection was copied. A field that
  appears later goes to `_rest` until a new copy is taken.
- **A new copy is needed**, and the commands say so, when a collection was renamed
  or had a change that capture could not store (that collection only), and when
  capture lost changes, was given other `--schemas` or `--tables`, or
  `--rotate-retain` (48 hours) removed changes not applied yet (all of them).
- **Not noticed:** a collection left out of `--schemas` or `--tables` and later put
  back with the same values as before, with no refresh in between, lacks the
  changes made meanwhile. Take a new copy after changing them.
- `refresh` writes its files in the copy's folder and removes the ones it replaced
  an hour later. The older copies are never removed: delete them when you take a
  new one.

### From a dashboard

`port` answers clients that speak PostgreSQL. It is PostgreSQL and not MySQL
because the copy's SQL is much closer to it.

```sh
export BINTRAIL_MONGO_PORT_PASSWORD='...'
./bintrail-mongo port --baseline-dir /var/lib/dbtrail/mongo
psql "host=127.0.0.1 port=5434 dbname=shop user=report"
```

- The database is the MongoDB one, any username does, and there is one password.
- **There is no TLS.** It listens on 127.0.0.1 unless `--listen` says otherwise:
  open it only to a network you trust.
- It runs two statements at once, each with the limits of `sql`, and refuses a
  result over 200,000 rows, or a million values if it has over 10,000 rows.
- As in PostgreSQL, a whole number divided by another gives a whole number.
- An array is not listed as a column, because Metabase cannot read one: use its
  table. A statement you write can still name it.
- Tested with `psql`, the Go driver, Grafana 13.4 and Metabase 0.66 (add the copy as
  a PostgreSQL database, with SSL off). SQLAlchemy and other JDBC tools have not
  been tried on a MongoDB copy.

## Known limits

- MySQL does not keep the order of the fields inside a document. `query` shows them
  in another order; the order that undoing needs is kept apart, in the field
  `$dbtrail.order` of `row_before`. A document with a field of that name is not
  stored.
- Some documents cannot be stored: over 100 levels deep, with a field name over
  65,535 bytes, or larger than the index's `max_allowed_packet`. Collections
  whose name is over 64 characters are not captured either. `status` counts each
  one.
- Two collections whose names differ only in upper and lower case are not told
  apart by `query`.
- An update stores the whole document after it and, of the one before, only the
  top-level fields that changed. `query` and the console show both whole; a
  statement of your own on `binlog_events`, or on its Parquet archives, finds in
  `row_before` just those fields, and no `_id`. A change inside a large nested
  object still stores that object twice.

### In a sharded cluster

Give `--source-uri` the address of `mongos`.

- **Changes arrive later.** `mongos` hands out a change once every shard has said
  that it has none earlier, and one that nobody writes to says so every 10 seconds.
- **An `_id` has to be of one document in the whole cluster.** MongoDB does not
  check it when the shard key is another field, and `bintrail-mongo` would take two
  documents with the same `_id` for one.
- An update of the shard key that moves a document to another shard is read as a
  delete and an insert, or as an update when MongoDB sends the two in the other
  order.

## What was tested

Each one with documents being written meanwhile, and the result compared with what
MongoDB had at the end.

| | |
|---|---|
| MongoDB 6.0, 7.0, 8.0 and 9.0, and Percona Server for MongoDB 8.0 | capture, copy, reports and undoing |
| Replica set of three | the primary killed three times; the three members stopped at once |
| Sharded cluster of two shards, 8.0 | capture and copy while chunks move, a collection is resharded, and `mongos`, a shard and the config server restart; transactions over both shards; documents that change shard; undoing |

Not tested: Atlas and other hosted MongoDB, Amazon DocumentDB, Azure Cosmos DB,
undoing in a sharded cluster older than 8.0, and shards of several members.
