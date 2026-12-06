# DBTrail for PostgreSQL on Kubernetes

This chart installs DBTrail for PostgreSQL servers: capture, the web
interface, the PostgreSQL port (5433) and the history store, with the
defaults of `docker-compose.yml`. Its values are in `values.yaml`
(`helm show values`).

It starts two pods:

| Pod | What runs in it | Its volume |
|---|---|---|
| `dbtrail-0` | capture and the web interface, and the PostgreSQL port: two containers | `dbtrail-state`: saved servers, logins, the copy |
| `dbtrail-history-0` | the history store | `dbtrail-history` |

## Your PostgreSQL

DBTrail checks these and creates nothing in your database but its
replication slot. Run them once, as a superuser, in the database to record
(`shop` here, with its tables in `public`):

```sql
ALTER SYSTEM SET wal_level = 'logical';   -- then restart PostgreSQL
CREATE ROLE dbtrail WITH LOGIN REPLICATION PASSWORD <choose a password>;
GRANT CONNECT ON DATABASE shop TO dbtrail;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO dbtrail;
ALTER TABLE public.orders REPLICA IDENTITY FULL;   -- every table to record
CREATE PUBLICATION bintrail_pub FOR TABLE public.orders;
```

Put a password of your own in quotes where it says `<choose a password>`.
DBTrail connects from a pod, so `pg_hba.conf` must let `dbtrail` in from the
pod network of your cluster (`10.42.0.0/16` on k3s; ask your cluster for its
own). Every step, and managed PostgreSQL:
[docs/postgres.md](../../../docs/postgres.md#postgresql-side-setup).

## Install

You need `kubectl`, Helm 3 or 4, and a default StorageClass. The two pods ask
for 15.2 GB of memory in all, the 16 GB machine that is DBTrail's smallest.

```bash
tag=$(curl -fsSL https://api.github.com/repos/dbtrail/dbtrail/releases/latest | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p')
git clone --depth 1 --branch "${tag:?no release found}" https://github.com/dbtrail/dbtrail "dbtrail-$tag"
touch my-values.yaml
helm install dbtrail "dbtrail-$tag/deploy/helm/dbtrail-postgres" -n dbtrail --create-namespace -f my-values.yaml
kubectl -n dbtrail rollout status statefulset/dbtrail
```

Add your PostgreSQL (it asks for the `dbtrail` role's password), then take
the first copy:

```bash
kubectl -n dbtrail exec -it dbtrail-0 -- dbtrail server add --flavor postgres -h <host> -u dbtrail -p -d shop --publication bintrail_pub --name shop
kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run shop
```

Answer yes when it asks whether the port may forward as `dbtrail`: without
it, the PostgreSQL port does not serve `shop`. To say yes later:
`kubectl -n dbtrail exec dbtrail-0 -- dbtrail server forward-user shop --capture-account`.

## Use it

**The PostgreSQL port**, from a pod of the cluster. The password is in the
Secret:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.port-password}' | base64 -d; echo
kubectl -n dbtrail run psql --rm -it --image=postgres:17 -- psql "host=dbtrail-postgres.dbtrail.svc.cluster.local port=5433 dbname=shop user=dbtrail_connect sslmode=require"
```

psql asks for the password before kubectl shows its output: type it even
when no question shows, then Enter. An Enter pressed to bring up the prompt
is taken as an empty password.

**The web interface**, at http://127.0.0.1:8090 while this runs, user `admin`:

```bash
kubectl -n dbtrail port-forward svc/dbtrail 8090
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.web-password}' | base64 -d; echo
```

The Services are ClusterIP: every pod of the cluster reaches them, and the
passwords are what stop it. Where not every pod is yours, add a
NetworkPolicy.

## Memory

Each container has a memory limit (`resources` in `values.yaml`). Lower them
all together, and keep `historyStore.bufferPool` a quarter of the history
store's limit. Capture and the port each get a Go memory limit
(`GOMEMLIMIT`) from their own limit: half of it for capture, 5/6 for the port,
at least 512 MiB but never more than the limit. A container with no memory
limit gets none. `GOMEMLIMIT` in `console.env` or `router.env` wins (`off`
is none).

## Upgrade and uninstall

Take the newest release as above, then:

```bash
helm upgrade dbtrail "dbtrail-$tag/deploy/helm/dbtrail-postgres" -n dbtrail --reset-values -f my-values.yaml
```

Every value you set must be in `my-values.yaml`: `--reset-values` forgets the
rest. The pod with capture stops before the new one starts.

`helm uninstall dbtrail -n dbtrail` leaves the two volumes and the Secret, and
an install with the same name takes them back, history included. To delete
the history for good:

```bash
kubectl -n dbtrail delete pvc dbtrail-state dbtrail-history
kubectl -n dbtrail delete secret dbtrail
```

## What was tested

k3s 1.37.3 on one ARM64 node (32 GB, `local-path` volumes), Helm 3.22.1,
DBTrail 0.165.0 with the chart's default resources, and PostgreSQL 17 in the
cluster as the source. Install, `server add`, the first copy, 1.2 million
rows, and a client that inserted rows the whole time while the capture pod
was deleted, and the chart uninstalled and installed again: 2,704 rows it was
told were saved, 2,704 in the history, none twice. A `count(*)` on port 5433
was answered by the copy with the source's number.
