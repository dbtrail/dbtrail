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
(`shop` here, with its tables in `public`).

If PostgreSQL runs in a pod of the cluster, open `psql` in that pod (the
namespace, pod and user are yours):

```bash
kubectl -n <its namespace> exec -it <its pod> -- psql -U postgres -d shop
```

If it runs outside the cluster, open `psql` from a pod, which reaches it the
way DBTrail will:

```bash
kubectl -n dbtrail run psql-setup --rm -it --image=postgres:17 -- psql "host=<host> dbname=shop user=postgres"
```

Then, in `psql`:

```sql
SHOW wal_level;   -- must say logical (see below)
CREATE ROLE dbtrail WITH LOGIN REPLICATION;
\password dbtrail
GRANT CONNECT ON DATABASE shop TO dbtrail;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO dbtrail;
ALTER TABLE public.orders REPLICA IDENTITY FULL;
ALTER TABLE public.customers REPLICA IDENTITY FULL;
CREATE PUBLICATION bintrail_pub FOR TABLE public.orders, public.customers;
```

`\password` asks for the new password twice and does not show it. Name each
table to record twice: once with `REPLICA IDENTITY FULL`, once in the
publication. The `GRANT SELECT` covers the tables that exist now. A table
made later needs its own `GRANT`, its `REPLICA IDENTITY FULL`, and
`ALTER PUBLICATION bintrail_pub ADD TABLE <table>;`.

**If `wal_level` is not `logical`**, PostgreSQL must change it and restart.
In a pod, a restart keeps the data only when the data directory is on a
persistent volume. A pod with its data on an `emptyDir`, or on no volume,
loses it all when it restarts. Check that first. Then either:

- run `ALTER SYSTEM SET wal_level = 'logical';` and restart the pod
  (`kubectl -n <its namespace> rollout restart statefulset/<its name>`), or
- add `-c wal_level=logical` to the container's arguments, which restarts it.

If an operator manages PostgreSQL, set `wal_level` to `logical` in the
PostgreSQL parameters it reads, and let it restart the pods.

DBTrail connects from a pod, so `pg_hba.conf` must let `dbtrail` in from the
pod network of your cluster (`10.42.0.0/16` on k3s; on EKS the VPC range,
`192.168.0.0/16` for a cluster made by eksctl; ask your cluster for its
own). The official `postgres` image lets every address in with a password,
so it needs no change. Every step, and managed PostgreSQL:
[docs/postgres.md](../../../docs/postgres.md#postgresql-side-setup).

## Install

You need `kubectl`, Helm 3 or 4, and a default StorageClass. A new EKS
cluster has none: its `gp2` class is not the default. Add the EBS CSI driver
add-on, with its IAM permissions, then make a `gp3` class the default:

```bash
kubectl apply -f - <<'YAML'
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: gp3
  annotations: {storageclass.kubernetes.io/is-default-class: "true"}
provisioner: ebs.csi.aws.com
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
parameters: {type: gp3, encrypted: "true"}
YAML
```

Or name a class of your own in `state.storageClass` and
`historyStore.storageClass`. Without one, both volumes stay `Pending` with
"no storage class is set".

The two pods ask for 15.2 GB of memory in all, the 16 GB machine that is
DBTrail's smallest. Every value you set goes in one file, `my-values.yaml`;
an empty file is fine. To try DBTrail on a small database, these smaller
numbers ran on EKS, both pods on one node of 8 GB:

```yaml
# my-values.yaml
console:
  env: {BINTRAIL_CONSOLE_SQL_MEMORY: "512MB"}
  resources:
    requests: {cpu: 500m, memory: 2400M}
    limits: {memory: 2400M}
router:
  env: {BINTRAIL_CONSOLE_SQL_MEMORY: "512MB"}
  resources:
    requests: {cpu: 100m, memory: 2000M}
    limits: {memory: 2000M}
state: {size: 20Gi}
historyStore:
  bufferPool: 400M
  resources:
    requests: {cpu: 250m, memory: 1600M}
    limits: {memory: 1600M}
  size: 20Gi
```

They are `values-small.yaml` of this chart, for a database of up to about
5 GB ([capacity.md](../../../docs/capacity.md#kubernetes-three-sizes-measured-on-eks)).
In a test on 5 GB, with up to 1,000 new rows a second, no pod restarted or ran
out of memory. But with this memory, some heavy reports are answered by your
PostgreSQL, not by the copy. The port starts a heavy report only when it has memory for it; with
none free it waits 5 seconds, then sends the report to your PostgreSQL.
`SHOW dbtrail.router_status` then says `copy_no_memory`, and at start the
port's log says how much it would need ("need 15.0 GiB, available 1.1
GiB"). In the test, with 2 heavy reports at a time, 30 of 205 went to the
source. Give the port more memory to keep them on the copy.

Then install the newest release:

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
it, the PostgreSQL port does not serve `shop`. With no terminal (no `-it`,
or `--password-stdin` in a script) nobody is asked, and the answer is no.
To say yes then, or later:

```bash
kubectl -n dbtrail exec dbtrail-0 -- dbtrail server forward-user shop --capture-account
```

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

## Where the pods run, node drains and zones

From DBTrail 0.169.0, and off by default. `server` and `historyStore` each take
Kubernetes' own `nodeSelector`, `tolerations`, `affinity` and
`topologySpreadConstraints`, copied into that pod as written. To keep the two pods on different nodes, so that one
node lost stops only one of them (this needs two nodes):

```yaml
historyStore:
  affinity:
    podAntiAffinity:
      requiredDuringSchedulingIgnoredDuringExecution:
        - topologyKey: kubernetes.io/hostname
          labelSelector:
            matchLabels:
              app.kubernetes.io/instance: dbtrail   # your release's name
              app.kubernetes.io/component: server
podDisruptionBudget:
  enabled: true
```

With `podDisruptionBudget.enabled`, a node drain (a cluster upgrade, for
example) evicts the two pods one at a time: the second waits until the first is
ready again on another node. If the first cannot start anywhere else (no
other node in its disk's zone), the drain waits until it can, or until you
stop the drain. There is no `minAvailable`: with one pod each, a budget that
kept one always up would stop every drain.

**A zone fails.** Each volume is a disk in one zone (an EBS volume on EKS), so
its pod only starts on a node of that zone. While no node of that zone is
left, the pod stays `Pending` and the port is closed; capture goes on from its
position once a node of that zone is back. Keep nodes in every zone your
volumes are in (a managed node group per zone, or one that spans them).

## The port in pods of its own

By default (`port.replicas: 0`) the port runs inside `dbtrail-0`, and it
closes while that pod restarts: an upgrade, a deleted pod, a crash. With
`port.replicas: 2` it is served by two pods of their own (a Deployment,
`dbtrail-router`):

```yaml
port:
  replicas: 2
  drainTimeoutSeconds: 30   # what a stopping pod gives running statements
```

- They read `dbtrail-0`'s state volume (the logins, the port's settings and
  the copy), read-only, so they run on `dbtrail-0`'s node: the volume is a
  `ReadWriteOnce` disk. The port pods must run where `dbtrail-0` runs: they
  follow it and never pick the node, and wait `Pending` until it is placed.
  `dbtrail-0` prefers their node, so a new `dbtrail-0` goes back to it, but
  is never held there. They get `server`'s `nodeSelector` and `tolerations`.
  The node needs room for `dbtrail-0` and every port pod: with the default
  resources, `dbtrail-0` and two port pods ask for 16 GB.
- If `dbtrail-0` starts on another node while port pods still run on the old
  one, it waits for the volume (`kubectl describe pod dbtrail-0` shows
  `Multi-Attach`): delete the port pods
  (`kubectl -n dbtrail delete pod -l app.kubernetes.io/component=router`),
  and the new ones follow it. If `dbtrail-0` itself stays `Pending`,
  `kubectl describe pod dbtrail-0` says why (most often no node with room in
  its volume's zone).
- The port's Service (`dbtrail-postgres`) sends clients only to pods whose
  `/readyz` says ready. A pod that is stopped leaves the Service at once,
  keeps answering for 10 seconds while every node learns it, then takes no new
  connections and gives running statements `drainTimeoutSeconds` (then
  `57P01`).
- A port pod is ready only while the port is open: from the first database
  added. Before that `kubectl rollout status deployment/dbtrail-router` waits,
  and so does `helm install --wait` (or `helm upgrade --wait`): on a new
  install it does not finish until you add a database. Install without
  `--wait`, or give it a `--timeout` and add the database meanwhile.
- Every port pod offers the same certificate to a client that asks for TLS:
  one the chart makes, self-signed, for the port's Service names, kept in the
  Secret `dbtrail-port-tls`. To verify it, take its `tls.crt` as the client's
  `sslrootcert` (`sslmode=verify-full`):

  ```bash
  kubectl -n dbtrail get secret dbtrail-port-tls -o jsonpath='{.data.tls\.crt}' | base64 -d > dbtrail-port.crt
  ```

  Or name a Secret of yours of type `kubernetes.io/tls` in `port.tlsSecret`
  (with `port.replicas: 0` too, for a certificate your clients already
  trust).
- With `helm template` or Argo CD, name a certificate of yours in
  `port.tlsSecret`, as for `existingSecret`: a render that cannot read the
  cluster would make a new one every time.
- The web interface reads every port pod's numbers and adds them up. Their
  status asks for a token on the pod network: a file on the state volume,
  `/var/lib/bintrail/router-status-token`, that `dbtrail-0` makes once
  when it first starts, and the port pods and the web interface read. There
  is nothing to set, and it stays the same through `helm template` and Argo
  CD. The port pods never mount the Secret with the history store's password.
  The token travels in clear text inside the cluster
  (plain http to port 9092 of each port pod), so the chart adds a
  NetworkPolicy that lets only `dbtrail-0` reach that port; the PostgreSQL
  port stays open to every pod. It holds only where your network plugin
  enforces NetworkPolicy (on EKS, the VPC CNI with network policy turned
  on). `port.networkPolicy: false` leaves it out, for a Prometheus that reads
  `/metrics` there, for one.
- No PodDisruptionBudget covers the port pods: they follow `dbtrail-0`'s
  node, so a node drain moves them all together, and a budget that kept one
  serving stopped the drain for good on EKS. `podDisruptionBudget.enabled`
  leaves them out too.
- **Draining `dbtrail-0`'s node closes the port for a few minutes.** A drain
  moves `dbtrail-0` and every port pod to another node, and the port is closed
  until they are up there: 248 s on EKS, because the new pods wait until the
  old ones are gone and Kubernetes retries pods it could not place only every
  5 minutes. Step 2 of the design (port pods spread over several nodes, each
  with its own copy) is what keeps the port open through a drain or a lost
  node.
- A lost node still closes the port: everything on it moves together.
- Going from 0 to port pods (or back) is an upgrade that moves the port: it
  is closed until the new pods are ready.

## A history store of your own

Instead of the `dbtrail-history-0` pod, the history can live on a server you
already run. That server must run the engine of the chart's own history store
(the image in `historyStore.image`), version 8.0 or newer. Choose before the
first `server add`: changing it later does not move the history. Make the Secret before the install:

```bash
kubectl create namespace dbtrail
kubectl -n dbtrail create secret generic dbtrail-index \
  --from-literal=INDEX_DSN='user:password@tcp(host:3306)/bintrail_index'
```

and name it in `my-values.yaml`, where it must stay (an upgrade without it
starts a new, empty history store of the chart's own):

```yaml
historyStore:
  externalDsnSecret: dbtrail-index
```

**On Amazon RDS with Multi-AZ** (a standby in another zone that takes over
when the primary fails), with the engine of `historyStore.image`, in the same
VPC as the cluster:

- Network: let TCP 3306 into the instance's security group from the cluster
  security group, the one EKS gives its managed nodes
  (`aws eks describe-cluster --name <cluster> --query cluster.resourcesVpcConfig.clusterSecurityGroupId`).
  The instance does not need to be publicly accessible.
- IAM: nothing. DBTrail logs in with the password in the DSN.
- A user of its own. DBTrail creates the database named in the DSN, and one
  more for each server you add, so it needs these privileges on all databases:

  ```sql
  CREATE USER 'dbtrail_idx'@'%' IDENTIFIED BY <choose a password>;
  GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX,
    CREATE TEMPORARY TABLES, LOCK TABLES, CREATE VIEW, SHOW VIEW, REFERENCES
    ON *.* TO 'dbtrail_idx'@'%';
  ```

- In the DSN, the instance's endpoint, never the address of one of its hosts:
  after a failover the endpoint's name points to the new primary. The
  connection is not encrypted: RDS does not require it by default for version
  8.4, and the DSN has no setting for the RDS certificate authority.

A forced failover (`aws rds reboot-db-instance --force-failover`), measured
twice on EKS 1.37 with DBTrail 0.171.0, PostgreSQL 17 as the source taking 50
changes a second:

- Capture stopped writing for about 32 seconds and started again by itself,
  40 seconds after the failover was asked for. It caught up within 2 seconds.
  The history store refused connections for about 16 of those seconds; capture
  then waits 15 seconds before it tries again. The replication slot kept the
  changes of that time, and none was lost.
- Port 5433 and the web interface kept answering: a client that connected
  twice a second never got an error, and its `SELECT count(*)` kept up with
  the source.
- No pod restarted. The pod's log says, once per failover:

  ```
  level=ERROR msg="this process lost its capture lock: it stops writing to this index and waits to take the lock back"
  level=WARN msg="could not start capture again after losing the capture lock; retrying" ... delay=15s
  ```

- 50,760 inserts, updates and deletes on the source; 50,760 in the history,
  none twice, and replaying the history gave the source's table row for row.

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

Uninstalling also leaves DBTrail's replication slot on your PostgreSQL. Its
name is `bintrail_` and the database's name (`bintrail_shop` here).
PostgreSQL keeps WAL for a slot until the slot is dropped, so a forgotten
slot can fill the source's disk. Once DBTrail is gone for good, drop it,
connected to that database:

```sql
SELECT pg_drop_replication_slot('bintrail_shop');
```

`SELECT slot_name, active FROM pg_replication_slots;` lists the slots. An
install that takes the history back needs the slot, so drop it only with
the history.

## What was tested

k3s 1.37.3 on one ARM64 node (32 GB, `local-path` volumes), Helm 3.22.1,
DBTrail 0.165.0 with the chart's default resources, and PostgreSQL 17 in the
cluster as the source. Install, `server add`, the first copy, 1.2 million
rows, and a client that inserted rows the whole time while the capture pod
was deleted, and the chart uninstalled and installed again: 2,704 rows it was
told were saved, 2,704 in the history, none twice. A `count(*)` on port 5433
was answered by the copy with the source's number.

EKS 1.37 on three nodes of 8 GB, DBTrail 0.168.0 with the smaller numbers
above, and PostgreSQL 17 in the cluster with 5 million orders: the steps of
this page, an application writing the whole time, and 4 heavy reports at a
time on port 5433. No pod restarted or ran out of memory, and 18 of 500
reports went to the source for lack of memory, as said above.
