# DBTrail on Kubernetes, with Helm

The chart in [`deploy/helm/dbtrail`](../deploy/helm/dbtrail) installs DBTrail
for **MySQL and MariaDB** sources: capture, the web interface, the MySQL port
(3309) and the history store. It runs the services of `docker-compose.yml`,
with their defaults. PostgreSQL servers have a chart of their own,
`deploy/helm/dbtrail-postgres`, with
[its guide](../deploy/helm/dbtrail-postgres/README.md).

It starts two pods:

| Pod | What runs in it | Its volume |
|---|---|---|
| `dbtrail-0` | the console (capture, snapshots, the web interface) and the router (port 3309), two containers | `dbtrail-state`: saved servers, logins, the snapshots |
| `dbtrail-history-0` | a MySQL 8.4 LTS of DBTrail's own, the history store | `dbtrail-history` |

Kubernetes runs that MySQL and restarts it; DBTrail's program does not. Its
disk, its backups and its upgrades are yours ([SUPPORT.md](SUPPORT.md)).

## Install

You need `kubectl`, Helm 3 or 4, and a default StorageClass. A new EKS cluster
has none: its `gp2` class is not the default. Add the EBS CSI driver add-on, with its IAM
permissions, then mark a class as the default or name it in `state.storageClass` and
`historyStore.storageClass`. Without one, both volumes stay `Pending` with "no
storage class is set".

The two pods ask for 15.2 GB of memory and 2.25 CPUs in all, the 16 GB machine
that is the smallest DBTrail supports ([capacity.md](capacity.md)), in shares of
0.4, 0.3 and a quarter ([docker.md](docker.md)). The pod with capture is the
larger one, 11.2 GB. A pod that stays `Pending` with `Insufficient memory`
needs a larger node.

Every value you set goes in one file, `my-values.yaml`; an empty file is fine.
Upgrades read it again (see [Upgrade](#upgrade)). To try DBTrail on a small
database, these smaller numbers ran on two nodes of 8 GB. Change them all
together, never only a limit, and keep `historyStore.bufferPool` a quarter of
the history store's limit:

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

Install the newest release. The chart of each release installs that release
of DBTrail:

```bash
tag=$(curl -fsSL https://api.github.com/repos/dbtrail/dbtrail/releases/latest | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p')
git clone --depth 1 --branch "${tag:?no release found}" https://github.com/dbtrail/dbtrail "dbtrail-$tag"
touch my-values.yaml
helm install dbtrail "dbtrail-$tag/deploy/helm/dbtrail" -n dbtrail --create-namespace -f my-values.yaml
kubectl -n dbtrail rollout status statefulset/dbtrail
```

### A user in your MySQL

DBTrail connects from a pod, so the user's host is the **pod network** of your
cluster (`10.42.%` on k3s; on EKS the VPC range, `192.168.%` for a cluster made
by eksctl; ask your cluster for its own). Any pod of the cluster
can then try that login: its password, and a NetworkPolicy if you have one, are
what stop it. For a MySQL outside the cluster, the host is the address your
nodes leave with.

```sql
CREATE USER 'dbtrail'@'10.42.%' IDENTIFIED BY <quoted password>;
GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO 'dbtrail'@'10.42.%';
GRANT SELECT, SHOW VIEW ON shop.* TO 'dbtrail'@'10.42.%';

-- the account port 3309 sends light reads to your MySQL with
CREATE USER 'dbtrail_fwd'@'10.42.%' IDENTIFIED BY <another quoted password>;
GRANT SELECT ON shop.* TO 'dbtrail_fwd'@'10.42.%';
```

For MariaDB the grants are in [mariadb.md](mariadb.md).

Keep the binary logs 2 days or more, so a restart of DBTrail or a long copy
does not leave a gap:

```sql
SET PERSIST binlog_expire_logs_seconds = 172800;
```

### Add it, and take the first copy

The two logins go in on standard input, so no file with the passwords is left
behind:

```bash
printf '[client]\nhost=%s\nuser=dbtrail\npassword=%s\n[dbtrail-forward]\nuser=dbtrail_fwd\npassword=%s\n' \
  "<host of your MySQL>" "<password>" "<another password>" \
  | kubectl -n dbtrail exec -i dbtrail-0 -- dbtrail server add --defaults-file /dev/stdin --name shop --schemas shop
kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run shop
```

Every `dbtrail` command runs that way: `server list`, `snapshot status shop`,
`port status`, `user set-password` (with `-it` for a command that asks for a
password).

With **Percona XtraDB Cluster**, the host is the Service of HAProxy
(`<cluster>-haproxy.<namespace>.svc.cluster.local`), not one node: capture then
follows the writer by GTID.

**On Percona XtraDB Cluster, DBTrail requires `gtid_mode=ON` and
`enforce_gtid_consistency=ON` on every node.** Then a capture restart (a pod
restart is enough) that lands on another node of the cluster keeps the MySQL
port's fresh mode on. With GTIDs off, capture follows binary log positions,
which each node numbers on its own, and that restart stops fresh mode for one
to two hours. The source checks (the web interface's
doctor, and `bintrail doctor`) warn when a cluster node
has GTIDs off; the daemon log says it at every start.

> **After a failover of the cluster, take a full copy:**
> `kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run shop`. Each node
> numbers its binary logs on its own. When the writer went to another node and back
> between two updates of the copy (once on 0.160.0 and once on 0.161.0), the
> history kept every change, and the copy missed the rows written through the other
> node (546 and 500), with no warning, until a full copy was taken. The same
> may also happen with other Galera clusters behind a load balancer. It is not fixed yet
> ([#3497](https://github.com/dbtrail/dbtrail/issues/3497)).

## Use it

**The MySQL port.** From a pod: host `dbtrail-mysql.dbtrail.svc.cluster.local`,
port 3309. The user `shop@copy` reads the copy alone, which is what heavy
reports want; `shop` sends light reads to your MySQL and heavy ones to the
copy. For an application or a BI tool, connect as `shop`. The user
`shop@copy` refuses some statements those tools send on their own, such as
`ROLLBACK` and `SHOW GRANTS`. The password is in the Secret:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.port-password}' | base64 -d; echo
kubectl -n dbtrail run client --rm -it --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u shop@copy -p --default-character-set=utf8mb4
```

Type nothing while the client's pod starts: what you type then shows on
screen and is still sent to the client. When kubectl prints "If you don't
see a command prompt, try pressing enter.", do not press Enter: that sends
an empty password and ends the session. Type the password, which does not
show, then press Enter; the client never shows its own password question.

Keep `--default-character-set=utf8mb4`. The `mysql` client takes its character
set from the locale, and a pod, a container or a cron job usually has none: the
client then asks for `latin1`, and the port sends every heavy statement of `shop`
to your MySQL, because the copy answers in utf8mb4 (the port's log says
`character_set_results = latin1`). Measured on a 5.8 GB source: the same three
reports took 23 to 121 seconds on MySQL that way, and 3 to 6 seconds from the
copy with the option.

An application takes it with a `secretKeyRef` to the key `port-password`. DBTrail
also makes a password of its own when the first server is added; both open the
port. `dbtrail port connect` does not work inside the pod: the image has no
MySQL client. The port's certificate, for `--ssl-mode=VERIFY_CA --ssl-ca=`:

```bash
kubectl -n dbtrail exec dbtrail-0 -- dbtrail port cert > dbtrail-port.pem
```

**The web interface**, at http://127.0.0.1:8090 while this runs, user `admin`:

```bash
kubectl -n dbtrail port-forward svc/dbtrail 8090
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.web-password}' | base64 -d; echo
```

A password changed in the web interface stays, and the Secret then holds the old
one. Behind an Ingress, terminate TLS there and name its host in
`console.allowedHosts`.

**A read-only token for monitoring programs.** A program that watches capture
(a dashboard, an operator's plugin) does not need the `admin` login. The key
`monitoring-token` of the Secret reads the server list and each server's
capture state, and nothing else: `GET` requests only, no row data
([Monitoring token](console.md#monitoring-token)). A program in the cluster
takes it with a `secretKeyRef` to that key and sends it as
`Authorization: Bearer <token>` to
`http://dbtrail.dbtrail.svc.cluster.local:8090/api/servers`. To read it:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.monitoring-token}' | base64 -d | grep . || { echo 'no monitoring-token read: the Secret has no such key (the token is off), or kubectl failed above' >&2; false; }
```

- The chart makes it with the passwords and keeps it the same way: an upgrade
  reads it back, and uninstall leaves it. An upgrade from a chart without it
  adds it and restarts `dbtrail-0`.
- Only the web interface reads it, once, at start. After a change to the key,
  restart `dbtrail-0`: `kubectl -n dbtrail rollout restart statefulset/dbtrail`.
- The chart and the image come from the same release. An `image.tag` older
  than the first release with the monitoring token ignores the variable
  without a word, and programs get `401`.
- With `helm template` or Argo CD and no `existingSecret`, the token changes
  at every sync like the passwords, and the web interface keeps the old one
  until `dbtrail-0` restarts: programs get `401` until then.
- With `existingSecret` the key is optional. Without it `dbtrail-0` starts as
  usual, its log has an error saying the token file cannot be read, and the
  token is off (`GET /api/capabilities` says `invalid`). Give it a value of its
  own: helm install and upgrade refuse one that repeats a password of the
  same Secret.
- It is not set in `console.env` (refused) or `console.envFromSecret`: set two
  ways, the web interface turns it off.
- The chart's NetworkPolicy covers only the router pods, so a program in
  another namespace reaches port 8090. Where your cluster denies that by
  default, allow the program's namespace (`monitoring` here). A policy that
  selects `dbtrail-0` lets in only what some policy allows: in a cluster that
  does not deny by default, this one alone would close `dbtrail-0`'s other
  ports (the MySQL port, the metrics) to every other pod.

  ```yaml
  apiVersion: networking.k8s.io/v1
  kind: NetworkPolicy
  metadata: {name: dbtrail-monitoring, namespace: dbtrail}
  spec:
    podSelector:
      matchLabels: {app.kubernetes.io/instance: dbtrail, app.kubernetes.io/component: server}
    policyTypes: [Ingress]
    ingress:
      - from:
          - namespaceSelector:
              matchLabels: {kubernetes.io/metadata.name: monitoring}
        ports:
          - {port: 8090, protocol: TCP}
  ```
- Under a cluster domain other than `cluster.local`, name the host the
  program uses in `console.allowedHosts`: the web interface answers `403` to a
  name it does not know.

**A token for a program that reads change history.** The key `history-token`
of the Secret reads the change history of the databases DBTrail captures and
writes the SQL that undoes a change, on a fixed list of routes
([History token](console.md#history-token)). It reads row data for every
server the web interface knows, so give it only to a program that sends
`X-Bintrail-Server` with the id of the database it shows, on every request;
without the header a request reads the default server. A program in the
cluster takes it with a `secretKeyRef` to that key and sends it as
`Authorization: Bearer <token>`. To read it:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.history-token}' | base64 -d | grep . || { echo 'no history-token read: the Secret has no such key (the token is off), or kubectl failed above' >&2; false; }
```

The chart makes it and keeps it like `monitoring-token`: an upgrade adds it and
restarts `dbtrail-0`, and it is not set in `console.env`. A step that runs
when the pod starts (`history-check`) is the only one that reads the
`history-token` key: it hands the token to the web interface when the key is
set and has a value of its own, and turns the token off otherwise. Then the
web interface starts as usual, its log has an error, and
`GET /api/capabilities` reports `auth.history_token` as `invalid: <reason>`:

- the key is equal to a password of the same Secret or to its
  `monitoring-token` (the reason names the key, never its value);
- the key is empty;
- with `existingSecret`, the Secret has no `history-token` key but has another
  key with "history" in its name, such as `history_token` (the reason names
  that key).

With `existingSecret` and no key with "history" in its name, the token is off
and nothing is logged (`"off"`). helm install and upgrade also refuse a
`history-token` equal to a password or to `monitoring-token` before anything
starts; helm template and Argo CD cannot run that check, and the pod start
check covers them.

- The token is copied when the pod starts, so a change to the key takes
  effect when `dbtrail-0` is recreated
  (`kubectl -n dbtrail rollout restart statefulset/dbtrail`), not when only
  its web interface container restarts.
- With `helm template` or Argo CD and no `existingSecret`, the token changes
  at every sync like `monitoring-token`, and the web interface keeps the old
  one until `dbtrail-0` is recreated: programs get `401` until then.

**A token for a program that adds a database.** The key `registration-token`
of the Secret adds a database running in the same cluster, starts its capture,
changes the user it is captured with and lets the ports forward with the
capture account, on `GET /api/servers`, `POST /api/servers`,
`POST /api/servers/{id}/monitor/start`,
`POST /api/servers/{id}/source-login` and `PUT /api/servers/{id}/route`
(with `{"capture_account": true}` only)
([Registration token](console.md#registration-token)). The database is
named by its service, `<service>.<namespace>.svc` or
`<service>.<namespace>.svc.cluster.local`; an IP address or a name outside
the cluster is refused. The check is on the name only: a Service of type
`ExternalName` can still point outside the cluster. It reads no rows. On a
DBTrail with no database yet, where nobody turned the port on or off, the
first database it adds turns the port on, as `dbtrail server add` and the
web interface's Connect screen do. A DBTrail that already has databases
keeps the port as it is: run `dbtrail port on` once. The token's answer
never carries the port's password: clients connect with the key
`port-password`. To read the token:

```bash
kubectl -n dbtrail get secret dbtrail -o jsonpath='{.data.registration-token}' | base64 -d | grep . || { echo 'no registration-token read: the Secret has no such key (the token is off), or kubectl failed above' >&2; false; }
```

The chart makes it and keeps it like `history-token`, and a step at pod start
(`registration-check`) checks it the same way, with one more key it must
differ from: `history-token`. A Secret of yours without the key starts with
the token off and nothing logged; a key with "registration" in its name, such
as `registration_token`, is reported with its name.

**Several routers.** The web interface can read the status of every pod that
serves the port and add them up: set `BINTRAIL_CONSOLE_ROUTER_URL` (and
`BINTRAIL_CONSOLE_PG_ROUTER_URL` for PostgreSQL) to `dns+http://<service>:9091`,
where `<service>` is a headless Service (`clusterIP: None`) over the router
pods. Its name resolves to one address per pod and is looked up at every
read. That Service needs `publishNotReadyAddresses: true`: a headless Service
leaves out the pods that are not ready, and the page could then never show a
router as **Not ready**, only one fewer router. Both routers serve their
status beyond `127.0.0.1` only with a token (`BINTRAIL_ROUTER_STATUS_TOKEN` and
`BINTRAIL_PG_ROUTER_STATUS_TOKEN`, sent by the web interface as
`BINTRAIL_CONSOLE_ROUTER_TOKEN` and `BINTRAIL_CONSOLE_PG_ROUTER_TOKEN`). With
`port.replicas` (below) the chart sets all of this up. Without it the router
runs inside `dbtrail-0`. The MySQL router still serves its status on the pod
network (port 9091, where the probes and Prometheus read `/metrics`), so it
asks for a token there too, and the web interface reads it on `127.0.0.1` with
that token. The token is a file on the state volume,
`/var/lib/bintrail/router-status-token`, that `dbtrail-0` makes once when it
first starts (its `status-token` step); the routers and the web interface read
it from there. There is nothing to set, and it stays the same through
`helm template` and Argo CD. To change it, delete that file in `dbtrail-0`
and restart `dbtrail-0` and the router pods.

**The port in pods of its own.** By default (`port.replicas: 0`) the router is
a container of `dbtrail-0`, and the port closes while that pod restarts: an
upgrade, a deleted pod, a crash. With `port.replicas: 2` the port is served
by two router pods of their own (a Deployment, `dbtrail-router`):

```yaml
port:
  replicas: 2
  drainTimeoutSeconds: 30   # what a stopping router pod gives running statements
```

- The router pods read `dbtrail-0`'s state volume (the logins, the port's
  settings and the copy), read-only, so they run on `dbtrail-0`'s node: the
  volume is a `ReadWriteOnce` disk. The router pods must run where
  `dbtrail-0` runs (a required pod affinity on it): they follow it and never
  pick the node, and wait `Pending` until it is placed. `dbtrail-0` prefers
  their node (a preferred affinity), so a new `dbtrail-0` goes back to it, but
  is never held there. They get `server`'s `nodeSelector` and `tolerations`
  (not its `topologySpreadConstraints`). The node needs room for `dbtrail-0`
  and every router pod: with the default resources, `dbtrail-0` and two router
  pods ask for 16 GB (with `port.replicas: 1`, room for one more during an
  upgrade). Router pods that do not fit stay `Pending`.
- If `dbtrail-0` starts on another node while router pods are still running
  on the old one (their node was full, say), it waits for the volume
  (`kubectl describe pod dbtrail-0` shows `Multi-Attach`). Delete the router
  pods: `kubectl -n dbtrail delete pod -l app.kubernetes.io/component=router`.
  The volume is then free, and the new router pods follow `dbtrail-0`. If
  `dbtrail-0` itself stays `Pending`, `kubectl describe pod dbtrail-0` says
  why (most often no node with room in its volume's zone).
- The port's Service (`dbtrail-mysql`) sends clients only to router pods whose
  `/readyz` says ready. A router pod that is stopped leaves the Service at
  once, keeps answering for 10 seconds while every node learns it, then takes
  no new connections and gives running statements `drainTimeoutSeconds`.
  Its grace period is that plus 30 seconds.
- A router pod is ready only while the port is open: from the first server
  added, until it is turned off in the web interface. Before that, and while
  it is off, `kubectl rollout status deployment/dbtrail-router` waits, and so
  does `helm install --wait` (or `helm upgrade --wait`) with `port.replicas`:
  on a new install it does not finish until you add a server. Install
  without `--wait`, or give it a `--timeout` and add the server meanwhile.
- The web interface reads every router pod's numbers through a headless
  Service (`dbtrail-port-routers`) and adds them up.
- The router pods are not given the web interface's address
  (`BINTRAIL_ROUTER_CONSOLE_URL`), so the web console's login cannot run
  replication statements (`CHANGE REPLICATION SOURCE TO`, `START REPLICA`)
  through the port: the password it checks there would cross the pod network
  in clear text. Use `port.replicas: 0` for them.
- The routers' status asks for a token, which travels in clear text inside
  the cluster; a NetworkPolicy lets only `dbtrail-0` reach it
  (`port.networkPolicy`, default `true`; it holds only where your network
  plugin enforces NetworkPolicy, on EKS the VPC CNI with network policy turned
  on; `false` for a Prometheus that reads `/metrics` there).
- No PodDisruptionBudget covers the router pods. They follow `dbtrail-0`'s
  node, so a node drain has to move them all together; a budget that kept one
  serving stopped the drain for good on EKS (the evicted router could not
  start again while the kept one held the node). The chart's own budget
  (`podDisruptionBudget.enabled`) leaves the router pods out for the same
  reason.
- **Draining `dbtrail-0`'s node closes the port for a few minutes.** A drain
  moves `dbtrail-0` and every router pod to another node, and the port is
  closed until they are up there. On EKS that took 22 s (MySQL) and 248 s
  (PostgreSQL): the new pods wait until the old ones are gone, and Kubernetes
  retries pods it could not place only every 5 minutes. With the router inside
  `dbtrail-0` (`port.replicas: 0`) a drain closed it 21 to 101 s. Step 2 of
  the design (router pods spread over several nodes, each with its own copy)
  is what keeps the port open through a drain or a lost node.
- A lost node still closes the port: everything on it moves together.
- Each router pod has its own connections to your MySQL, the history store
  and its own memory limit (`router.resources`).
- `BINTRAIL_ROUTER_DRAIN_TIMEOUT` is not set in `router.env` with
  `port.replicas`: set `port.drainTimeoutSeconds`, which also sets the grace
  period.
- Going from 0 to router pods (or back) is an upgrade that moves the port: it
  is closed until the new pods are ready.

**The port on several nodes, each router pod with a copy of its own.** With
`port.ownCopy.enabled` the router pods no longer read `dbtrail-0`'s volume:
each has a volume of its own and runs on any node, so a node lost, `dbtrail-0`'s
too, leaves the router pods of the other nodes answering
([#3888](https://github.com/dbtrail/dbtrail/issues/3888)):

```yaml
port:
  replicas: 2          # 2 or more, for the port to stay open when a node is lost
  ownCopy:
    enabled: true
    size: 50Gi         # room for every server's snapshots
```

- The router pods are a StatefulSet (`dbtrail-router`), spread over the nodes
  where the cluster can (`port.ownCopy.topologySpreadConstraints`,
  `nodeSelector`, `tolerations` and `affinity` for a placement of yours).
  Each pod has a volume of `port.ownCopy.size`, kept when the pod or the
  release is deleted.
- A second container in each router pod, `follow`, keeps that volume like
  `dbtrail-0`'s: the server list, the port's settings and certificate, and
  each server's newest snapshots. Every 15 seconds it asks `dbtrail-0`
  (Service `dbtrail-follow`, port 8443, TLS, a token on every request). A
  table a snapshot did not change is not moved again. How it works:
  [A router on another machine](time-travel-sql.md#a-router-on-another-machine-with-a-copy-of-its-own).
- What is served on 8443 holds each server's passwords. The token and the
  certificate are in the chart's Secret (`follow-token`, `follow-tls.crt`,
  `follow-tls.key`; the chart makes a certificate good for ten years). With a
  Secret of yours (`existingSecret`), add the three keys: the certificate
  must be valid for the name `<release>-follow`. With `helm template` or
  Argo CD use a Secret of yours: the chart's would be made anew at every sync.
- **While `dbtrail-0` is away**, the router pods answer from the snapshot
  they have plus the changes already in the history store. Nothing new is
  captured until `dbtrail-0` is back. **While the history store is away too**,
  they answer from the snapshot alone, and `SHOW WARNINGS` says so.
- The disk: each router pod holds a copy of every server's snapshots, so the
  copy is on disk once on `dbtrail-0` and once per router pod.
- A PodDisruptionBudget (`podDisruptionBudget.enabled`) covers the router
  pods here, one at a time, with 2 or more.
- With one router pod the port closes while that pod is replaced in an
  upgrade. Use 2 or more.
- A server whose snapshots are only in S3, and the PostgreSQL chart, are not
  covered yet. A server removed in the web interface leaves the port of every
  router pod, but its snapshot folder stays on their volumes.
- A node that replaces a lost one must carry the labels your `nodeSelector`s
  ask for (labels of the node group, not put by hand on one node): on EKS the
  replacement node came without a label put by hand, and `dbtrail-0` would
  not have started on it.
- Keep the history store off the router pods' nodes if you can
  (`historyStore.nodeSelector` or `affinity`): while it is unreachable, a
  router pod answers from the snapshot alone, and slowly while its
  connections to it hang (below).
- **Measured on EKS 1.37** (three m7g.large nodes, one per zone, gp3 volumes,
  a MySQL 8.4.9 source with one table of 5 million rows, a client asking the
  port's Service once a second, 100 rows updated a second):
  - The first snapshot (13 s) was on each router pod 5 and 8 s later; a
    refresh, 12 to 15 s later (the follow container asks every 15 s).
  - **`dbtrail-0`'s node stopped** (the EC2 instance, no cordon, no drain):
    the client got no error and no slower answer. Answers held what was
    captured until the stop, and were complete again 6 min 18 s later, when
    `dbtrail-0` was up on a new node (2 min 25 s for the new node, 3 min 32 s
    for its volume to detach from the stopped instance).
  - **A router pod's node stopped, with the history store on it**: one
    statement of the client was cut, and for 58 s the other router pod
    answered in 1 to 10 s instead of 0.3 s, while its connections to the
    history store hung. For 71 s answers were the snapshot's (about 30 s
    older), then complete again when the history store was back (77 s). The
    lost router pod was ready again after 6 min 30 s, almost all of it its
    volume.
  - Not measured: a router pod's node lost without the history store on it,
    more or larger tables, a drain, a zone lost, PostgreSQL.
- Every pull request that touches the chart installs it this way on a
  three-node kind cluster and stops nodes
  (`deploy/helm/test-cluster-own-copy.sh`).

**A second DBTrail pod that waits on another node.** With `port.ownCopy`
alone, a lost node keeps the port answering, but nothing new is captured until
`dbtrail-0` is up again, which takes minutes while its volume moves. With
`server.standby.enabled` the chart runs a second pod like it, `dbtrail-standby-0`,
on another node and with a state volume of its own
([#3888](https://github.com/dbtrail/dbtrail/issues/3888)):

```yaml
port:
  replicas: 2
  ownCopy:
    enabled: true
server:
  standby:
    enabled: true
```

- One of the two pods has the turn: it captures, makes the snapshots and
  serves the web interface. The turn is a lock in the history store. The
  other pod waits: every 15 seconds it brings the first one's whole state
  folder and each server's newest snapshots to its own volume, the way a
  router pod's `follow` container does, and it runs nothing else.
- When the pod that has the turn stops, or its node is lost, the other takes
  the turn and starts on its own volume, from the last position saved in the
  history store. A pod whose node went silent is not waited for: after 15
  seconds without a word from it, the pod that waits ends its sessions on the
  history store and takes the lock.
- The pod that lost the turn stops by itself when it notices (within 10
  seconds of not reaching the history store), is started again by
  Kubernetes, and waits. Which of the two has the turn does not matter: the
  chart gives both the same settings.
- Only the pod that has the turn is ready (`/api/active`), so the Services
  of the web interface, the port and `dbtrail-follow` reach that one. The
  pod that waits shows `0/1` in `kubectl get pods`, as long as it waits:
  that is how it should look. `kubectl logs dbtrail-standby-0` says which
  one it is (`standby: this DBTrail has the turn`, or `another DBTrail has
  the turn`).
- The `dbtrail` command answers in the pod that has the turn. Where this
  guide writes `kubectl exec dbtrail-0 -- dbtrail ...`, use the pod that
  shows `1/1`: `dbtrail-0` or `dbtrail-standby-0`. In the other one the
  command gets a 503. The OpenEverest tab's command to copy always names
  `<release>-0`.
- The state volume is there twice (`state.size` each), and each server's
  snapshots with it.
- **Turning the option on, or off, in a release that exists** needs one
  command first, which removes the StatefulSet and leaves its pod running
  (the upgrade says so, and names it):
  `kubectl delete statefulset dbtrail --cascade=orphan`. With the option
  the two StatefulSets replace a pod that is not ready, which Kubernetes
  does only for a StatefulSet made that way (`podManagementPolicy:
  Parallel`), and that part of a StatefulSet cannot be changed. Without it
  an upgrade would leave the pod that waits as it was.
- The two pods never share a node, unless you set `server.affinity`
  yourself. With one node they may run on, the second stays Pending.
- **Measured in containers**, not on a cluster (MySQL 8.4 as the history
  store, the network of the one that had the turn cut, five times): the
  other one's web interface answered after 32 to 35 seconds and capture had
  caught up after 43 to 48 seconds. Every change written at the source
  during those cuts was in the history once. Add what your cluster takes to
  see the pod as ready (the chart asks every 5 seconds).
  On a three-node kind cluster (Kubernetes 1.35, the node paused so that
  it goes silent): the pod that waited was ready after 35 seconds, the port
  had the changes made after that 46 seconds after the node went silent,
  and the 800 changes of the run were in the history once each.
- **Measured on EKS 1.37** (three nodes, one per zone, gp3 volumes, a MySQL
  8.4 source with one table of 5 million rows and 93 rows updated a second,
  a client asking the port's Service once a second; one run of each):
  - The node of the pod that had the turn stopped (the EC2 instance, no
    cordon, no drain), once in each direction: the other pod was ready
    after 21 and 16 seconds, the port answered with changes made after the
    stop after 19 and 17 seconds, the web interface after 27 and 17
    seconds. The client got no error and no slower answer. Without the
    option the same loss stopped capture for 6 min 18 s.
  - The pod of the stopped node ran again about 6 min 12 s later, almost
    all of it its volume leaving the stopped instance, and waited. **For
    those minutes there is no pod that waits.** It then had the newest
    snapshot within 2 seconds of each one.
  - The 142,400 changes written during the run, with both stops in it,
    were in the history once each.
  - Not measured there: a node that goes silent without stopping, the
    history store's node lost, a replacement in another zone, both pods
    down.
- The pod that waits fails its readiness check on purpose, so the cluster's
  events list `Readiness probe failed: HTTP probe failed with statuscode:
  503` for it, for as long as it waits.
- What is not covered:
  - The history store is still one pod. While its node is lost capture
    waits for it, with or without this option. `historyStore.replica`
    (below) or a MySQL of yours that survives a node
    (`historyStore.externalDsnSecret`) removes that.
  - `helm upgrade` restarts both pods, one StatefulSet each, at the same
    time: capture stops for as long as a restart takes, as without this
    option (about 8 seconds on EKS).
  - A file removed from the state folder of the pod that has the turn stays
    on the other's volume.
  - If both pods are down and the one that waited comes up first, it starts
    with what it had brought until then: up to 15 seconds behind for the
    saved settings, one refresh behind for the snapshots, which the next
    refresh brings up to date. Capture's position is in the history store
    and is not affected.
  - With `performance_schema` off in the history store, only the lock's
    session of a silent pod is ended, not its others: a batch that pod had
    already sent can still be written after the other one started. The
    chart's own history store has it on.
  - The PostgreSQL chart, and a server whose snapshots are only in S3.
- Every pull request that touches the chart installs it this way on a
  three-node kind cluster, pauses the node of the pod that has the turn
  (it goes silent with its connections open, as a lost node does), and
  counts the changes in the history (`deploy/helm/test-cluster-standby.sh`).

**A second history server on another node.** The history store is one MySQL
pod on one volume: while its node is lost nothing is captured and nothing new
is answered. With `historyStore.replica.enabled` the chart runs a second one
like it, `dbtrail-history-b-0`, on another node and with a volume of its own,
and DBTrail keeps one of the two as the server that takes the writes and the
other as its replica ([#3888](https://github.com/dbtrail/dbtrail/issues/3888)):

```yaml
historyStore:
  replica:
    enabled: true
    takeoverAfter: 20s   # the default
    binlogHours: 24      # the default
server:
  standby:
    enabled: true        # with port.ownCopy, above
```

- DBTrail's server pod does it, with SQL statements and nothing else: it
  never starts, stops or installs a MySQL. Kubernetes runs the two servers,
  and starts one again when it stops. With `server.standby` both DBTrail
  pods do it, and either one is enough.
- At first the server that holds the history is the writable one, and the
  other is made from it: a whole copy (MySQL's `CLONE`), after which that
  server restarts and replicates. On a history store that exists this takes
  as long as copying it does.
- When the writable server has been out of reach for `takeoverAfter`, and
  its replica has lost it too (it notices after 10 silent seconds), the
  replica first applies what it had received and then takes the writes.
  The DBTrail pod that had the turn then stops and is started again by
  Kubernetes, and whichever of the two asks first takes the turn on the
  new server (the one that waited, or the same pod started again). Capture
  goes on from the position that server holds. (With one DBTrail
  pod, it is that pod that starts again. Kubernetes waits longer before
  each restart of a container that stopped several times in ten minutes,
  up to five minutes.) Capture writes its
  position and the changes it stands for in one transaction, so wherever
  the replica had got to, no change is lost and none is there twice.
- The server that comes back becomes the replica of the one that took over.
  If it had written something the other never got, it is replaced by a
  whole copy of the other, and what it alone had is gone: the changes
  captured are not among that, because capture reads them again from the
  source, from the position the new server holds.
- Only the writable server is ready, so the Service `dbtrail-history`
  reaches that one. The replica shows `0/1` in `kubectl get pods`, as long
  as it is the replica: that is how it should look. `kubectl logs
  dbtrail-0 | grep "history store pair"` says which is which and every
  change made.
- A history server that starts takes writes for a few seconds, until
  DBTrail makes it read-only (1 to 7 seconds on EKS). It is not ready in
  that time, so the Service sends it nothing; a client that connects to
  that pod by its own address could write there, and such a write is lost
  when the server is made the replica.
- `helm upgrade` restarts both history servers together with the DBTrail
  pods: capture stopped for 19 to 20 seconds on EKS, with no change of
  writable server.
- The history store writes a binary log, which replication needs: writes
  were 10 to 12% slower with it in a container test, and the volume holds
  `binlogHours` of that log besides the history. A replica that was away
  for longer than that is made again from a whole copy. The history is
  there twice (`historyStore.size` each).
- The two servers never share a node, unless you set
  `historyStore.affinity` yourself. With one node they may run on, the
  second stays Pending. A history store that already held the history
  works alone meanwhile; a new, empty one waits for the second.
- **Turning the option on, or off, in a release that exists** needs one
  command first, as `server.standby` does and for the same reason (the
  upgrade says so, and names it):
  `kubectl delete statefulset dbtrail-history --cascade=orphan`. Before
  turning it off, see that `dbtrail-history-0` is the writable server
  (`1/1`): the other one and its volume are what goes away. The volume
  `dbtrail-history-b` is kept, as every volume of the chart is.
- **What it does not cover.** Read this before turning it on:
  - Replication is not synchronous. What the writable server had written
    in its last moment and not yet sent is not on the replica. For captured
    changes that does not matter (see above). A setting changed, a server
    added or a schema change recorded in that moment can be missing after
    the change.
  - **A cluster cut in two**, with a DBTrail pod and a history server on
    each side, ends with both servers taking writes, each from its side's
    DBTrail, until the two sides see each other again. Then the server that
    took over last is kept and the other is replaced by a copy of it.
    Captured changes survive that (both sides read the same source); what
    else was written on the side that is replaced does not. Nothing here
    prevents it: there is no third party to break the tie.
  - **While no history server takes writes, the port answers from the
    last snapshot alone**, as it does whenever the history store is out of
    reach: rows as they were at that snapshot, up to one refresh interval
    old, and no error. On EKS that lasted 22 and 24 seconds, with answers
    about 3 minutes old.
  - If the lost node also had the only DBTrail pod, nothing makes the
    change until that pod runs again somewhere. Use `server.standby`, and
    keep the four pods on at least two nodes so that no node has both
    DBTrail pods or both history servers.
  - Without something that starts a stopped MySQL again, the whole copy
    leaves that server stopped. Kubernetes does it.
  - A MySQL of yours (`historyStore.externalDsnSecret`) is not kept this
    way: its replica and its change of server are yours, or your
    provider's (RDS Multi-AZ, below).
  - The PostgreSQL chart.
- **Measured in containers**, not on a cluster (two DBTrail that take
  turns, two MySQL 8.4 history servers, a source written to five times a
  second, the network of the writable server cut, four times): the other
  server took the writes about 30 seconds after the cut (read from the log
  of one cut), and capture had caught up on it 42 to 59 seconds after the
  cut (three of the four timed). The server that came back was the replica
  again within 2 seconds; when it had a row of its own, in a test of the
  two servers alone, the whole copy of a small history took 7 seconds. The
  3,072 changes written at the source were in both servers once each.
  On a kind cluster of five worker nodes (Kubernetes 1.35, with
  `server.standby`, the node of the writable server paused so that it goes
  silent, then the same to the server that took over; six losses in three
  runs): the other server took the writes 30 to 31 seconds after the node
  went silent, and the changes made after it were in the history store 48
  to 81 seconds after it and at the port 50 to 83 seconds after it. The
  1,450 changes of each run were in the history once each. The
  server of the node that came back was the replica again within a second,
  and both then held the same changes.
- **Measured on EKS** (one run, commit f6f156b; EBS volumes, a source that
  changed 20 rows a second, the EC2 instance of the node force-stopped). The node of the writable history server, twice,
  the second time the server that had taken over: the other server took
  the writes after 24 and 23 seconds, new changes were in the history
  after 31 and 37 seconds, and the port answered with rows changed after
  the stop after 30 and 37 seconds. A client that read through the port
  once a second got no error. The lost server was the replica again 6
  minutes 26 and 6 minutes 24 seconds after the stop, nearly all of it
  the wait for its EBS volume to leave the stopped machine, and it went on
  from where it was, with no whole copy; until then there is no second
  server. The node of the DBTrail pod with the turn: capture went on
  after 20 seconds. Both nodes at once: after 41 seconds. At the end the
  46,660 rows changed at the source were in each history server once
  each, through four stopped nodes and two upgrades. The pair formed 40
  seconds after `helm install`, on an empty history store. Not measured:
  a whole copy of a history store that holds history, a replica away for
  longer than `binlogHours`, a server that comes back with writes of its
  own, a node cut off from the network without stopping, a second loss
  before the first server is back.
- Every pull request that touches the chart installs it this way on a kind
  cluster, pauses the node of the writable history server, counts the
  changes in the history, brings the node back, and does it once more
  with the server that took over (`deploy/helm/test-cluster-replica.sh`).

**Who reaches it.** The Services are ClusterIP: nothing is open outside the
cluster, and every pod inside reaches 8090, 3309, and the metrics (9090 and 9091
on the pod). `/metrics` and `/readyz` ask for no password. The router's
`/status` on 9091 asks for the token on the state volume (above), which
travels in clear text inside the cluster; with `port.replicas` a NetworkPolicy lets
only `dbtrail-0` reach 9091 of the router pods (`port.networkPolicy`). Port 8090
is plain HTTP. Every pod also
reaches the history store on 3306 (`dbtrail-history`), and only its password
protects it. Where not every pod is yours, add a NetworkPolicy.

## Settings

**Node size.** The chart ships three files of memory and volume sizes measured
on EKS: `values-small.yaml` (8 GB node, sources up to about 5 GB),
`values-medium.yaml` (16 GB) and `values-large.yaml` (32 GB). Add
`-f deploy/helm/dbtrail/values-medium.yaml` before your own `-f my-values.yaml`;
what to expect from each is in [capacity.md](capacity.md#kubernetes-three-sizes-measured-on-eks).

`values.yaml` is short, and a value that does not exist is refused. Any setting
of [docker.md](docker.md) is an environment variable:

```yaml
console:
  env: {BINTRAIL_CONSOLE_NOTIFY_WEBHOOK: "https://..."}
  envFromSecret: dbtrail-aws      # a Secret of yours with AWS_ACCESS_KEY_ID, ...
router:
  env: {BINTRAIL_CONSOLE_SQL_MEMORY: "4GB"}
  envFromSecret: dbtrail-aws
```

**Where the pods run, and node drains** (DBTrail 0.169.0 and newer). Both are
off by default. `server` and `historyStore` each take Kubernetes' own
`nodeSelector`, `tolerations`, `affinity` and `topologySpreadConstraints`, copied
into that pod as written. To keep the two pods on different nodes, so that one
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

<a id="duckdbs-spatial-extension"></a>
**DuckDB's spatial extension.** The web interface's SQL page and the MCP `sql`
tool need DuckDB's `spatial` extension for a statement that calls one of its
`ST_` functions ([Map functions](console.md#map-functions-on-the-sql-page)).
The image does not carry it. When `dbtrail-0` starts and the file is not on
the state volume, its `duckdb-spatial` step downloads it from DuckDB's own
repository, `https://extensions.duckdb.org` (27 to 29 MB, 73 to 81 MB once
unpacked), for the DuckDB version of the image, and keeps it only when its
SHA-256 is the one the chart has. A restart finds it there and downloads
nothing; an upgrade to an image with another DuckDB downloads that one and
removes the old one. How it ended:

```bash
kubectl -n dbtrail logs dbtrail-0 -c duckdb-spatial
```

When the download fails, the pod starts without the extension and the next
start tries again. A statement that needs it then fails with an error that says
the extension could not be loaded, and the web interface's log
(`kubectl -n dbtrail logs dbtrail-0 -c console`) says why, once an hour.

Everything in `dbtrail-0` waits for the step: capture, the web interface and,
with `port.replicas: 0`, the MySQL port. It took 15 seconds to give up where
nothing answered, and it stops a slow download after 120. The router pods of
`port.replicas` do not have this step: a restart of `dbtrail-0` that waits for
it leaves their port open. In a cluster with no way out to that address, turn
it off:

```yaml
duckdbSpatial:
  download: false
```

and put the file there by hand if you want those functions. The chart's own
lines name the DuckDB version and the platform: `v1_5_6_linux_amd64` is
`v1.5.6` for x86 nodes, `linux_arm64` is for ARM ones. Take the newest version.
On a machine with internet:

```bash
grep ^SPATIAL_SHA_ "dbtrail-$tag/deploy/helm/dbtrail/files/duckdb-spatial.sh"
curl -fsSLO https://extensions.duckdb.org/v1.5.6/linux_amd64/spatial.duckdb_extension.gz
gzip -dc spatial.duckdb_extension.gz | sha256sum
```

The sum has to be the one the chart has for that version and platform: with
`download: false` nothing else checks it. Then, where `kubectl` reaches the
cluster:

```bash
kubectl -n dbtrail exec -i dbtrail-0 -- sh -c '
  d=/var/lib/bintrail/dbtrail-duckdb/v1.5.6/linux_amd64
  mkdir -p "$d" && gzip -dc > "$d/.spatial.new" && mv "$d/.spatial.new" "$d/spatial.duckdb_extension"
' < spatial.duckdb_extension.gz
```

DBTrail finds it with no restart. Do it again when an upgrade brings another
DuckDB version.

With the download on, the folder belongs to the step. At each start of the pod
it checks the file's SHA-256 and removes what is not the build for the image's
DuckDB, a file put there by hand for the next version included: put that one
after the upgrade. When the SHA-256 cannot be computed, it renames the file to
`spatial.duckdb_extension.unchecked`, which nothing loads, and checks it again
at the next start. The step is what checks the file, not the folder's
permissions: the web interface mounts it read-only at `/var/lib/dbtrail-duckdb`,
but runs as the same user and can write it through `/var/lib/bintrail`, the
volume that also holds its logins.

**A history store of your own** (MySQL 8.0 or newer). Nothing is then started
for it. Make the Secret before the install:

```bash
kubectl create namespace dbtrail
kubectl -n dbtrail create secret generic dbtrail-index \
  --from-literal=INDEX_DSN='user:password@tcp(host:3306)/bintrail_index'
```

and name it in `my-values.yaml`:

```yaml
historyStore:
  externalDsnSecret: dbtrail-index
```

Choose before the first server is added: changing it later does not move the
history. Keep it in the file: an upgrade without it starts a new, empty history
store of the chart's own.

**On Amazon RDS for MySQL with Multi-AZ** (a standby in another zone that
takes over when the primary fails), in the same VPC as the cluster:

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
  after a failover the endpoint's name points to the new primary.
  `dbtrail_idx:<password>@tcp(<instance>.<id>.<region>.rds.amazonaws.com:3306)/bintrail_index`.
  The connection is not encrypted: RDS for MySQL 8.4 does not require it by
  default (`require_secure_transport` is off), and the DSN has no setting for
  the RDS certificate authority.
- Two installs can share one instance, each with its own database in the DSN
  and its own server names.

A forced failover (`aws rds reboot-db-instance --force-failover`), measured
twice with each chart on EKS 1.37 and RDS for MySQL 8.4.13 (db.t4g.medium),
DBTrail 0.171.0, while the source took 50 changes a second:

- Capture stopped writing for about 32 seconds and started again by itself,
  40 seconds after the failover was asked for. It caught up within 2 seconds.
  The instance refused connections for about 16 of those seconds; capture then
  waits 15 seconds before it tries again.
- Port 3309 and the web interface kept answering: a client that connected
  twice a second never got an error, and a `SELECT COUNT(*)` as the server's
  own user kept up with the source. A client that asked for the copy alone
  (`<server>@copy`) got the copy as of capture's last write, and for about 2
  seconds of each failover a count from the copy's previous refresh, a few
  minutes older.
- No pod restarted. The pod's log says, once per failover:

  ```
  level=ERROR msg="this process lost its capture lock: it stops writing to this index and waits to take the lock back"
  level=WARN msg="could not start capture again after losing the capture lock; retrying" ... delay=15s error="failed to connect to MySQL server: ... connect: connection refused"
  ```

- 50,749 inserts, updates and deletes on the source; 50,749 in the history,
  none twice, and replaying the history gave the source's table row for row.

After a failover the endpoint points to the standby, which holds no session
from before, so capture took its lock again at once. This does not shorten the
wait described under [When something stops](#when-something-stops), which is
for a DBTrail node that dies while the history store stays up.

**Passwords of your own, or Argo CD.** Helm reads the Secret back from the
cluster on every upgrade. A tool that renders the chart without the cluster
would make new passwords each time, so give it a Secret of yours, with the keys
`index-password` (letters and digits), `web-password` and `port-password`, made
in the namespace before the install like the one above, and name it in
`my-values.yaml`:

```yaml
existingSecret: dbtrail-passwords
```

Make each value with `--from-literal`: a value read from a file that ends in a
line break keeps that line break, and the password then does not work. To move
an existing install to a Secret of yours, its `index-password` must be the one
already in the `dbtrail` Secret: the history store took it on its first start
and does not change it. The key `monitoring-token` is optional (the
monitoring token above is then off); to add it:
`--from-literal=monitoring-token="$(openssl rand -hex 32)"`. The key `history-token`
is optional the same way:
`--from-literal=history-token="$(openssl rand -hex 32)"`.

The router's status token needs nothing: it is a file `dbtrail-0` makes on its
volume, not something the chart renders, so every sync leaves it as it is.
With the PostgreSQL chart and `port.replicas`, also give a certificate of yours
in `port.tlsSecret` (a Secret of type `kubernetes.io/tls`): the chart's own
would be made anew at every sync, and the router pods would serve different
ones.

## Upgrade

Take the newest release in a new folder, and upgrade with your values file:

```bash
tag=$(curl -fsSL https://api.github.com/repos/dbtrail/dbtrail/releases/latest | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p')
git clone --depth 1 --branch "${tag:?no release found}" https://github.com/dbtrail/dbtrail "dbtrail-$tag"
helm upgrade dbtrail "dbtrail-$tag/deploy/helm/dbtrail" -n dbtrail --reset-values -f my-values.yaml
```

With no values file, because you never set a value:

```bash
helm upgrade dbtrail "dbtrail-$tag/deploy/helm/dbtrail" -n dbtrail --reset-values
```

`--reset-values` forgets every value of the last time, a `--set` included, and
keeps only what this command gives: without it Helm goes on with the old ones,
an `image.tag` included. So every value must be in the file. A value that is
missing is lost: without `historyStore.externalDsnSecret` the chart starts a new,
empty history store, and without `existingSecret` it makes new passwords. If you
installed with `--set`, write those values to the file first:
`helm get values dbtrail -n dbtrail -o yaml > my-values.yaml`.

The volumes and the Secret stay. The pod with capture stops before the new one
starts, so there is never a second capture; the port is closed meanwhile.

If the new pod never gets ready (a wrong tag, for example), Kubernetes does not
replace it on its own after you correct it. Delete it:
`kubectl -n dbtrail delete pod dbtrail-0`.

## Uninstall

```bash
helm uninstall dbtrail -n dbtrail
```

It removes the pods and the Services. It **leaves** the two volumes and the
Secret, and an install with the same name takes them again. To delete the
history for good:

```bash
kubectl -n dbtrail delete pvc dbtrail-state dbtrail-history
kubectl -n dbtrail delete secret dbtrail
```

## When something stops

| What | What happens |
|---|---|
| A pod is deleted or crashes | Kubernetes starts it again and capture goes on from its position |
| The router is stopped (a pod deleted, an upgrade) | Reports in flight get up to 30 seconds to finish (`--drain-timeout`, `BINTRAIL_ROUTER_DRAIN_TIMEOUT` in `router.env`), then error 1053; the pod's 60-second grace period covers that. The router shares `dbtrail-0` with capture, so while a report finishes the new pod waits: up to 30 seconds more with the port closed to new clients and capture paused (nothing is lost; capture goes on from its position). See [Stopping the router](time-travel-sql.md#stopping-the-router-the-drain-and-readyz) |
| The history store is away | Capture waits. What your MySQL writes meanwhile is captured afterwards, if its binary logs still hold it |
| A node dies | A StatefulSet does not start a pod elsewhere while the node may still run it: that is what keeps two captures apart. On EKS a stopped instance needed nothing by hand. See below |

When a node dies and comes back, its pods start again on it. Right after a node
was reset with no warning, capture waited 111 seconds for the old session's lock
in the history store to expire (the chart shortens TCP keepalive there for this;
with Linux's defaults that wait is about two hours). With a history store of your
own (`historyStore.externalDsnSecret`) the chart cannot shorten it: capture
waits until your MySQL's host closes the old connection, by its TCP keepalive
(about two hours with Linux's defaults) or by `wait_timeout` if that is shorter.

On EKS 1.37 (managed node groups, EBS volumes), stopping a node's EC2 instance
with no cordon and no drain needed nothing by hand. The node's own shutdown
stopped its pods within seconds, the cluster removed the node 1.5 to 3 minutes
later, and the new pod started on another node once its EBS volume was free:
about six minutes after the stop, almost all of it in `Waiting for detach`
while the volume stayed attached to the stopped instance. Port 3309
was closed that long ([measured below](#what-was-tested)).

**A zone fails.** Each volume is a disk in one zone (an EBS volume on EKS), so
its pod only starts on a node of that zone. While no node of that zone is
left, the pod stays `Pending` and the port is closed; capture goes on from its
position once a node of that zone is back. Keep nodes in every zone your
volumes are in (a managed node group per zone, or one that spans them).

When a node is gone for good, Kubernetes does not remove it by itself, and the
volumes are on network storage, tell Kubernetes that nothing runs there any
more, and only then:

```bash
kubectl taint node <node> node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
```

That is Kubernetes' own
[non-graceful node shutdown](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/#non-graceful-node-shutdown);
we did not test it. A volume that lives on the node (k3s's `local-path`, for
example) is gone with it.

## What was tested

k3s v1.37.3 on three ARM64 nodes (m7g.xlarge, Ubuntu 24.04, `local-path`
volumes, and once on ext4 block volumes), Helm 3.22.1 and 4.3.2, DBTrail 0.160.0 and 0.161.0, and as the source
Percona XtraDB Cluster 8.4.8 (3 nodes, 2 HAProxy) through its operator 1.20.0,
with a client that inserted rows the whole time. Each row it was told was saved
was looked for in the history.

| | Saved | In the history | Twice |
|---|---|---|---|
| Delete and force-delete each DBTrail pod, stop the router alone, delete the writer pod of the cluster | 3,035 | 3,035 | 0 |
| `helm upgrade` from 0.160.0 to 0.161.0 (8 seconds), and one to a tag that does not exist, for 9 minutes | 5,603 | 5,603 | 0 |
| The history store's node stopped for about 3 min 40 s; capture was back about 2 and a half minutes after the store | 7,974 | 7,974 | 0 |

The last run counts the rows of the ones before it. The volumes, the Secret and
the saved logins were the same before and after the upgrade, and after an
uninstall and an install. Memory, at the most, with 2 million rows updated, read
in full and joined at the same time: console 2.5 GB, router 1.3 GB, history store
3.3 GB (1.6 GB without its file cache); nothing was stopped for memory.

A shorter run on EKS 1.37 (two x86 nodes, t3a.large, EBS gp3 volumes through the
EBS CSI driver, DBTrail 0.164.0; memory 2000M for the console, 1200M for the
router, 1600M for the history store with `historyStore.bufferPool: 400M`, and
10Gi volumes), with
MySQL 8.4.9 in the cluster as the source: install, the first copy, 1,500 rows
inserted during the test (1,500 in the history, none twice), reads on port 3309
from the copy and from MySQL, `--ssl-mode=VERIFY_CA` with the port's certificate,
the web interface, and an uninstall and an install that took the history back.
The kernel settings of the history store's pod were accepted, and no load
balancer was made.

On EKS 1.37 with DBTrail 0.168.0 (x86 nodes of 16 GB, gp3 volumes), MySQL 8.4.9
in the cluster with 5 GB of data and 50 new rows a second, and an application
connecting to port 3309 twice a second the whole time. Each case three times;
after each one the rows written during it were counted in the history:

| | Port 3309 closed | Rows written | In the history | Twice |
|---|---|---|---|---|
| `kubectl delete pod dbtrail-0` | 4 to 22 s | 11,969 | 11,969 | 0 |
| `kubectl delete pod dbtrail-history-0` | never | 12,561 | 12,561 | 0 |
| The node drained and its instance stopped | 21 to 101 s | 27,964 | 27,964 | 0 |
| `helm upgrade` | 9 to 40 s | 13,498 | 13,498 | 0 |
| The node of `dbtrail-0` stopped, no cordon, no drain | 368 to 370 s, once 38 s | 54,073 | 54,073 | 0 |
| The node of `dbtrail-history-0` stopped, no cordon, no drain | never | 69,295 | 69,295 | 0 |
| `helm upgrade` from 0.167.0 to 0.168.0, a new image | 9 to 24 s | 15,296 | 15,296 | 0 |

The history caught up within 4 to 9 seconds of the last write each time, and
within 50 seconds after the history store's node stopped. Losing a node took
longest because the new pod waited for its EBS volume: after a drain, until it
detached from the old node; after a plain stop, about six minutes, until
it was released from the stopped instance. Once, a stopped node let go of
its volume after 38 seconds.

The last three rows are a second run on the same kind of cluster: 2 GB of
data, `dbtrail-0` and the history store each on a node of its own, so that
stopping one node stops one pod (`aws ec2 stop-instances --force`). With the
history store's node stopped, port 3309 kept answering from the copy and
capture waited for the store. Each upgrade started from a fresh 0.167.0
install; the volumes, the saved server and capture's position came through,
and the history store's pod did not restart. Sizes on the same cluster:
[capacity.md](capacity.md#kubernetes-three-sizes-measured-on-eks).

Not tested: another managed cluster, Argo CD, an
Ingress, NetworkPolicies, MariaDB as the source, a Kubernetes older than 1.37
(1.29 is the oldest that takes the keepalive settings).
