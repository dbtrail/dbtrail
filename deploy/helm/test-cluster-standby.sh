#!/usr/bin/env bash
# Installs the chart with server.standby on a kind cluster of three worker
# nodes, and checks that capture goes on when the node of the pod that
# captures is lost (#3888):
#
#   capture node a, capture node b   dbtrail-0 and dbtrail-standby-0, one each
#   keep node                        the history store, a router pod, the
#                                    source MySQL of the test
#
# 1. One of the two pods is ready (it has the turn); the other runs, is not
#    ready, and keeps its volume like the first one's.
# 1b. helm upgrade replaces both pods, the one that waits too.
# 2. The node of the pod with the turn goes silent (paused): the other pod is ready
#    within two minutes, with no volume moved.
# 3. Changes made on the source after that reach the port: capture went on.
# 4. No change is in the history store twice.
#
# Needs docker, kind, kubectl and helm, and an image of this tree:
#   docker build -f build/Dockerfile.bintrail-console -t "$IMAGE" .
# Usage: IMAGE=ghcr.io/dbtrail/bintrail-console:cluster-test bash deploy/helm/test-cluster-standby.sh
set -euo pipefail
cd "$(dirname "$0")"

IMAGE=${IMAGE:?IMAGE is the console image to test, repository:tag}
cluster=stby
ns=default
src_pw=srcpw12345

k() { kubectl --context "kind-$cluster" -n "$ns" "$@"; }
say() { echo "== $*"; }
state() {
  echo "---- state of the cluster"
  k get nodes -o wide || true
  k get pods -o wide || true
  k get pvc || true
  k describe pods | grep -A12 '^Events:' || true
  for p in t-0 t-standby-0 t-router-0; do
    for c in console router follow; do
      k logs "$p" -c "$c" --tail=60 2>/dev/null | sed "s|^|$p/$c: |" || true
    done
  done
}
die() { echo "FAIL: $*" >&2; state; exit 1; }

# The mysql client of the source's pod, which stays up through the test.
# $1 = host, $2 = user, $3 = password, $4 = statement.
sql() { k exec src -- env MYSQL_PWD="$3" mysql -h "$1" -P "${5:-3309}" -u "$2" --ssl-mode=REQUIRED --connect-timeout=5 -N -e "$4" 2>/dev/null; }
source_says() { k exec src -- env MYSQL_PWD="$src_pw" mysql -h 127.0.0.1 -uroot -N -e "$1"; }
# Asks a router ($1 = its address) until it says $2, for up to $3 seconds.
answers() {
  local got="" n=0
  while [ "$n" -lt "$3" ]; do
    got=$(sql "$1" 'shop@copy' "$port_pw" "$4") && [ "$got" = "$2" ] && return 0
    sleep 2; n=$((n + 2))
  done
  echo "the router at $1 said \"$got\", not \"$2\", for $3 s" >&2
  return 1
}
is_ready() { [ "$(k get pod "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" = True ]; }
# The pod that has the turn: the ready one of the two. Waits up to $1 seconds.
with_turn() {
  local n=0
  while [ "$n" -lt "$1" ]; do
    for p in t-0 t-standby-0; do
      if is_ready "$p"; then echo "$p"; return 0; fi
    done
    sleep 2; n=$((n + 2))
  done
  return 1
}

say "a cluster of three worker nodes"
cat > /tmp/kind-stby.yaml <<'Y'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
    labels: {dbtrail-test: capture-a, dbtrail-capture: "yes"}
  - role: worker
    labels: {dbtrail-test: capture-b, dbtrail-capture: "yes"}
  - role: worker
    labels: {dbtrail-test: keep}
Y
kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
kind create cluster --name "$cluster" --config /tmp/kind-stby.yaml --wait 180s
kind load docker-image --name "$cluster" "$IMAGE"

say "the source MySQL of the test, on the keep node"
k apply -f - <<Y
apiVersion: v1
kind: Pod
metadata:
  name: src
  labels: {app: src}
spec:
  nodeSelector: {dbtrail-test: keep}
  containers:
    - name: mysql
      image: mysql:8.4.9
      args: ["--gtid-mode=ON", "--enforce-gtid-consistency=ON"]
      env:
        - {name: MYSQL_ROOT_PASSWORD, value: $src_pw}
      ports:
        - {containerPort: 3306}
      readinessProbe:
        exec: {command: ["sh", "-c", "MYSQL_PWD=$src_pw mysql -h 127.0.0.1 -uroot -e 'select 1'"]}
        periodSeconds: 3
---
apiVersion: v1
kind: Service
metadata:
  name: src
spec:
  selector: {app: src}
  ports:
    - {port: 3306}
Y

say "the chart, with server.standby"
helm --kube-context "kind-$cluster" -n "$ns" install t dbtrail \
  --set image.repository="${IMAGE%:*}",image.tag="${IMAGE##*:}" \
  --set port.replicas=1,port.ownCopy.enabled=true,port.ownCopy.size=1Gi \
  --set server.standby.enabled=true \
  --set port.ownCopy.nodeSelector.dbtrail-test=keep \
  --set server.nodeSelector.dbtrail-capture=yes \
  --set historyStore.nodeSelector.dbtrail-test=keep \
  --set state.size=2Gi,historyStore.size=2Gi,historyStore.bufferPool=400M \
  --set duckdbSpatial.download=false \
  --set console.resources.requests.cpu=100m,console.resources.requests.memory=1000M,console.resources.limits.memory=2000M \
  --set router.resources.requests.cpu=100m,router.resources.requests.memory=600M,router.resources.limits.memory=1200M \
  --set historyStore.resources.requests.cpu=100m,historyStore.resources.requests.memory=1000M,historyStore.resources.limits.memory=1600M

k wait --for=condition=Ready pod/src --timeout=300s || die "the source MySQL did not start"
k wait --for=condition=Ready pod/t-history-0 --timeout=300s || die "the history store did not start"

say "1. one pod has the turn, the other waits"
first=$(with_turn 300) || die "neither dbtrail-0 nor dbtrail-standby-0 became ready"
if [ "$first" = t-0 ]; then second=t-standby-0; else second=t-0; fi
node_of() { k get pod "$1" -o jsonpath='{.spec.nodeName}'; }
first_node=$(node_of "$first"); second_node=$(node_of "$second")
echo "$first has the turn, on $first_node; $second waits, on $second_node"
[ -n "$second_node" ] && [ "$first_node" != "$second_node" ] || die "the two pods are not on two nodes"
k wait --for=jsonpath='{.status.phase}'=Running "pod/$second" --timeout=300s || die "$second does not run"
sleep 15
is_ready "$second" && die "$second is ready while $first has the turn: the Services would send it the web interface and the routers"
[ "$(k get pod "$second" -o jsonpath='{.status.containerStatuses[?(@.name=="console")].restartCount}')" = 0 ] || die "$second was restarted while it waited"
[ "$(k get pvc t-state t-state-standby -o name | wc -l)" = 2 ] || die "the two pods do not have a state volume each"

say "a table, its first snapshot, and the port"
made=""
for _ in 1 2 3 4 5 6; do
  if source_says "set session cte_max_recursion_depth = 5000; create database if not exists shop;
    create table if not exists shop.orders (id int primary key, total decimal(12,2) not null);
    insert ignore into shop.orders with recursive n(i) as (select 1 union all select i + 1 from n where i < 2000) select i, i * 1.5 from n;"; then made=yes; break; fi
  sleep 5
done
[ -n "$made" ] || die "the test table could not be made"
echo "$src_pw" | k exec -i "$first" -c console -- dbtrail server add -h src -P 3306 -u root --password-stdin --name shop \
  || die "dbtrail server add failed"
k exec "$first" -c console -- dbtrail snapshot run shop || die "the first snapshot failed"
k rollout status statefulset/t-router --timeout=300s || die "the router pod did not become ready"

port_pw=$(k get secret t -o jsonpath='{.data.port-password}' | base64 -d)
svc=$(k get service t-mysql -o jsonpath='{.spec.clusterIP}')
q="select count(*), sum(total) from shop.orders"
want=$(source_says "$q")
answers "$svc" "$want" 120 "$q" || die "the port does not answer like the source"
source_says "update shop.orders set total = total + 1 where id <= 300" || die "the update failed"
want=$(source_says "$q")
answers "$svc" "$want" 120 "$q" || die "the port did not get the new changes"

# The pod that waits has the server and its snapshot on its own volume.
n=0
until k logs "$second" -c console 2>/dev/null | grep -q 'standby: snapshot brought'; do
  [ "$n" -lt 120 ] || die "$second did not bring the snapshot of the pod that has the turn"
  sleep 3; n=$((n + 3))
done
k exec "$second" -c console -- test -s /var/lib/bintrail/console-servers.yaml || die "$second has no server list on its volume"

say "1b. an upgrade replaces both pods, the one that waits too"
# The pod that waits is never ready, and a StatefulSet that manages its pods
# in order would leave it as it was (seen on EKS).
rev_of() { k get pod "$1" -o jsonpath='{.metadata.labels.controller-revision-hash}' 2>/dev/null; }
old_first=$(rev_of "$first"); old_second=$(rev_of "$second")
helm --kube-context "kind-$cluster" -n "$ns" upgrade t dbtrail --reuse-values \
  --set console.resources.limits.memory=2001M || die "helm upgrade failed"
replaced() {
  local want have
  want=$(k get statefulset "${1%-0}" -o jsonpath='{.status.updateRevision}')
  have=$(rev_of "$1")
  [ -n "$have" ] && [ "$have" = "$want" ] && [ "$have" != "$2" ] \
    && [ "$(k get pod "$1" -o jsonpath='{.status.phase}')" = Running ] \
    && [ "$(k get pod "$1" -o jsonpath='{.spec.containers[?(@.name=="console")].resources.limits.memory}')" = 2001M ]
}
n=0
until replaced "$first" "$old_first" && replaced "$second" "$old_second"; do
  [ "$n" -lt 300 ] || { k get pods -o wide; die "an upgrade did not replace both $first and $second"; }
  sleep 3; n=$((n + 3))
done
first=$(with_turn 300) || die "no pod has the turn after the upgrade"
if [ "$first" = t-0 ]; then second=t-standby-0; else second=t-0; fi
first_node=$(node_of "$first"); second_node=$(node_of "$second")
echo "after the upgrade $first has the turn, on $first_node; $second waits, on $second_node"
sleep 15
is_ready "$second" && die "$second is ready while $first has the turn, after the upgrade"
want=$(source_says "$q")
answers "$svc" "$want" 120 "$q" || die "the port does not answer like the source after the upgrade"
# The pod that waits follows again before its node, or the other's, is lost.
n=0
until k logs "$second" -c console 2>/dev/null | grep -q 'standby: another DBTrail has the turn'; do
  [ "$n" -lt 120 ] || die "$second does not wait for the turn after the upgrade"
  sleep 3; n=$((n + 3))
done
sleep 20

say "2. the node of the pod with the turn goes silent ($first_node)"
# Paused, not stopped: a stopped node's processes end and close their
# connections, which the history store sees at once. A paused one goes
# silent with its connections open, as a node that lost power or its network
# does, and the pod that waits has to take the turn from a silent holder.
docker pause "$first_node" >/dev/null
t0=$(date +%s)
n=0
until is_ready "$second"; do
  [ "$n" -lt 120 ] || die "$second was not ready 120 s after $first's node was lost"
  sleep 2; n=$((n + 2))
done
echo "$second is ready $(( $(date +%s) - t0 )) s after the node went silent"
[ "$(node_of "$second")" = "$second_node" ] || die "$second moved to another node"

say "3. changes made after that reach the port"
source_says "update shop.orders set total = total + 2 where id <= 500" || die "the update failed"
want=$(source_says "$q")
answers "$svc" "$want" 240 "$q" || die "the port did not get the changes made after $first's node was lost: capture did not go on in $second"
echo "the port has them $(( $(date +%s) - t0 )) s after the node went silent"

say "4. no change is in the history store twice"
hist_pw=$(k get secret t -o jsonpath='{.data.index-password}' | base64 -d)
hist() { k exec t-history-0 -c mysql -- env MYSQL_PWD="$hist_pw" mysql -h 127.0.0.1 -uroot -N -e "$1"; }
db=$(hist "select table_schema from information_schema.tables where table_name = 'binlog_events' and table_schema like 'bintrail_idx_%' limit 1") || die "the history store could not be asked which database holds the server's events"
[ -n "$db" ] || die "the history store has no events table for the server"
counts=$(hist "select count(*), count(distinct gtid, pk_values, event_type) from \`$db\`.binlog_events where table_name = 'orders'") || die "the history store could not be asked for the changes of shop.orders in $db"
echo "changes of shop.orders in the history store, and distinct ones: $counts"
# 300 rows changed before the node was lost and 500 after.
[ "$counts" = "$(printf '800\t800')" ] || die "the history store holds \"$counts\" changes of shop.orders (all, distinct), not 800 and 800"

say "cluster test OK"
kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
