#!/usr/bin/env bash
# Installs the chart with port.ownCopy on a kind cluster of three worker
# nodes, and checks that the MySQL port goes on answering when nodes are lost
# (#3888):
#
#   capture node   dbtrail-0 (capture, the web interface)
#   read node a    one router pod, the history store
#   read node b    the other router pod, the source MySQL of the test
#
# 1. Both router pods answer like the source, each from its own volume.
# 2. The capture node is stopped: both still answer, with the newest changes.
# 3. Read node a is stopped too (a router pod and the history store): the
#    router pod left answers from its snapshot.
#
# Needs docker, kind, kubectl and helm, and an image of this tree:
#   docker build -f build/Dockerfile.bintrail-console -t "$IMAGE" .
# Usage: IMAGE=ghcr.io/dbtrail/bintrail-console:cluster-test bash deploy/helm/test-cluster-own-copy.sh
set -euo pipefail
cd "$(dirname "$0")"

IMAGE=${IMAGE:?IMAGE is the console image to test, repository:tag}
cluster=ownc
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
  for p in t-0 t-router-0 t-router-1; do
    for c in console router follow; do
      k logs "$p" -c "$c" --tail=40 2>/dev/null | sed "s|^|$p/$c: |" || true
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

say "a cluster of three worker nodes"
cat > /tmp/kind-ownc.yaml <<'Y'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
    labels: {dbtrail-test: capture}
  - role: worker
    labels: {dbtrail-test: read-a, dbtrail-read: "yes"}
  - role: worker
    labels: {dbtrail-test: read-b, dbtrail-read: "yes"}
Y
kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
kind create cluster --name "$cluster" --config /tmp/kind-ownc.yaml --wait 180s
kind load docker-image --name "$cluster" "$IMAGE"

say "the source MySQL of the test, on read node b"
k apply -f - <<Y
apiVersion: v1
kind: Pod
metadata:
  name: src
  labels: {app: src}
spec:
  nodeSelector: {dbtrail-test: read-b}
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

say "the chart, with port.ownCopy"
helm --kube-context "kind-$cluster" -n "$ns" install t dbtrail \
  --set image.repository="${IMAGE%:*}",image.tag="${IMAGE##*:}" \
  --set port.replicas=2,port.ownCopy.enabled=true,port.ownCopy.size=1Gi \
  --set port.ownCopy.nodeSelector.dbtrail-read=yes \
  --set server.nodeSelector.dbtrail-test=capture \
  --set historyStore.nodeSelector.dbtrail-test=read-a \
  --set state.size=2Gi,historyStore.size=2Gi,historyStore.bufferPool=400M \
  --set duckdbSpatial.download=false \
  --set console.resources.requests.cpu=100m,console.resources.requests.memory=1000M,console.resources.limits.memory=2000M \
  --set router.resources.requests.cpu=100m,router.resources.requests.memory=600M,router.resources.limits.memory=1200M \
  --set historyStore.resources.requests.cpu=100m,historyStore.resources.requests.memory=1000M,historyStore.resources.limits.memory=1600M

k wait --for=condition=Ready pod/src --timeout=300s || die "the source MySQL did not start"
k wait --for=condition=Ready pod/t-history-0 --timeout=300s || die "the history store did not start"
k wait --for=condition=Ready pod/t-0 --timeout=300s || die "dbtrail-0 did not start"

say "a table, its first snapshot, and the port"
made=""
for _ in 1 2 3 4 5 6; do
  if source_says "set session cte_max_recursion_depth = 5000; create database if not exists shop;
    create table if not exists shop.orders (id int primary key, total decimal(12,2) not null);
    insert ignore into shop.orders with recursive n(i) as (select 1 union all select i + 1 from n where i < 2000) select i, i * 1.5 from n;"; then made=yes; break; fi
  sleep 5
done
[ -n "$made" ] || die "the test table could not be made"
echo "$src_pw" | k exec -i t-0 -c console -- dbtrail server add -h src -P 3306 -u root --password-stdin --name shop \
  || die "dbtrail server add failed"
k exec t-0 -c console -- dbtrail snapshot run shop || die "the first snapshot failed"
k rollout status statefulset/t-router --timeout=300s || die "the router pods did not become ready"

port_pw=$(k get secret t -o jsonpath='{.data.port-password}' | base64 -d)
node_of() { k get pod "$1" -o jsonpath='{.spec.nodeName}'; }
ip_of() { k get pod "$1" -o jsonpath='{.status.podIP}'; }
capture_node=$(node_of t-0)
r0_node=$(node_of t-router-0); r1_node=$(node_of t-router-1)
r0=$(ip_of t-router-0); r1=$(ip_of t-router-1)
svc=$(k get service t-mysql -o jsonpath='{.spec.clusterIP}')
echo "dbtrail-0 on $capture_node, t-router-0 on $r0_node ($r0), t-router-1 on $r1_node ($r1), the port's Service at $svc"
[ "$r0_node" != "$r1_node" ] || die "the two router pods are on one node ($r0_node): they were not spread"
[ "$r0_node" != "$capture_node" ] && [ "$r1_node" != "$capture_node" ] || die "a router pod is on dbtrail-0's node"
[ "$(k get pvc -o name | grep -c 'state-t-router-')" = 2 ] || die "the router pods do not have a volume each"

q="select count(*), sum(total) from shop.orders"
say "1. each router pod answers like the source"
want=$(source_says "$q")
answers "$r0" "$want" 120 "$q" || die "t-router-0 does not answer like the source"
answers "$r1" "$want" 120 "$q" || die "t-router-1 does not answer like the source"
answers "$svc" "$want" 30 "$q" || die "the port's Service does not answer like the source"

source_says "update shop.orders set total = total + 1 where id <= 300" || die "the update failed"
want=$(source_says "$q")
answers "$r0" "$want" 120 "$q" || die "t-router-0 did not get the new changes"
answers "$r1" "$want" 120 "$q" || die "t-router-1 did not get the new changes"

say "2. the capture node is stopped: both router pods still answer"
docker stop "$capture_node" >/dev/null
answers "$r0" "$want" 20 "$q" || die "t-router-0 stopped answering when dbtrail-0's node was lost"
answers "$r1" "$want" 20 "$q" || die "t-router-1 stopped answering when dbtrail-0's node was lost"
answers "$svc" "$want" 20 "$q" || die "the port's Service stopped answering when dbtrail-0's node was lost"

say "3. read node a is stopped too (a router pod and the history store)"
if [ "$r0_node" = "$(k get nodes -l dbtrail-test=read-a -o jsonpath='{.items[0].metadata.name}')" ]; then
  lost=$r0_node; left=$r1; left_name=t-router-1
else
  lost=$r1_node; left=$r0; left_name=t-router-0
fi
docker stop "$lost" >/dev/null
# Without the history store the newest changes cannot be laid over the
# snapshot: the rows are counted from the snapshot alone.
rows=$(source_says "select count(*) from shop.orders")
answers "$left" "$rows" 90 "select count(*) from shop.orders" || die "$left_name stopped answering when the other read node and the history store were lost"
# The Service drops the lost pod once its node is seen as gone.
answers "$svc" "$rows" 240 "select count(*) from shop.orders" || die "the port's Service did not come back to the router pod that is left"

say "cluster test OK"
kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
