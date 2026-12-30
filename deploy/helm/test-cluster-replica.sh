#!/usr/bin/env bash
# Installs the chart with historyStore.replica (and server.standby) on a kind
# cluster of five worker nodes, and checks that the history store goes on
# when the node of its writable server is lost (#3888):
#
#   history node a, history node b   the two history servers, one each
#   capture node a, capture node b   dbtrail-0 and dbtrail-standby-0, one each
#   keep node                        a router pod, the source MySQL of the test
#
# 1. One of the two history servers is ready (the writable one); the other
#    runs, is not ready, is read-only and replicates from the first.
# 1b. helm upgrade replaces both history servers, the replica too, and the
#     pair is whole again after it.
# Then twice, the second time with the server that took over the first time:
# 2. The node of the writable server goes silent (paused): the other server
#    is ready (writable) within two minutes, with no volume moved.
# 3. Changes made on the source after that reach the port: capture went on,
#    on the server that took over.
# 4. No change is in the history store twice, and none is missing.
# 5. The node comes back: its server becomes the replica of the one that
#    took over, and holds the same changes.
#
# Needs docker, kind, kubectl and helm, and an image of this tree:
#   docker build -f build/Dockerfile.bintrail-console -t "$IMAGE" .
# Usage: IMAGE=ghcr.io/dbtrail/bintrail-console:cluster-test bash deploy/helm/test-cluster-replica.sh
set -euo pipefail
cd "$(dirname "$0")"

IMAGE=${IMAGE:?IMAGE is the console image to test, repository:tag}
cluster=pair
ns=default
src_pw=srcpw12345

k() { kubectl --context "kind-$cluster" -n "$ns" "$@"; }
say() { echo "== $*"; }
state() {
  echo "---- state of the cluster"
  k get nodes -o wide || true
  k get pods -o wide || true
  k get pvc || true
  k get endpoints t-history t-history-a t-history-b || true
  k describe pods | grep -A12 '^Events:' || true
  for p in t-0 t-standby-0; do
    k logs "$p" -c console --tail=400 2>/dev/null | grep -i 'history store pair\|standby:\|level=ERROR' | tail -60 | sed "s|^|$p/console: |" || true
  done
  for p in t-history-0 t-history-b-0; do
    k logs "$p" -c mysql --tail=40 2>/dev/null | sed "s|^|$p: |" || true
  done
  # Everything each DBTrail pod said last, and what each of its goroutines
  # is waiting on: a Go program that gets SIGQUIT writes them all and ends.
  for p in t-0 t-standby-0; do
    echo "---- the last lines of $p"
    k logs "$p" -c console --tail=120 2>/dev/null | cut -c1-600 | sed "s|^|$p: |" || true
    k exec "$p" -c console --request-timeout=20s -- sh -c 'kill -QUIT 1' >/dev/null 2>&1 || continue
    sleep 8
    echo "---- the goroutines of $p"
    k logs "$p" -c console --previous --tail=3000 2>/dev/null | sed -n '/^SIGQUIT: quit/,$p' | cut -c1-300 | head -1500 | sed "s|^|$p: |" || true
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

node_of() { k get pod "$1" -o jsonpath='{.spec.nodeName}'; }
# The writable history server: the ready one of the two. Waits up to $1 seconds.
writable() {
  local n=0
  while [ "$n" -lt "$1" ]; do
    for p in t-history-0 t-history-b-0; do
      if is_ready "$p"; then echo "$p"; return 0; fi
    done
    sleep 2; n=$((n + 2))
  done
  return 1
}
other_of() { if [ "$1" = t-history-0 ]; then echo t-history-b-0; else echo t-history-0; fi; }
# One statement on one history server ($1 = its pod), by itself.
hist() { k exec "$1" -c mysql -- env MYSQL_PWD="$hist_pw" mysql -h 127.0.0.1 -uroot -N -e "$2"; }
# Waits up to $2 seconds until the history server in pod $1 is read-only and
# connected to the other one as its replica.
is_replica() {
  local n=0 got=""
  while [ "$n" -lt "$2" ]; do
    got=$(hist "$1" "select concat(@@global.super_read_only, ' ', (select service_state from performance_schema.replication_connection_status), ' ', (select service_state from performance_schema.replication_applier_status))" 2>/dev/null) || true
    [ "$got" = "1 ON ON" ] && return 0
    sleep 3; n=$((n + 3))
  done
  echo "$1 said \"$got\" (read-only, connection, applier), not \"1 ON ON\", for $2 s" >&2
  return 1
}

say "a cluster of five worker nodes"
cat > /tmp/kind-pair.yaml <<'Y'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
    labels: {dbtrail-test: history-a, dbtrail-history: "yes"}
  - role: worker
    labels: {dbtrail-test: history-b, dbtrail-history: "yes"}
  - role: worker
    labels: {dbtrail-test: capture-a, dbtrail-capture: "yes"}
  - role: worker
    labels: {dbtrail-test: capture-b, dbtrail-capture: "yes"}
  - role: worker
    labels: {dbtrail-test: keep}
Y
kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
kind create cluster --name "$cluster" --config /tmp/kind-pair.yaml --wait 240s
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

say "the chart, with historyStore.replica and server.standby"
install() { # install <history memory limit> <install|upgrade>
  helm --kube-context "kind-$cluster" -n "$ns" "$2" t dbtrail \
    --set image.repository="${IMAGE%:*}",image.tag="${IMAGE##*:}" \
    --set port.replicas=1,port.ownCopy.enabled=true,port.ownCopy.size=1Gi \
    --set server.standby.enabled=true \
    --set historyStore.replica.enabled=true \
    --set port.ownCopy.nodeSelector.dbtrail-test=keep \
    --set server.nodeSelector.dbtrail-capture=yes \
    --set historyStore.nodeSelector.dbtrail-history=yes \
    --set state.size=2Gi,historyStore.size=2Gi,historyStore.bufferPool=300M \
    --set duckdbSpatial.download=false \
    --set console.resources.requests.cpu=100m,console.resources.requests.memory=800M,console.resources.limits.memory=2000M \
    --set router.resources.requests.cpu=100m,router.resources.requests.memory=600M,router.resources.limits.memory=1200M \
    --set historyStore.resources.requests.cpu=100m,historyStore.resources.requests.memory=800M,historyStore.resources.limits.memory="$1"
}
install 1600M install

k wait --for=condition=Ready pod/src --timeout=300s || die "the source MySQL did not start"
hist_pw=$(k get secret t -o jsonpath='{.data.index-password}' | base64 -d)

say "1. one history server is writable, the other is its replica"
w=$(writable 420) || die "neither history server became the writable one"
r=$(other_of "$w")
w_node=$(node_of "$w"); r_node=$(node_of "$r")
echo "$w is the writable server, on $w_node; $r is its replica, on $r_node"
[ -n "$r_node" ] && [ "$w_node" != "$r_node" ] || die "the two history servers are not on two nodes"
is_replica "$r" 300 || die "$r did not become the replica of $w"
is_ready "$r" && die "$r is ready while $w is the writable server: the Service t-history would send it writes"
[ "$(k get pvc t-history t-history-b -o name | wc -l)" = 2 ] || die "the two history servers do not have a volume each"
first=$(with_turn 300) || die "neither dbtrail-0 nor dbtrail-standby-0 became ready"
echo "$first has the turn"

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


say "1b. an upgrade replaces both history servers, the replica too"
# The replica is never ready, and a StatefulSet that manages its pods in
# order would leave it as it was.
rev_of() { k get pod "$1" -o jsonpath='{.metadata.labels.controller-revision-hash}' 2>/dev/null; }
old_w=$(rev_of "$w"); old_r=$(rev_of "$r")
install 1601M upgrade || die "helm upgrade failed"
replaced() {
  local want have
  want=$(k get statefulset "${1%-0}" -o jsonpath='{.status.updateRevision}')
  have=$(rev_of "$1")
  [ -n "$have" ] && [ "$have" = "$want" ] && [ "$have" != "$2" ] \
    && [ "$(k get pod "$1" -o jsonpath='{.status.phase}')" = Running ] \
    && [ "$(k get pod "$1" -o jsonpath='{.spec.containers[?(@.name=="mysql")].resources.limits.memory}')" = 1601M ]
}
n=0
until replaced "$w" "$old_w" && replaced "$r" "$old_r"; do
  [ "$n" -lt 400 ] || { k get pods -o wide; die "an upgrade did not replace both $w and $r"; }
  sleep 3; n=$((n + 3))
done
w=$(writable 300) || die "no history server is the writable one after the upgrade"
r=$(other_of "$w")
w_node=$(node_of "$w"); r_node=$(node_of "$r")
echo "after the upgrade $w is the writable server, on $w_node; $r is its replica, on $r_node"
is_replica "$r" 300 || die "$r is not the replica of $w after the upgrade"
first=$(with_turn 300) || die "no DBTrail pod has the turn after the upgrade"
source_says "update shop.orders set total = total + 3 where id <= 100" || die "the update failed"
want=$(source_says "$q")
answers "$svc" "$want" 240 "$q" || die "the port does not answer like the source after the upgrade"
sleep 10

# The node of the writable server is lost and comes back, twice: the second
# time the server that took over is the one that is lost, and which of the
# two DBTrail pods has the turn, and which address the Service gives a new
# connection while the lost server is still listed, differ between runs.
# 300 rows changed before the upgrade and 100 after it.
base=400
for round in "first loss" "second loss"; do
  w=$(writable 120) || die "$round: no history server is the writable one"
  r=$(other_of "$w")
  w_node=$(node_of "$w"); r_node=$(node_of "$r")
  is_replica "$r" 120 || die "$round: $r is not the replica of $w"
  with_turn 180 >/dev/null || die "$round: no DBTrail pod has the turn"
  sleep 10
  say "$round: 2. the node of the writable history server goes silent ($w_node)"
  # Paused, not stopped: a paused node goes silent with its connections open,
  # as a node that lost power or its network does.
  docker pause "$w_node" >/dev/null
  t0=$(date +%s)
  n=0
  until is_ready "$r"; do
    [ "$n" -lt 120 ] || die "$r was not the writable server 120 s after $w's node was lost"
    sleep 1; n=$((n + 1))
  done
  echo "$r is the writable server $(( $(date +%s) - t0 )) s after the node went silent"
  [ "$(node_of "$r")" = "$r_node" ] || die "$r moved to another node"

  say "$round: 3. changes made after that reach the port"
  source_says "update shop.orders set total = total + 2 where id <= 500" || die "the update failed"
  # First in the history store (capture went on), then at the port.
  n=0
  until [ "$(hist "$r" "select count(*) from information_schema.tables where table_name = 'binlog_events' and table_schema like 'bintrail_idx_%'" 2>/dev/null)" = 1 ] \
    && [ "$(hist "$r" "select count(*) >= $((base + 500)) from \`$(hist "$r" "select table_schema from information_schema.tables where table_name = 'binlog_events' and table_schema like 'bintrail_idx_%' limit 1")\`.binlog_events where table_name = 'orders'" 2>/dev/null)" = 1 ]; do
    [ "$n" -lt 180 ] || die "the changes made after $w's node was lost are not in the history store on $r after 180 s: capture did not go on"
    sleep 2; n=$((n + 2))
  done
  echo "the history store has them $(( $(date +%s) - t0 )) s after the node went silent"
  want=$(source_says "$q")
  answers "$svc" "$want" 180 "$q" || die "the port did not get the changes made after $w's node was lost"
  echo "the port has them $(( $(date +%s) - t0 )) s after the node went silent"

  say "$round: 4. no change is in the history store twice, and none is missing"
  db=$(hist "$r" "select table_schema from information_schema.tables where table_name = 'binlog_events' and table_schema like 'bintrail_idx_%' limit 1") || die "the history store could not be asked which database holds the server's events"
  [ -n "$db" ] || die "the history store has no events table for the server"
  count_q="select count(*), count(distinct gtid, pk_values, event_type) from \`$db\`.binlog_events where table_name = 'orders'"
  counts=$(hist "$r" "$count_q") || die "the history store could not be asked for the changes of shop.orders in $db"
  echo "changes of shop.orders in the history store, and distinct ones: $counts"
  # $base changes before this round, and 500 after the node was lost.
  [ "$counts" = "$(printf '%s\t%s' $((base + 500)) $((base + 500)))" ] || die "the history store holds \"$counts\" changes of shop.orders (all, distinct), not $((base + 500)) and $((base + 500))"

  say "$round: 5. the node comes back, and its server becomes the replica"
  docker unpause "$w_node" >/dev/null
  t1=$(date +%s)
  is_replica "$w" 300 || die "$w did not become the replica of $r after its node came back"
  echo "$w is the replica of $r $(( $(date +%s) - t1 )) s after its node came back"
  is_ready "$w" && die "$w is ready after it came back: the Service t-history would send it writes"
  is_ready "$r" || die "$r is no longer the writable server after $w came back"
  source_says "update shop.orders set total = total + 4 where id <= 50" || die "the update failed"
  want=$(source_says "$q")
  answers "$svc" "$want" 240 "$q" || die "the port did not get the changes made after $w came back"
  n=0
  until [ "$(hist "$w" "$count_q" 2>/dev/null)" = "$(printf '%s\t%s' $((base + 550)) $((base + 550)))" ]; do
    [ "$n" -lt 120 ] || die "the replica $w holds \"$(hist "$w" "$count_q" 2>&1)\" changes of shop.orders, not $((base + 550)) and $((base + 550)) like $r"
    sleep 3; n=$((n + 3))
  done
  echo "both history servers hold the $((base + 550)) changes, each once"

  base=$((base + 550))
done

# What each DBTrail pod said about the pair and about its turn.
for p in t-0 t-standby-0; do
  for prev in --previous ""; do
    k logs "$p" -c console $prev 2>/dev/null | grep 'history store pair: \|standby: this DBTrail\|standby: another DBTrail\|boot reconcile' | cut -c1-200 | sed "s|^|$p${prev:+ (before its restart)}: |" || true
  done
done
say "cluster test OK"
kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
