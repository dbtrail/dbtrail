#!/usr/bin/env bash
# Lints and renders the chart, and checks what must and must not render.
# Needs helm. Run from anywhere; exits 1 and says what it found.
set -euo pipefail
cd "$(dirname "$0")"
chart=dbtrail
compose=../../docker-compose.yml
bad=0
fail() { echo "FAIL: $*" >&2; bad=1; }

helm version --short
helm lint --strict "$chart"

all=$(helm template t "$chart")
ext=$(helm template t "$chart" --set historyStore.externalDsnSecret=dsn,existingSecret=mine)

has() { grep -qF -- "$2" <<<"$1" || fail "not rendered: $2"; }
hasnot() { if grep -qF -- "$2" <<<"$1"; then fail "rendered and must not be: $2"; fi; }
count() { local n; n=$(grep -cF -- "$2" <<<"$1") || true; [ "$n" = "$3" ] || fail "\"$2\" rendered $n times, not $3"; }

count "$all" "kind: StatefulSet" 2
count "$all" "kind: PersistentVolumeClaim" 2
count "$all" "kind: Secret" 1
count "$all" "replicas: 1" 2
# Kept by helm uninstall: the Secret and the two volumes.
count "$all" "helm.sh/resource-policy: keep" 3
# Nothing may run two captures at once, and nothing leaves the cluster.
hasnot "$all" "kind: Deployment"
hasnot "$all" "LoadBalancer"
hasnot "$all" "NodePort"
# Any pod reaches the Service: no open setup page, no API token.
hasnot "$all" "ALLOW_SETUP"
count "$all" "BINTRAIL_CONSOLE_TOKEN" 1
# The dbtrail commands run in the console container name a client pod on the
# port's Service, in this namespace (#3556).
count "$all" "name: BINTRAIL_K8S_NAMESPACE" 1
has "$all" "fieldRef: {fieldPath: metadata.namespace}"
has "$all" "value: t-mysql"

count "$ext" "kind: StatefulSet" 1
count "$ext" "kind: PersistentVolumeClaim" 1
hasnot "$ext" "kind: Secret"
hasnot "$ext" "image: mysql:"
has "$ext" "{name: dsn, key: INDEX_DSN}"
has "$ext" "{name: mine, key: port-password}"

# The protections. Each is counted in both renders, so one taken out of one
# pod or one container is seen.
# The old pod ends before the new one starts.
count "$all" "updateStrategy: {type: RollingUpdate}" 2
count "$ext" "updateStrategy: {type: RollingUpdate}" 1
# Not in a comment: the templates explain why these are not used.
yaml=$(grep -v '^[[:space:]]*#' <<<"$all")
for w in OnDelete Parallel maxUnavailable partition; do hasnot "$yaml" "$w"; done
# Nothing runs as root: two pods, eight containers (status-token, web-login,
# history-check, registration-check, duckdb-spatial, console, router, history
# store) in $all; one pod and seven in $ext.
count "$all" "runAsNonRoot: true" 2
count "$ext" "runAsNonRoot: true" 1
count "$all" "runAsUser: 999" 2
count "$ext" "runAsUser: 999" 1
count "$all" 'drop: ["ALL"]' 8
count "$ext" 'drop: ["ALL"]' 7
count "$all" "allowPrivilegeEscalation: false" 8
count "$ext" "allowPrivilegeEscalation: false" 7
# Two minutes of TCP keepalive in the history store's pod.
count "$all" "{name: net.ipv4.tcp_keepalive_time, value: \"60\"}" 1
count "$all" "{name: net.ipv4.tcp_keepalive_intvl, value: \"10\"}" 1
count "$all" "{name: net.ipv4.tcp_keepalive_probes, value: \"6\"}" 1
# The web login is made at install: no open setup page.
count "$all" "- name: web-login" 1
count "$all" "exec dbtrail user set-password --username admin --password-stdin < /run/secret/web-password" 1
count "$ext" "- name: web-login" 1
# The router only reads the state volume.
count "$all" "- {name: state, mountPath: /var/lib/bintrail, readOnly: true}" 1
count "$ext" "- {name: state, mountPath: /var/lib/bintrail, readOnly: true}" 1
# The port answers while capture is not ready.
count "$all" "publishNotReadyAddresses: true" 1
# An upgrade reads the Secret back instead of making new passwords. helm
# template never reaches a cluster, so lookup is empty there: the template's
# text is what can be checked.
secret_tpl=$(cat "$chart/templates/secret.yaml")
has "$secret_tpl" '(lookup "v1" "Secret" .Release.Namespace .Release.Name).data'
has "$secret_tpl" 'index $old $key | default (randAlphaNum 32 | b64enc)'

# A value set by hand replaces the chart's own, once.
out=$(helm template t "$chart" --set-string router.env.BINTRAIL_CONSOLE_ROUTE_READ_ONLY=0)
count "$out" "BINTRAIL_CONSOLE_ROUTE_READ_ONLY" 1
# Both parts take an empty map written as null.
helm template t "$chart" --set console.env=null,router.env=null >/dev/null || fail "env: null is refused"

# The history store is the compose file's index-mysql.
store=$(sed -n '/^  index-mysql:/,/^  bintrail:/p' "$compose")
image=$(sed -n 's/^    image: //p' <<<"$store")
has "$all" "image: $image"
options=$(sed -n 's/^      - "\(--.*\)"$/\1/p' <<<"$store")
[ -n "$options" ] || fail "no options read from $compose"
while read -r o; do has "$all" "- $o"; done <<<"$options"

# Every environment variable the chart sets by a fixed name is one of the
# compose file's, or on this list.
only_here=" BINTRAIL_INDEX_DSN BINTRAIL_CONSOLE_ALLOWED_HOSTS INDEX_PASSWORD BINTRAIL_K8S_NAMESPACE BINTRAIL_K8S_PORT_HOST BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE "
for v in $(sed -n 's/^ *- name: \([A-Z][A-Z0-9_]*\)$/\1/p' <<<"$all" | sort -u); do
  grep -q "^      $v: " "$compose" || [[ "$only_here" == *" $v "* ]] || fail "$v is not in $compose"
done

# Wrong values are refused, saying which. One line: the words, then the args.
refused() {
  local words=$1 out
  shift
  if out=$(helm template "${release:-t}" "$chart" "$@" 2>&1); then
    fail "rendered: $*"
  else
    grep -qF -- "$words" <<<"$out" || fail "$* is refused without saying \"$words\": $out"
  fi
}
refused "postgres" --set postgres.enabled=true
refused "replicas" --set console.replicas=2
refused "/server" --set server.replicas=2
refused "/server/nodeSelector/pool" --set server.nodeSelector.pool=1
refused "/podDisruptionBudget" --set podDisruptionBudget.minAvailable=1
refused "/state/size" --set state.size=lots
refused "/state/size" --set state.size=5Goo
refused "/historyStore/size" --set historyStore.size=0Gi
refused "/historyStore/bufferPool" --set historyStore.bufferPool=4096
refused "/console/env/BINTRAIL_CONSOLE_SQL_MEMORY" --set console.env.BINTRAIL_CONSOLE_SQL_MEMORY=4
refused "/console/allowedHosts/0" --set 'console.allowedHosts={http://a}'
refused "/historyStore/resources" --set historyStore.resources.memory=1Gi
refused "historyStore.externalDsnSecret" --set console.env.BINTRAIL_INDEX_DSN=x
refused "port-password" --set router.env.BINTRAIL_CONSOLE_TOKEN=x
release=$(printf 'a%.0s' {1..41}) refused "40 characters"

# The words after install give the guide's steps (#3556): the two logins on
# standard input, the copy-only user, a client pod, and the hidden password
# question. Rendered from a copy, as test-postgres.sh does.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp -R "$chart" "$tmp/c"
{ echo '{{- define "notes" }}'; cat "$chart/templates/NOTES.txt"; echo '{{- end }}'; } >"$tmp/c/templates/_notes.tpl"
rm "$tmp/c/templates/NOTES.txt"
printf 'notes: |\n{{- include "notes" . | nindent 2 }}\n' >"$tmp/c/templates/notes.yaml"
notes=$(helm template t "$tmp/c" --show-only templates/notes.yaml) || fail "the notes do not render"
has "$notes" "server add --defaults-file /dev/stdin"
has "$notes" "[dbtrail-forward]"
has "$notes" "2 days"
has "$notes" "run client --rm -it --image=mysql:8.4.9 -- mysql -h t-mysql -P 3309 -u shop@copy -p --default-character-set=utf8mb4"
has "$notes" "do not press Enter: that sends"
hasnot "$notes" "-u dbtrail -p --name"

# Placement and the disruption budget (#3583): off by default, so a pod is
# rendered as before; each value lands once, in its own pod.
for w in "kind: PodDisruptionBudget" "nodeSelector:" "tolerations:" "affinity:" "topologySpreadConstraints:"; do
  hasnot "$all" "$w"; hasnot "$ext" "$w"
done
pdb=$(helm template t "$chart" --set podDisruptionBudget.enabled=true)
count "$pdb" "kind: PodDisruptionBudget" 1
count "$pdb" "maxUnavailable: 1" 1
count "$pdb" "unhealthyPodEvictionPolicy: AlwaysAllow" 1
hasnot "$pdb" "minAvailable"
has "$(helm template t "$chart" --set podDisruptionBudget.enabled=true --show-only templates/pdb.yaml)" "app.kubernetes.io/instance: t"
pdbext=$(helm template t "$chart" --set podDisruptionBudget.enabled=true,historyStore.externalDsnSecret=dsn)
count "$pdbext" "kind: PodDisruptionBudget" 1
place=$(helm template t "$chart" --set server.nodeSelector.pool=a,historyStore.nodeSelector.pool=b \
  --set 'server.tolerations[0].key=k,server.tolerations[0].operator=Exists' \
  --set historyStore.affinity.podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution[0].topologyKey=kubernetes.io/hostname \
  --set 'server.topologySpreadConstraints[0].maxSkew=1,server.topologySpreadConstraints[0].topologyKey=zone,server.topologySpreadConstraints[0].whenUnsatisfiable=ScheduleAnyway')
count "$place" "nodeSelector:" 2
has "$place" "pool: a"
has "$place" "pool: b"
count "$place" "tolerations:" 1
count "$place" "affinity:" 1
count "$place" "topologySpreadConstraints:" 1
srv=$(helm template t "$chart" --set server.nodeSelector.pool=a --show-only templates/server.yaml)
has "$srv" "pool: a"
hist=$(helm template t "$chart" --set historyStore.nodeSelector.pool=b --show-only templates/history.yaml)
has "$hist" "pool: b"
hasnot "$(helm template t "$chart" --set historyStore.nodeSelector.pool=b,historyStore.externalDsnSecret=dsn)" "pool: b"
helm template t "$chart" --set server.nodeSelector=null,server.tolerations=null,server.affinity=null >/dev/null || fail "placement: null is refused"
helm lint --strict "$chart" --set podDisruptionBudget.enabled=true,server.nodeSelector.pool=a >/dev/null || fail "placement values do not lint"

# The three sizes (docs/capacity.md, values-*.yaml): each lints, renders the
# memory limits it sets, and fits its node (8, 16, 32 GiB) with room for the
# node's own pods: the three limits (M = 10^6 bytes) add up to at most 85%
# of its GiB.
for size in small:8 medium:16 large:32; do
  f="$chart/values-${size%%:*}.yaml"; gb=${size##*:}
  helm lint --strict "$chart" -f "$f" >/dev/null || fail "$f does not lint"
  r=$(helm template t "$chart" -f "$f") || { fail "$f does not render"; continue; }
  lim=$(grep -oE 'limits: \{memory: [0-9]+M\}' "$f" | grep -oE '[0-9]+') || true
  [ "$(wc -l <<<"$lim")" = 3 ] || fail "$f: not three memory limits"
  for m in $lim; do has "$r" "${m}M"; done
  sum=$(awk '{s+=$1} END {print s}' <<<"$lim")
  [ "$sum" -le $((gb * 1073741824 / 1000000 * 85 / 100)) ] || fail "$f: limits add up to ${sum}M, more than 85% of ${gb} GiB"
done

# The MySQL port in pods of its own (port.replicas, #3585).
# doc <render> <kind> <name>: that one object of the render.
doc() { awk -v k="kind: $2" -v n="  name: $3" 'BEGIN { RS = "\n---\n" } index($0, k "\n") && index($0, "\n" n "\n")' <<<"$1"; }
nopw() { grep -v -e '-password: ' -e '^  monitoring-token: ' -e '^  history-token: ' -e '^  registration-token: ' <<<"$1"; }
# 0, the default, renders as before: the same as nothing set, the router in
# dbtrail-0, and nothing of the router pods.
r0=$(helm template t "$chart" --set port.replicas=0)
[ "$(nopw "$r0")" = "$(nopw "$all")" ] || fail "port.replicas=0 does not render as the default"
for w in "kind: Deployment" "port-routers" "component: router" "/readyz" "preStop" "DRAIN_TIMEOUT" "podAffinity" "publishNotReadyAddresses: false"; do
  hasnot "$all" "$w"; hasnot "$ext" "$w"; hasnot "$pdb" "$w"
done
r0=$(helm template t "$chart" --set port.replicas=0,router.env.BINTRAIL_ROUTER_DRAIN_TIMEOUT=1m) || fail "with port.replicas 0 the router's own drain timeout is refused"
# 1: one router pod, the router out of dbtrail-0, the port's Service on the
# router pods and only the ready ones, the headless Service on all of them,
# and no budget (one pod).
r1=$(helm template t "$chart" --set port.replicas=1)
sts=$(doc "$r1" StatefulSet t)
dep=$(doc "$r1" Deployment t-router)
[ -n "$sts" ] && [ -n "$dep" ] || fail "port.replicas=1: no dbtrail-0 or no router Deployment"
count "$r1" "kind: Deployment" 1
count "$dep" "replicas: 1" 1
count "$r1" "exec bintrail-console router" 1
count "$dep" "exec bintrail-console router" 1
if grep -qx ' *- name: router' <<<"$sts"; then fail "port.replicas=1: the router container is still in dbtrail-0"; fi
hasnot "$sts" "/readyz"
has "$sts" "- name: console"
hasnot "$r1" "kind: PodDisruptionBudget"
count "$dep" "rollingUpdate: {maxSurge: 1, maxUnavailable: 0}" 1
count "$dep" "httpGet: {path: /readyz, port: router-metrics}" 1
count "$dep" '- {name: router-metrics, containerPort: 9091}' 1
count "$dep" 'exec: {command: ["/bin/sh", "-c", "sleep 10"]}' 1
# The wait before the stop, the drain and 20 s more.
count "$dep" "terminationGracePeriodSeconds: 60" 1
has "$dep" 'value: "30s"'
count "$dep" "- {name: state, mountPath: /var/lib/bintrail, readOnly: true}" 1
count "$dep" "claimName: t-state" 1
count "$dep" "runAsNonRoot: true" 1
count "$dep" 'drop: ["ALL"]' 1
count "$dep" "automountServiceAccountToken: false" 1
# The web interface reads the router pods by the headless Service.
has "$sts" 'value: "dns+http://t-port-routers:9091"'
# The router pods are not given the web interface's address: the web
# console's login would send its password over the pod network in clear text.
hasnot "$dep" "BINTRAIL_ROUTER_CONSOLE_URL"
hasnot "$dep" ":8090"
has "$(doc "$r0" StatefulSet t)" 'value: "http://127.0.0.1:8090"'
port_svc=$(doc "$r1" Service t-mysql)
has "$port_svc" "app.kubernetes.io/component: router"
has "$port_svc" "publishNotReadyAddresses: false"
hasnot "$port_svc" "component: server"
heads=$(doc "$r1" Service t-port-routers)
has "$heads" "clusterIP: None"
has "$heads" "publishNotReadyAddresses: true"
has "$heads" "app.kubernetes.io/component: router"
has "$heads" "- {name: router-metrics, port: 9091, targetPort: router-metrics}"
has "$(doc "$r1" Service t)" "app.kubernetes.io/component: server"
# dbtrail-0 and every router pod on one node. The router pods have a
# REQUIRED term on dbtrail-0 alone: they follow it and never pick the node (a
# Deployment is created before the StatefulSet; a router placed first could
# leave dbtrail-0 Pending on a node too small for it). dbtrail-0 has a
# PREFERRED term on the router pods: it goes back to them, and is never held
# by them (a dead node's router pods must not pin the new dbtrail-0 there).
# aff <doc>: its affinity block, from "affinity:" to the pod's next field.
aff() { awk '/^      affinity:$/ { on = 1; print; next } on && /^      [a-zA-Z]/ { exit } on' <<<"$1"; }
want_term() { # want_term <label> <affinity block> <component> <required|preferred>
  local a=$2 kind
  [ "$4" = required ] && kind="requiredDuringSchedulingIgnoredDuringExecution:" || kind="preferredDuringSchedulingIgnoredDuringExecution:"
  grep -qF -- "$kind" <<<"$a" || fail "$1: no $4 pod affinity"
  grep -qF -- "app.kubernetes.io/component: $3" <<<"$a" || fail "$1: the term does not select component $3"
  grep -qF -- "app.kubernetes.io/instance: t" <<<"$a" || fail "$1: the term does not select this release"
  grep -qF -- "app.kubernetes.io/name: $(sed -n 's/^name: //p' "$chart/Chart.yaml")" <<<"$a" || fail "$1: the term does not select this chart's pods"
  grep -qF -- "topologyKey: kubernetes.io/hostname" <<<"$a" || fail "$1: the term is not by node"
  for w in matchExpressions namespaceSelector namespaces: matchLabelKeys; do
    if grep -qF -- "$w" <<<"$a"; then fail "$1: the term carries $w"; fi
  done
}
a=$(aff "$dep"); want_term "router pods" "$a" server required
hasnot "$a" "preferredDuringScheduling"
hasnot "$a" "component: router"
a=$(aff "$sts"); want_term "dbtrail-0" "$a" router preferred
hasnot "$a" "requiredDuringScheduling"
hasnot "$a" "component: server"
has "$a" "weight: 100"
count "$sts" "podAffinity:" 1
count "$dep" "podAffinity:" 1
# 2 and 3: one at a time and none extra. No budget over the router pods: they
# follow dbtrail-0's node, so a drain moves them all, and a budget that kept
# one would wait forever (EKS, #3640). The other budget leaves them out.
for n in 2 3; do
  r=$(helm template t "$chart" --set port.replicas=$n,podDisruptionBudget.enabled=true)
  d=$(doc "$r" Deployment t-router)
  count "$d" "replicas: $n" 1
  count "$d" "rollingUpdate: {maxSurge: 0, maxUnavailable: 1}" 1
  count "$r" "kind: PodDisruptionBudget" 1
  hasnot "$r" "minAvailable"
  has "$(doc "$r" PodDisruptionBudget t)" "- {key: app.kubernetes.io/component, operator: NotIn, values: [router]}"
done
hasnot "$(helm template t "$chart" --set port.replicas=3)" "kind: PodDisruptionBudget"
# The drain sets the time the pod is given.
d=$(doc "$(helm template t "$chart" --set port.replicas=1,port.drainTimeoutSeconds=120)" Deployment t-router)
has "$d" "terminationGracePeriodSeconds: 150"
has "$d" 'value: "120s"'
d=$(doc "$(helm template t "$chart" --set port.replicas=1,port.drainTimeoutSeconds=0)" Deployment t-router)
has "$d" "terminationGracePeriodSeconds: 30"
has "$d" 'value: "0s"'
# server's placement reaches the router pods, its affinity with the chart's
# term added; its spread does not (they have to be together).
r=$(helm template t "$chart" --set port.replicas=2,server.nodeSelector.pool=a \
  --set 'server.tolerations[0].key=k,server.tolerations[0].operator=Exists' \
  --set 'server.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution[0].topologyKey=zone' \
  --set 'server.affinity.podAffinity.requiredDuringSchedulingIgnoredDuringExecution[0].labelSelector.matchLabels.app=x' \
  --set 'server.topologySpreadConstraints[0].maxSkew=1,server.topologySpreadConstraints[0].topologyKey=spread,server.topologySpreadConstraints[0].whenUnsatisfiable=ScheduleAnyway')
for d in "$(doc "$r" StatefulSet t)" "$(doc "$r" Deployment t-router)"; do
  has "$d" "pool: a"
  has "$d" "key: k"
  count "$d" "topologyKey: zone" 1
  count "$d" "topologyKey: kubernetes.io/hostname" 1
done
has "$(doc "$r" StatefulSet t)" "topologySpreadConstraints:"
hasnot "$(doc "$r" Deployment t-router)" "topologySpreadConstraints:"
helm template t "$chart" --set port.replicas=2,server.affinity=null,server.nodeSelector=null,server.tolerations=null >/dev/null || fail "port.replicas with placement null is refused"
# Every environment variable of the router pods is one of the compose file's,
# or on this list.
r=$(helm template t "$chart" --set port.replicas=2)
for v in $(sed -n 's/^ *- name: \([A-Z][A-Z0-9_]*\)$/\1/p' <<<"$r" | sort -u); do
  grep -q "^      $v: " "$compose" || [[ "$only_here BINTRAIL_ROUTER_DRAIN_TIMEOUT BINTRAIL_DUCKDB_EXTENSION_DIR " == *" $v "* ]] || fail "$v is not in $compose"
done
helm lint --strict "$chart" --set port.replicas=2 >/dev/null || fail "port.replicas=2 does not lint"
for f in small medium large; do
  helm template t "$chart" -f "$chart/values-$f.yaml" --set port.replicas=2 >/dev/null || fail "values-$f.yaml with port.replicas=2 does not render"
done
refused "/port/replicas" --set port.replicas=-1
refused "/port/replicas" --set port.replicas=1.5
refused "/port/replicas" --set-string port.replicas=2
refused "/port/replicas" --set port.replicas=11
refused "/port/drainTimeoutSeconds" --set port.drainTimeoutSeconds=-1
refused "/port/drainTimeoutSeconds" --set port.drainTimeoutSeconds=3601
refused "/port" --set port.tlsSecret=x
refused "/port" --set port.statusTokenSecret=x
refused "port.drainTimeoutSeconds" --set port.replicas=1,router.env.BINTRAIL_ROUTER_DRAIN_TIMEOUT=1m
refused "port 9091" --set port.replicas=1,router.env.BINTRAIL_ROUTER_METRICS_ADDR=127.0.0.1:9091
helm template t "$chart" --set router.env.BINTRAIL_ROUTER_METRICS_ADDR=127.0.0.1:9091 >/dev/null || fail "with port.replicas 0 the router's own metrics address is refused"
# The router's /status asks for a token beyond 127.0.0.1 (#3637). The token
# is a file on the state volume that dbtrail-0's status-token step makes once
# (no Secret: a Secret made by the chart would change at every render of a
# tool that does not read the cluster, helm template or Argo CD). Checked
# container by container: every router whose metrics address is beyond
# 127.0.0.1 reads that file, the web interface sends the same file, both
# mount the state volume, and the step that makes it runs in dbtrail-0.
tok=/var/lib/bintrail/router-status-token
# ctr <doc> <container>: that container's block (containers and initContainers
# are list items at 8 spaces in a pod template).
ctr() { awk -v n="$2" '$0 == "        - name: " n { on = 1; print; next } on && /^        - name: / { exit } on && /^      [a-zA-Z]/ { exit } on' <<<"$1"; }
tokcheck() { # tokcheck <label> <render>
  local d=$tmp/tok routers=0 consoles=0 inits=0 f c addr
  rm -rf "$d"; mkdir -p "$d"
  awk -v d="$d" 'BEGIN { RS = "\n---\n" } { f = d "/" NR; printf "%s", $0 > f; close(f) }' <<<"$2"
  for f in "$d"/*; do
    c=$(ctr "$(cat "$f")" router)
    if [ -n "$c" ]; then
      routers=$((routers + 1))
      grep -qF -- "- {name: state, mountPath: /var/lib/bintrail, readOnly: true}" <<<"$c" || fail "$1: the router does not mount the state volume read-only"
      grep -qF -- "[ -s $tok ] || {" <<<"$c" || fail "$1: the router does not wait for its token"
      addr=$(grep -A1 'name: BINTRAIL_ROUTER_METRICS_ADDR$' <<<"$c" | sed -n 's/.*value: "\(.*\)"$/\1/p')
      case "$addr" in
        127.*|localhost:*|"[::1]:"*) ;;
        *) grep -A1 'name: BINTRAIL_ROUTER_STATUS_TOKEN_FILE$' <<<"$c" | grep -qF -- "value: \"$tok\"" || fail "$1: the router serves /status on $addr with no token file at $tok" ;;
      esac
    fi
    c=$(ctr "$(cat "$f")" console)
    if [ -n "$c" ]; then
      consoles=$((consoles + 1))
      grep -A1 'name: BINTRAIL_CONSOLE_ROUTER_TOKEN_FILE$' <<<"$c" | grep -qF -- "value: \"$tok\"" || fail "$1: the web interface sends no token"
      grep -qF -- "- {name: state, mountPath: /var/lib/bintrail}" <<<"$c" || fail "$1: the web interface does not mount the state volume"
    fi
    c=$(ctr "$(cat "$f")" status-token)
    if [ -n "$c" ]; then
      inits=$((inits + 1))
      grep -qF -- "f=$tok" <<<"$c" || fail "$1: the status-token step writes elsewhere"
      grep -qF -- "- {name: state, mountPath: /var/lib/bintrail}" <<<"$c" || fail "$1: the status-token step does not mount the state volume"
      grep -qF -- 'mv "$f.new" "$f"' <<<"$c" || fail "$1: the status-token step does not write the file whole"
    fi
  done
  [ "$routers" -ge 1 ] && [ "$consoles" = 1 ] && [ "$inits" = 1 ] || fail "$1: $routers routers, $consoles web interfaces and $inits status-token steps found"
}
tokcheck default "$all"
tokcheck ext "$ext"
tokcheck replicas "$(helm template t "$chart" --set port.replicas=2)"
tokcheck "router metrics on 127.0.0.1" "$(helm template t "$chart" --set router.env.BINTRAIL_ROUTER_METRICS_ADDR=127.0.0.1:9091)"
# No Secret for it, nothing the render makes up: two renders give the same.
hasnot "$all" "router-token"
hasnot "$all" "lookup"
[ "$(nopw "$(helm template t "$chart" --set port.replicas=2)")" = "$(nopw "$(helm template t "$chart" --set port.replicas=2)")" ] || fail "two renders with port.replicas differ"
# The step that makes it, run: 48 hex characters, one line, the owner's only,
# and a second run keeps the first token.
init=$(ctr "$(doc "$all" StatefulSet t)" status-token | awk '/^            - \|$/ { on = 1; next } on && /^          [a-z]/ { exit } on { sub(/^              /, ""); print }')
mkdir -p "$tmp/vol"; sh -c "${init//\/var\/lib\/bintrail/$tmp/vol}" || fail "the status-token step fails"
t1=$(cat "$tmp/vol/router-status-token" 2>/dev/null)
[[ "$t1" =~ ^[0-9a-f]{48}$ ]] || fail "the status token is not 48 hex characters on one line: '$t1'"
[ "$(stat -c %a "$tmp/vol/router-status-token" 2>/dev/null || stat -f %Lp "$tmp/vol/router-status-token")" = 600 ] || fail "the status token is not the owner's only"
sh -c "${init//\/var\/lib\/bintrail/$tmp/vol}"; [ "$(cat "$tmp/vol/router-status-token")" = "$t1" ] || fail "a second run of the status-token step changed the token"
printf '\n' > "$tmp/vol/router-status-token"; sh -c "${init//\/var\/lib\/bintrail/$tmp/vol}"
[ "$(wc -c < "$tmp/vol/router-status-token" | tr -d ' ')" = 48 ] || fail "a status token file holding only a newline was kept: the router would refuse every reader forever"
# DuckDB's spatial extension (#3714): one step of dbtrail-0 downloads it into a
# folder of the state volume, which stays through a restart. dbtrail-0's web
# interface and router see that folder read-only; the router pods are given its
# path on the state volume and do not mount it, since they can start before
# the step that makes it. The step mounts nothing else: not the logins, not the
# Secret. What its script does is test/installer's (helm_spatial_3714_test.go).
sprw="- {name: state, mountPath: /var/lib/dbtrail-duckdb, subPath: dbtrail-duckdb}"
spro="- {name: state, mountPath: /var/lib/dbtrail-duckdb, subPath: dbtrail-duckdb, readOnly: true}"
spatial() { # spatial <label> <steps wanted> <helm arguments...>
  local label=$1 steps=$2 r sts dep c first
  shift 2
  r=$(helm template t "$chart" "$@") || { fail "$label does not render"; return; }
  sts=$(doc "$r" StatefulSet t)
  count "$r" "- name: duckdb-spatial" "$steps"
  count "$r" "$sprw" "$steps"
  dep=$(doc "$r" Deployment t-router)
  has "$(ctr "$sts" console)" "$spro"
  if [ -n "$dep" ]; then
    count "$r" "$spro" 1
    hasnot "$dep" "subPath"
    grep -A1 'name: BINTRAIL_DUCKDB_EXTENSION_DIR$' <<<"$(ctr "$dep" router)" | grep -qF 'value: "/var/lib/bintrail/dbtrail-duckdb"' || fail "$label: the router pods are not told where the spatial extension is"
  else
    count "$r" "$spro" 2
    has "$(ctr "$sts" router)" "$spro"
    hasnot "$r" "BINTRAIL_DUCKDB_EXTENSION_DIR"
  fi
  count "$sts" "claimName: t-state" 1
  # The first step makes the folder, before any container mounts it.
  first=$(awk '/^      initContainers:$/ { on = 1; next } on && /^        - name: / { print $3; exit }' <<<"$sts")
  [ "$first" = status-token ] || fail "$label: the first step is $first, not status-token, which makes the folder of the spatial extension"
  has "$(ctr "$sts" status-token)" "mkdir -p /var/lib/bintrail/dbtrail-duckdb ||"
  c=$(ctr "$sts" duckdb-spatial)
  if [ "$steps" = 1 ]; then
    count "$c" "mountPath:" 1
    has "$c" "$sprw"
    has "$c" "exit 0"
    has "$c" "SPATIAL_SHA_"
    # An init container: before the console in the pod.
    [ "$(grep -n -- '- name: duckdb-spatial$' <<<"$sts" | cut -d: -f1)" -lt "$(grep -n '^      containers:$' <<<"$sts" | cut -d: -f1)" ] || fail "$label: the duckdb-spatial step is not an init container"
  else
    hasnot "$r" "SPATIAL_SHA_"
    hasnot "$r" "extensions.duckdb.org"
  fi
}
spatial default 1
spatial replicas 1 --set port.replicas=2
spatial "download false" 0 --set duckdbSpatial.download=false
spatial "download false, replicas" 0 --set duckdbSpatial.download=false,port.replicas=1
# status-token, run: it makes the folder with a token already there too, and one
# that cannot be made (a file has its name) does not stop the pod.
foldvol=$tmp/foldvol; mkdir -p "$foldvol"
foldrun() { sh -c "${init//\/var\/lib\/bintrail/$foldvol}" 2>/dev/null; }
foldrun || fail "the status-token step fails"
[ -d "$foldvol/dbtrail-duckdb" ] || fail "the status-token step does not make the folder of the spatial extension"
rmdir "$foldvol/dbtrail-duckdb"; foldrun || fail "the status-token step fails with a token there"
[ -d "$foldvol/dbtrail-duckdb" ] || fail "with a token there, the status-token step does not make the folder of the spatial extension"
rmdir "$foldvol/dbtrail-duckdb"; rm -f "$foldvol/router-status-token"; : > "$foldvol/dbtrail-duckdb"
foldrun || fail "a folder that cannot be made stops the pod"
rm -f "$foldvol/router-status-token"
has "$(sh -c "${init//\/var\/lib\/bintrail/$foldvol}" 2>&1)" "this pod's next steps may not start, or the extension cannot be added. Free space on that volume, or let user 999 write in it, then delete the pod."
[ -s "$foldvol/router-status-token" ] || fail "a folder that cannot be made leaves the pod without its status token"
# The script reaches the pod as the file has it.
got=$(ctr "$(doc "$all" StatefulSet t)" duckdb-spatial | awk '/^            - \|$/ { on = 1; next } on && /^          [a-z]/ { exit } on { sub(/^              /, ""); print }')
[ "$got" = "$(cat "$chart/files/duckdb-spatial.sh")" ] || fail "the duckdb-spatial step does not run files/duckdb-spatial.sh as it is"
refused "/duckdbSpatial/download" --set duckdbSpatial.download=yes
refused "/duckdbSpatial/download" --set duckdbSpatial.download=1
refused "/duckdbSpatial/download" --set-string duckdbSpatial.download=false
refused "/duckdbSpatial" --set duckdbSpatial.skip=true
# Nothing the chart renders may stop the step from reaching the internet: its
# one NetworkPolicy is for what comes in, to the router pods.
np=$(doc "$(helm template t "$chart" --set port.replicas=1)" NetworkPolicy t-port-routers)
has "$np" "policyTypes: [Ingress]"
hasnot "$np" "egress"
for k in BINTRAIL_ROUTER_STATUS_TOKEN BINTRAIL_ROUTER_STATUS_TOKEN_FILE; do refused "router.env: $k is not set here" --set router.env.$k=x; done
for k in BINTRAIL_CONSOLE_ROUTER_TOKEN BINTRAIL_CONSOLE_ROUTER_TOKEN_FILE; do refused "console.env: $k is not set here" --set console.env.$k=x; done
# The read-only monitoring token: a key of the Secret, made and read back like
# the passwords, sent to the web interface only as a file from a volume of its
# own that is optional (a Secret of yours without the key starts all the same,
# with the token off), never to a router.
mon=/run/monitoring-token/monitoring-token
monmount="- {name: monitoring-token, mountPath: /run/monitoring-token, readOnly: true}"
has "$secret_tpl" '"port-password" "monitoring-token" "history-token" "registration-token" }}'
count "$all" "  monitoring-token: " 1
montok=$(sed -n 's/^  monitoring-token: //p' <<<"$all" | base64 -d)
[[ "$montok" =~ ^[A-Za-z0-9]{32}$ ]] || fail "the monitoring token is not 32 letters and digits"
for m in "all:t:$all" "ext:mine:$ext" "replicas:t:$(helm template t "$chart" --set port.replicas=2)"; do
  label=${m%%:*}; rest=${m#*:}; sname=${rest%%:*}; r=${rest#*:}
  count "$r" "BINTRAIL_CONSOLE_MONITORING_TOKEN" 1
  count "$r" "$monmount" 1
  count "$r" "optional: true" 3
  sts=$(doc "$r" StatefulSet t)
  c=$(ctr "$sts" console)
  grep -A1 'name: BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE$' <<<"$c" | grep -qF -- "value: $mon" || fail "$label: the web interface does not read the monitoring token file"
  grep -qF -- "$monmount" <<<"$c" || fail "$label: the web interface does not mount the monitoring token"
  v=$(ctr "$sts" monitoring-token)
  for w in "secretName: $sname" "optional: true" "defaultMode: 0440" "- {key: monitoring-token, path: monitoring-token}"; do
    grep -qF -- "$w" <<<"$v" || fail "$label: the monitoring token's volume has no \"$w\""
  done
  for k in router web-login status-token; do
    if grep -qF monitoring <<<"$(ctr "$sts" $k)"; then fail "$label: $k sees the monitoring token"; fi
  done
  if grep -qF monitoring <<<"$(doc "$r" Deployment t-router)"; then fail "$label: the router pods see the monitoring token"; fi
done
for k in BINTRAIL_CONSOLE_MONITORING_TOKEN BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE; do
  refused "console.env: $k is not set here: the web interface reads the monitoring token from the key monitoring-token of the Secret" --set console.env.$k=x
done
has "$notes" "get secret t -o jsonpath='{.data.monitoring-token}' | base64 -d | grep . || { echo 'no monitoring-token read: the Secret has no such key (the token is off), or kubectl failed above' >&2; false; }"
if grep -qE '^[[:space:]]*monitoring-token: ' <<<"$notes"; then fail "the notes hold a monitoring-token data line"; fi
has "$(helm template t "$tmp/c" --set existingSecret=mine --show-only templates/notes.yaml)" "get secret mine -o jsonpath='{.data.monitoring-token}'"
# An upgrade keeps the key, and adds it to a Secret made before it: the
# Secret rendered with lookup replaced by what it would read back.
upg() { # upg <dir> <dict args>
  rm -rf "${tmp:?}/$1"; cp -R "$chart" "$tmp/$1"
  sed -i.bak 's|(lookup "v1" "Secret" .Release.Namespace .Release.Name).data|(dict '"$2"')|' "$tmp/$1/templates/secret.yaml"
  grep -qF "(dict $2)" "$tmp/$1/templates/secret.yaml" || fail "upg: the lookup in secret.yaml was not replaced"
  helm template t "$tmp/$1" --show-only templates/secret.yaml
}
u=$(upg up1 '"index-password" "aW5k" "web-password" "d2Vi" "port-password" "cG9y"')
for w in "index-password: aW5k" "web-password: d2Vi" "port-password: cG9y"; do count "$u" "$w" 1; done
[[ "$(sed -n 's/^  monitoring-token: //p' <<<"$u" | base64 -d)" =~ ^[A-Za-z0-9]{32}$ ]] || fail "an upgrade from a Secret without monitoring-token does not add one of 32 letters and digits"
u=$(upg up2 '"index-password" "aW5k" "web-password" "d2Vi" "port-password" "cG9y" "monitoring-token" "bW9u"')
count "$u" "  monitoring-token: bW9u" 1
# The words after install name the key and never hold its value, and the
# command says so when the key is missing instead of printing an empty line.
notes_src=$(cat "$chart/templates/NOTES.txt")
hasnot "$notes_src" "lookup"
hasnot "$notes_src" "b64dec"
monline=$(grep -F "{.data.monitoring-token}" <<<"$notes" | sed 's/^ *//')
mkdir -p "$tmp/bin"; printf '#!/bin/sh\n[ -n "$KFAIL" ] && { echo "error: secrets is forbidden" >&2; exit 1; }\nprintf %%s "$FAKE"\n' >"$tmp/bin/kubectl"; chmod +x "$tmp/bin/kubectl"
monmsg="no monitoring-token read: the Secret has no such key (the token is off), or kubectl failed above"
# notesrun <FAKE> <KFAIL>: sets so (stdout), se (stderr) and rc of the notes' command.
notesrun() { rc=0; so=$(FAKE=$1 KFAIL=$2 PATH="$tmp/bin:$PATH" sh -c "$monline" 2>"$tmp/se") || rc=$?; se=$(cat "$tmp/se"); }
notesrun "$(printf 'tok123' | base64)" ""
[ "$so" = tok123 ] && [ "$rc" = 0 ] && [ -z "$se" ] || fail "the notes' command with the key: stdout '$so', exit $rc, stderr '$se'"
notesrun "" ""
[ -z "$so" ] && [ "$rc" != 0 ] && [ "$se" = "$monmsg" ] || fail "the notes' command without the key: stdout '$so', exit $rc, stderr '$se'"
notesrun "" 1
[ -z "$so" ] && [ "$rc" != 0 ] && [ "$se" = "error: secrets is forbidden"$'\n'"$monmsg" ] || fail "the notes' command when kubectl fails: stdout '$so', exit $rc, stderr '$se'"
# The variables only the chart sets are ones DBTrail reads.
for v in $only_here; do
  [[ $v == BINTRAIL_* ]] || continue
  grep -rqF --include='*.go' --exclude='*_test.go' "\"$v\"" ../../consoleapp ../../internal || fail "$v is read by nothing in consoleapp or internal"
done
# The Secret's files are 0440: readable by the containers' group.
count "$all" "fsGroup: 999" 2
count "$ext" "fsGroup: 999" 1
# A Secret of yours whose monitoring-token is one of its passwords is refused
# where lookup reads the cluster (helm template cannot: lookup replaced here).
ck() { # ck <dict args> <helm args...>: render with existingSecret's lookup given
  local d=$1; shift
  rm -rf "${tmp:?}/ck"; cp -R "$chart" "$tmp/ck"
  sed -i.bak 's|(lookup "v1" "Secret" .Release.Namespace .Values.existingSecret).data|(dict '"$d"')|' "$tmp/ck/templates/checks.yaml"
  grep -qF "(dict $d)" "$tmp/ck/templates/checks.yaml" || fail "ck: the lookup in checks.yaml was not replaced"
  helm template t "$tmp/ck" "$@" 2>&1
}
pw='"index-password" "aW5k" "web-password" "d2Vi" "port-password" "cG9y"'
for kv in index-password:aW5k web-password:d2ViCg== port-password:cG9y; do
  if out=$(ck "$pw \"monitoring-token\" \"${kv#*:}\"" --set existingSecret=mine); then
    fail "existingSecret with monitoring-token equal to ${kv%%:*} renders"
  else
    grep -qF "existingSecret: the key monitoring-token of the Secret mine is the same as its ${kv%%:*}" <<<"$out" || fail "monitoring-token equal to ${kv%%:*} is refused without saying so: $out"
  fi
done
ck "$pw \"monitoring-token\" \"bW9u\"" --set existingSecret=mine >/dev/null || fail "existingSecret with a monitoring-token of its own is refused"
ck "$pw" --set existingSecret=mine >/dev/null || fail "existingSecret without monitoring-token is refused"
ck "$pw \"monitoring-token\" \"cG9y\"" >/dev/null || fail "the chart's own Secret is checked as if it were existingSecret"
# The history token: the same shape as the monitoring token, with its own key,
# volume and file, for the web interface only, never for a router.
hist=/run/history-token/history-token
histmount="- {name: history-token, mountPath: /run/history-token, readOnly: true}"
has "$secret_tpl" '"monitoring-token" "history-token" "registration-token" }}'
count "$all" "  history-token: " 1
histtok=$(sed -n 's/^  history-token: //p' <<<"$all" | base64 -d)
[[ "$histtok" =~ ^[A-Za-z0-9]{32}$ ]] || fail "the history token is not 32 letters and digits"
[ "$histtok" != "$montok" ] || fail "the history token is the monitoring token"
for m in "all:t:$all" "ext:mine:$ext" "replicas:t:$(helm template t "$chart" --set port.replicas=2)"; do
  label=${m%%:*}; rest=${m#*:}; sname=${rest%%:*}; r=${rest#*:}
  count "$r" "BINTRAIL_CONSOLE_HISTORY_TOKEN" 1
  count "$r" "$histmount" 1
  sts=$(doc "$r" StatefulSet t)
  c=$(ctr "$sts" console)
  grep -A1 'name: BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE$' <<<"$c" | grep -qF -- "value: $hist" || fail "$label: the web interface does not read the history token file"
  grep -qF -- "$histmount" <<<"$c" || fail "$label: the web interface does not mount the history token"
  v=$(ctr "$sts" history-token)
  grep -qF -- "emptyDir: {medium: Memory, sizeLimit: 1Mi}" <<<"$v" || fail "$label: the history token's volume is not a memory emptyDir"
  v=$(ctr "$sts" history-secret)
  for w in "secretName: $sname" "optional: true" "defaultMode: 0440"; do
    grep -qF -- "$w" <<<"$v" || fail "$label: the history-secret volume has no \"$w\""
  done
  hc=$(ctr "$sts" history-check)
  for w in "- {name: history-secret, mountPath: /run/history-secret, readOnly: true}" "- {name: history-token, mountPath: /run/history-token}" "allowPrivilegeEscalation: false"; do
    grep -qF -- "$w" <<<"$hc" || fail "$label: the history-check step has no \"$w\""
  done
  # Only the history-check step mounts the Secret's keys this way.
  for k in console router web-login status-token; do
    if grep -qF history-secret <<<"$(ctr "$sts" $k)"; then fail "$label: $k mounts the history-secret volume"; fi
  done
  for k in router web-login status-token; do
    if grep -qF history-token <<<"$(ctr "$sts" $k)"; then fail "$label: $k sees the history token"; fi
  done
  if grep -qF history-token <<<"$(doc "$r" Deployment t-router)"; then fail "$label: the router pods see the history token"; fi
done
for k in BINTRAIL_CONSOLE_HISTORY_TOKEN BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE; do
  refused "console.env: $k is not set here: the web interface reads the history token from the key history-token of the Secret" --set console.env.$k=x
done
has "$notes" "get secret t -o jsonpath='{.data.history-token}' | base64 -d | grep . || { echo 'no history-token read: the Secret has no such key (the token is off), or kubectl failed above' >&2; false; }"
has "$notes" "sends X-Bintrail-Server"
if grep -qE '^[[:space:]]*history-token: ' <<<"$notes"; then fail "the notes hold a history-token data line"; fi
has "$(helm template t "$tmp/c" --set existingSecret=mine --show-only templates/notes.yaml)" "get secret mine -o jsonpath='{.data.history-token}'"
# An upgrade keeps the key, and adds it to a Secret made before it.
u=$(upg up3 '"index-password" "aW5k" "web-password" "d2Vi" "port-password" "cG9y" "monitoring-token" "bW9u"')
count "$u" "  monitoring-token: bW9u" 1
[[ "$(sed -n 's/^  history-token: //p' <<<"$u" | base64 -d)" =~ ^[A-Za-z0-9]{32}$ ]] || fail "an upgrade from a Secret without history-token does not add one of 32 letters and digits"
u=$(upg up4 '"index-password" "aW5k" "web-password" "d2Vi" "port-password" "cG9y" "monitoring-token" "bW9u" "history-token" "aGlz"')
count "$u" "  history-token: aGlz" 1
count "$u" "  monitoring-token: bW9u" 1
# The notes' command, with the key, without it, and when kubectl fails.
histline=$(grep -F "{.data.history-token}" <<<"$notes" | sed 's/^ *//')
histmsg="no history-token read: the Secret has no such key (the token is off), or kubectl failed above"
histrun() { rc=0; so=$(FAKE=$1 KFAIL=$2 PATH="$tmp/bin:$PATH" sh -c "$histline" 2>"$tmp/se") || rc=$?; se=$(cat "$tmp/se"); }
histrun "$(printf 'hist123' | base64)" ""
[ "$so" = hist123 ] && [ "$rc" = 0 ] && [ -z "$se" ] || fail "the notes' history command with the key: stdout '$so', exit $rc, stderr '$se'"
histrun "" ""
[ -z "$so" ] && [ "$rc" != 0 ] && [ "$se" = "$histmsg" ] || fail "the notes' history command without the key: stdout '$so', exit $rc, stderr '$se'"
histrun "" 1
[ -z "$so" ] && [ "$rc" != 0 ] && [ "$se" = "error: secrets is forbidden"$'\n'"$histmsg" ] || fail "the notes' history command when kubectl fails: stdout '$so', exit $rc, stderr '$se'"
# A Secret of yours whose history-token is one of its passwords or its
# monitoring-token is refused where lookup reads the cluster.
for kv in index-password:aW5k web-password:d2ViCg== port-password:cG9y monitoring-token:bW9u; do
  if out=$(ck "$pw \"monitoring-token\" \"bW9u\" \"history-token\" \"${kv#*:}\"" --set existingSecret=mine); then
    fail "existingSecret with history-token equal to ${kv%%:*} renders"
  else
    grep -qF "existingSecret: the key history-token of the Secret mine is the same as its ${kv%%:*}" <<<"$out" || fail "history-token equal to ${kv%%:*} is refused without saying so: $out"
  fi
done
ck "$pw \"monitoring-token\" \"bW9u\" \"history-token\" \"aGlz\"" --set existingSecret=mine >/dev/null || fail "existingSecret with a history-token of its own is refused"
ck "$pw \"history-token\" \"aGlz\"" --set existingSecret=mine >/dev/null || fail "existingSecret with a history-token and no monitoring-token is refused"
ck "$pw \"history-token\" \"cG9y\"" >/dev/null || fail "the chart's own Secret is checked for history-token as if it were existingSecret"
# The history-check step's script, run against fixture files: the token is
# handed over only when it is set and of its own, and otherwise the .off file
# says why (empty when the key is not set). It always exits 0, and the reason
# names the key, never its value.
hcs=$(ctr "$(doc "$all" StatefulSet t)" history-check | awk '/^            - \|$/ { on = 1; next } on && /^          [a-z]/ { exit } on { sub(/^              /, ""); print }')
[ -n "$hcs" ] || fail "the history-check step's script was not found"
hcrun() { # hcrun <key=value>...: a Secret with those keys; sets hrc, htok, hoff
  rm -rf "${tmp:?}/hs" "$tmp/hd"; mkdir -p "$tmp/hs" "$tmp/hd"
  printf 'stale\n' > "$tmp/hd/history-token.off"; printf 'stale\n' > "$tmp/hd/history-token"
  local kv; for kv in "$@"; do printf '%s' "${kv#*=}" > "$tmp/hs/${kv%%=*}"; done
  local s=${hcs//\/run\/history-secret/$tmp/hs}; s=${s//\/run\/history-token/$tmp/hd}
  hrc=0; sh -c "$s" || hrc=$?
  htok=$(cat "$tmp/hd/history-token" 2>/dev/null || echo "<none>"); hoff=$(cat "$tmp/hd/history-token.off" 2>/dev/null || echo "<none>")
}
pws="index-password=Qz1nd9 web-password=Qz2wb9 port-password=Qz3pt9 monitoring-token=Qz4mn9"
hcrun $pws "history-token=hist-tok"
[ "$hrc" = 0 ] && [ "$htok" = hist-tok ] && [ "$hoff" = "<none>" ] || fail "history-check, a token of its own: exit $hrc, token '$htok', off '$hoff'"
hcrun $pws
[ "$hrc" = 0 ] && [ "$htok" = "<none>" ] && [ -f "$tmp/hd/history-token.off" ] && [ ! -s "$tmp/hd/history-token.off" ] || fail "history-check, no key: exit $hrc, token '$htok', off '$hoff', want an empty .off"
hcrun $pws "history-token= "
[ "$hrc" = 0 ] && [ "$htok" = "<none>" ] && [ "$hoff" = "empty-value" ] || fail "history-check, an empty key: exit $hrc, token '$htok', off '$hoff'"
for k in index-password web-password port-password monitoring-token; do
  v=${pws#*$k=}; v=${v%% *}
  hcrun $pws "history-token=$v"$'\n'
  [ "$hrc" = 0 ] && [ "$htok" = "<none>" ] && [ "$hoff" = "same-as:$k" ] || fail "history-check, equal to $k: exit $hrc, token '$htok', off '$hoff'"
  [[ "$hoff" != *"$v"* ]] || fail "history-check, equal to $k: the reason holds the value"
done
# Without the other keys (a Secret of yours with history-token only).
hcrun "history-token=hist-tok"
[ "$hrc" = 0 ] && [ "$htok" = hist-tok ] && [ "$hoff" = "<none>" ] || fail "history-check, only history-token: exit $hrc, token '$htok', off '$hoff'"
# A key with "history" in its name but not history-token (a typo in a Secret
# of yours): the code names the key, never its value.
for mk in history_token historyToken History-Token; do
  hcrun $pws "$mk=Qz5mis9"
  [ "$hrc" = 0 ] && [ "$htok" = "<none>" ] && [ "$hoff" = "misnamed-key:$mk" ] || fail "history-check, misnamed key $mk: exit $hrc, token '$htok', off '$hoff'"
done
hcrun $pws "history-token=hist-tok" "history_token=Qz5mis9"
[ "$hoff" = "<none>" ] && [ "$htok" = hist-tok ] || fail "history-check, history-token beside a misnamed key: token '$htok', off '$hoff'"
# The registration token: the history token's shape, with its own key,
# volumes, file and registration-check step, for the web interface only.
# The step also refuses a value equal to history-token.
reg=/run/registration-token/registration-token
regmount="- {name: registration-token, mountPath: /run/registration-token, readOnly: true}"
has "$secret_tpl" '"history-token" "registration-token" }}'
count "$all" "  registration-token: " 1
regtok=$(sed -n 's/^  registration-token: //p' <<<"$all" | base64 -d)
[[ "$regtok" =~ ^[A-Za-z0-9]{32}$ ]] || fail "the registration token is not 32 letters and digits"
[ "$regtok" != "$montok" ] && [ "$regtok" != "$histtok" ] || fail "the registration token is the monitoring or the history token"
for m in "all:t:$all" "ext:mine:$ext" "replicas:t:$(helm template t "$chart" --set port.replicas=2)"; do
  label=${m%%:*}; rest=${m#*:}; sname=${rest%%:*}; r=${rest#*:}
  count "$r" "BINTRAIL_CONSOLE_REGISTRATION_TOKEN" 1
  count "$r" "$regmount" 1
  sts=$(doc "$r" StatefulSet t)
  c=$(ctr "$sts" console)
  grep -A1 'name: BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE$' <<<"$c" | grep -qF -- "value: $reg" || fail "$label: the web interface does not read the registration token file"
  grep -qF -- "$regmount" <<<"$c" || fail "$label: the web interface does not mount the registration token"
  v=$(ctr "$sts" registration-token)
  grep -qF -- "emptyDir: {medium: Memory, sizeLimit: 1Mi}" <<<"$v" || fail "$label: the registration token's volume is not a memory emptyDir"
  v=$(ctr "$sts" registration-secret)
  for w in "secretName: $sname" "optional: true" "defaultMode: 0440"; do
    grep -qF -- "$w" <<<"$v" || fail "$label: the registration-secret volume has no \"$w\""
  done
  rc=$(ctr "$sts" registration-check)
  for w in "- {name: registration-secret, mountPath: /run/registration-secret, readOnly: true}" "- {name: registration-token, mountPath: /run/registration-token}" "allowPrivilegeEscalation: false"; do
    grep -qF -- "$w" <<<"$rc" || fail "$label: the registration-check step has no \"$w\""
  done
  for k in console router web-login status-token history-check; do
    if grep -qF registration-secret <<<"$(ctr "$sts" $k)"; then fail "$label: $k mounts the registration-secret volume"; fi
  done
  for k in router web-login status-token history-check; do
    if grep -qF registration-token <<<"$(ctr "$sts" $k)"; then fail "$label: $k sees the registration token"; fi
  done
  if grep -qF registration-token <<<"$(doc "$r" Deployment t-router)"; then fail "$label: the router pods see the registration token"; fi
done
for k in BINTRAIL_CONSOLE_REGISTRATION_TOKEN BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE; do
  refused "console.env: $k is not set here: the web interface reads the registration token from the key registration-token of the Secret" --set console.env.$k=x
done
has "$notes" "get secret t -o jsonpath='{.data.registration-token}' | base64 -d | grep . || { echo 'no registration-token read: the Secret has no such key (the token is off), or kubectl failed above' >&2; false; }"
if grep -qE '^[[:space:]]*registration-token: ' <<<"$notes"; then fail "the notes hold a registration-token data line"; fi
u=$(upg up5 '"index-password" "aW5k" "web-password" "d2Vi" "port-password" "cG9y" "monitoring-token" "bW9u" "history-token" "aGlz"')
[[ "$(sed -n 's/^  registration-token: //p' <<<"$u" | base64 -d)" =~ ^[A-Za-z0-9]{32}$ ]] || fail "an upgrade from a Secret without registration-token does not add one of 32 letters and digits"
u=$(upg up6 '"index-password" "aW5k" "web-password" "d2Vi" "port-password" "cG9y" "monitoring-token" "bW9u" "history-token" "aGlz" "registration-token" "cmVn"')
count "$u" "  registration-token: cmVn" 1
count "$u" "  history-token: aGlz" 1
for kv in index-password:aW5k web-password:d2ViCg== port-password:cG9y monitoring-token:bW9u history-token:aGlz; do
  if out=$(ck "$pw \"monitoring-token\" \"bW9u\" \"history-token\" \"aGlz\" \"registration-token\" \"${kv#*:}\"" --set existingSecret=mine); then
    fail "existingSecret with registration-token equal to ${kv%%:*} renders"
  else
    grep -qF "existingSecret: the key registration-token of the Secret mine is the same as its ${kv%%:*}" <<<"$out" || fail "registration-token equal to ${kv%%:*} is refused without saying so: $out"
  fi
done
ck "$pw \"monitoring-token\" \"bW9u\" \"history-token\" \"aGlz\" \"registration-token\" \"cmVn\"" --set existingSecret=mine >/dev/null || fail "existingSecret with a registration-token of its own is refused"
ck "$pw \"registration-token\" \"cmVn\"" --set existingSecret=mine >/dev/null || fail "existingSecret with a registration-token alone is refused"
# The registration-check step's script, run against fixture files, the same
# cases as history-check's, and history-token as one more key to differ from.
rcs=$(ctr "$(doc "$all" StatefulSet t)" registration-check | awk '/^            - \|$/ { on = 1; next } on && /^          [a-z]/ { exit } on { sub(/^              /, ""); print }')
[ -n "$rcs" ] || fail "the registration-check step's script was not found"
rcrun() { # rcrun <key=value>...: sets rrc, rtok, roff
  rm -rf "${tmp:?}/rs" "$tmp/rd"; mkdir -p "$tmp/rs" "$tmp/rd"
  printf 'stale\n' > "$tmp/rd/registration-token.off"; printf 'stale\n' > "$tmp/rd/registration-token"
  local kv; for kv in "$@"; do printf '%s' "${kv#*=}" > "$tmp/rs/${kv%%=*}"; done
  local s=${rcs//\/run\/registration-secret/$tmp/rs}; s=${s//\/run\/registration-token/$tmp/rd}
  rrc=0; sh -c "$s" || rrc=$?
  rtok=$(cat "$tmp/rd/registration-token" 2>/dev/null || echo "<none>"); roff=$(cat "$tmp/rd/registration-token.off" 2>/dev/null || echo "<none>")
}
rpws="$pws history-token=Qz6hs9"
rcrun $rpws "registration-token=reg-tok"
[ "$rrc" = 0 ] && [ "$rtok" = reg-tok ] && [ "$roff" = "<none>" ] || fail "registration-check, a token of its own: exit $rrc, token '$rtok', off '$roff'"
rcrun $rpws
[ "$rrc" = 0 ] && [ "$rtok" = "<none>" ] && [ -f "$tmp/rd/registration-token.off" ] && [ ! -s "$tmp/rd/registration-token.off" ] || fail "registration-check, no key: exit $rrc, token '$rtok', off '$roff', want an empty .off"
rcrun $rpws "registration-token= "
[ "$rrc" = 0 ] && [ "$rtok" = "<none>" ] && [ "$roff" = "empty-value" ] || fail "registration-check, an empty key: exit $rrc, token '$rtok', off '$roff'"
for k in index-password web-password port-password monitoring-token history-token; do
  v=${rpws#*$k=}; v=${v%% *}
  rcrun $rpws "registration-token=$v"$'\n'
  [ "$rrc" = 0 ] && [ "$rtok" = "<none>" ] && [ "$roff" = "same-as:$k" ] || fail "registration-check, equal to $k: exit $rrc, token '$rtok', off '$roff'"
  [[ "$roff" != *"$v"* ]] || fail "registration-check, equal to $k: the reason holds the value"
done
rcrun "registration-token=reg-tok"
[ "$rrc" = 0 ] && [ "$rtok" = reg-tok ] && [ "$roff" = "<none>" ] || fail "registration-check, only registration-token: exit $rrc, token '$rtok', off '$roff'"
for mk in registration_token registrationToken Registration-Token; do
  rcrun $rpws "$mk=Qz7mis9"
  [ "$rrc" = 0 ] && [ "$rtok" = "<none>" ] && [ "$roff" = "misnamed-key:$mk" ] || fail "registration-check, misnamed key $mk: exit $rrc, token '$rtok', off '$roff'"
done
# history_token is the other token's typo, not this one's: off and silent.
rcrun $rpws "history_token=Qz7mis9"
[ "$rrc" = 0 ] && [ "$rtok" = "<none>" ] && [ -f "$tmp/rd/registration-token.off" ] && [ ! -s "$tmp/rd/registration-token.off" ] || fail "registration-check, the history token's typo: token '$rtok', off '$roff'"
# The history-check step does not read registration-token, and still hands its
# own token over beside one.
hcrun $pws "history-token=hist-tok" "registration-token=hist-tok"
[ "$hrc" = 0 ] && [ "$htok" = hist-tok ] || fail "history-check beside a registration-token: token '$htok', off '$hoff'"
# With replicas, only dbtrail-0 reaches 9091 of the router pods; every pod the
# MySQL port. Off with port.networkPolicy false, none with 0.
np=$(doc "$(helm template t "$chart" --set port.replicas=1)" NetworkPolicy t-port-routers)
[ -n "$np" ] || fail "port.replicas=1: no NetworkPolicy over the router pods"
has "$np" "policyTypes: [Ingress]"
has "$np" "- {port: mysql, protocol: TCP}"
has "$np" "- {port: router-metrics, protocol: TCP}"
count "$np" "app.kubernetes.io/component: server" 1
count "$np" "from:" 1
for w in namespaceSelector ipBlock namespaces:; do hasnot "$np" "$w"; done
[ "$(awk '/- ports:/{p=1} /- from:/{p=0} p' <<<"$np" | grep -c 'port: router-metrics')" = 0 ] || fail "the open rule lets the status port through"
hasnot "$(helm template t "$chart" --set port.replicas=1,port.networkPolicy=false)" "kind: NetworkPolicy"
hasnot "$all" "kind: NetworkPolicy"
refused "/port/networkPolicy" --set-string port.networkPolicy=no
# The words after install name the router pods' rollout with replicas.
notes2=$(helm template t "$tmp/c" --set port.replicas=2 --show-only templates/notes.yaml) || fail "the notes do not render with port.replicas"
has "$notes2" "rollout status deployment/t-router"
hasnot "$notes" "deployment/"

# Each router pod with a copy of its own (port.ownCopy, #3888).
own=$(helm template t "$chart" --set port.replicas=2,port.ownCopy.enabled=true)
# Off, the default, renders as before, with router pods too.
[ "$(nopw "$(helm template t "$chart" --set port.ownCopy.enabled=false)")" = "$(nopw "$all")" ] || fail "port.ownCopy.enabled=false does not render as the default"
[ "$(nopw "$(helm template t "$chart" --set port.replicas=2,port.ownCopy.enabled=false)")" = "$(nopw "$(helm template t "$chart" --set port.replicas=2)")" ] || fail "port.ownCopy.enabled=false changes the router pods"
for w in "t-follow" "FOLLOW" "follow-tls" "volumeClaimTemplates"; do hasnot "$(helm template t "$chart" --set port.replicas=2)" "$w"; done
# The router pods: a StatefulSet with a volume each, not on dbtrail-0's node
# and not on its volume, spread over the nodes.
hasnot "$own" "kind: Deployment"
rs=$(doc "$own" StatefulSet t-router)
[ -n "$rs" ] || fail "port.ownCopy: no router StatefulSet"
has "$rs" "replicas: 2"
has "$rs" "volumeClaimTemplates:"
has "$rs" "storage: 50Gi"
hasnot "$rs" "claimName: t-state"
hasnot "$rs" "podAffinity"
has "$rs" "topologyKey: kubernetes.io/hostname"
has "$rs" "whenUnsatisfiable: ScheduleAnyway"
# Its two containers: the router reads the volume, follow writes it, asking
# dbtrail-0 by its Service, over TLS, with the token. follow is not given the
# certificate's key, nor any password.
has "$rs" "- {name: state, mountPath: /var/lib/bintrail, readOnly: true}"
has "$rs" 'args: ["follow"]'
has "$rs" '- {name: BINTRAIL_FOLLOW_FROM, value: "https://t-follow:8443"}'
has "$rs" "- {name: BINTRAIL_FOLLOW_CA, value: /run/follow/follow-tls.crt}"
has "$rs" "- {name: BINTRAIL_FOLLOW_TOKEN_FILE, value: /run/follow/follow-token}"
has "$rs" "- {name: BINTRAIL_ROUTER_STATUS_TOKEN_FILE, value: /var/lib/bintrail/router-status-token}"
hasnot "$rs" "follow-tls.key"
count "$rs" "secretKeyRef" 1
count "$rs" "path: /readyz" 1
count "$rs" "runAsNonRoot: true" 1
count "$rs" "allowPrivilegeEscalation: false" 4
# dbtrail-0 serves it: the listener, its token, certificate and key, a
# Service, and no tie to the router pods' node.
os=$(doc "$own" StatefulSet t)
has "$os" 'value: "0.0.0.0:8443"'
has "$os" 'value: "/run/follow/follow-token"'
has "$os" 'value: "/run/follow/follow-tls.crt"'
has "$os" 'value: "/run/follow/follow-tls.key"'
has "$os" "- {name: follow, containerPort: 8443}"
hasnot "$os" "podAffinity"
if grep -qx ' *- name: router' <<<"$os"; then fail "port.ownCopy: the router container is still in dbtrail-0"; fi
fs=$(doc "$own" Service t-follow)
has "$fs" "app.kubernetes.io/component: server"
has "$fs" "- {name: follow, port: 8443, targetPort: follow}"
# The Secret holds the token and a certificate for the Service's name.
sec=$(doc "$own" Secret t)
for k in follow-token follow-tls.crt follow-tls.key; do count "$sec" "  $k: " 1; done
if command -v openssl >/dev/null; then
  san=$(awk '$1 == "follow-tls.crt:" { print $2 }' <<<"$sec" | base64 -d | openssl x509 -noout -ext subjectAltName 2>/dev/null) || fail "port.ownCopy: follow-tls.crt is not a certificate"
  has "$san" "DNS:t-follow,"
  has "$san" "DNS:t-follow.default.svc.cluster.local"
fi
hasnot "$all" "follow-token"
# A Secret of yours is used as it is.
oext=$(helm template t "$chart" --set port.replicas=2,port.ownCopy.enabled=true,existingSecret=mine)
hasnot "$oext" "kind: Secret"
# Five uses without it, and two more: dbtrail-0 and the router pods.
count "$oext" "secretName: mine" 7
# The budget: the router pods one at a time, with 2 or more.
ob=$(helm template t "$chart" --set port.replicas=2,port.ownCopy.enabled=true,podDisruptionBudget.enabled=true)
[ -n "$(doc "$ob" PodDisruptionBudget t-router)" ] || fail "port.ownCopy with 2 router pods: no budget over them"
[ -z "$(doc "$(helm template t "$chart" --set port.replicas=1,port.ownCopy.enabled=true,podDisruptionBudget.enabled=true)" PodDisruptionBudget t-router)" ] || fail "port.ownCopy with 1 router pod: a budget over it would stop every drain"
# Placement and size of yours.
op=$(doc "$(helm template t "$chart" --set port.replicas=2,port.ownCopy.enabled=true,port.ownCopy.size=200Gi,port.ownCopy.storageClass=fast,port.ownCopy.nodeSelector.pool=a)" StatefulSet t-router)
has "$op" "storage: 200Gi"
has "$op" "storageClassName: fast"
has "$op" "pool: a"
helm lint --strict "$chart" --set port.replicas=2,port.ownCopy.enabled=true >/dev/null || fail "port.ownCopy does not lint"
has "$(helm template t "$tmp/c" --set port.replicas=2,port.ownCopy.enabled=true --show-only templates/notes.yaml)" "rollout status statefulset/t-router"
refused "port.replicas 1 or more" --set port.ownCopy.enabled=true
refused "the chart sets it" --set port.replicas=2,port.ownCopy.enabled=true,console.env.BINTRAIL_CONSOLE_FOLLOW_LISTEN=x
refused "/port/ownCopy/size" --set port.replicas=2,port.ownCopy.enabled=true,port.ownCopy.size=lots
refused "/port/ownCopy" --set port.ownCopy.replicas=2

# A second pod like dbtrail-0 that waits for its turn (server.standby, #3888).
sbset=port.replicas=2,port.ownCopy.enabled=true,server.standby.enabled=true
sb=$(helm template t "$chart" --set "$sbset")
# Off, the default, renders as before, alone and with port.ownCopy.
[ "$(nopw "$(helm template t "$chart" --set server.standby.enabled=false)")" = "$(nopw "$all")" ] || fail "server.standby.enabled=false does not render as the default"
# (Less the follow listener's token and certificate, made anew at each render.)
nofollow() { nopw "$1" | grep -v '^  follow-t'; }
[ "$(nofollow "$(helm template t "$chart" --set port.replicas=2,port.ownCopy.enabled=true,server.standby.enabled=false)")" = "$(nofollow "$own")" ] || fail "server.standby.enabled=false changes port.ownCopy"
for w in "t-standby" "BINTRAIL_CONSOLE_STANDBY" "/api/active" "podAntiAffinity"; do hasnot "$own" "$w"; done
# dbtrail-0 keeps its name, its volume and its selector: turning this on
# never replaces it. The second pod is a StatefulSet of its own, of one pod,
# with a volume of its own.
s0=$(doc "$sb" StatefulSet t)
s1=$(doc "$sb" StatefulSet t-standby)
[ -n "$s0" ] && [ -n "$s1" ] || fail "server.standby: the two StatefulSets are not both rendered"
has "$s0" "claimName: t-state"
# An upgrade replaces the pod that waits, which is never ready.
has "$s0" "podManagementPolicy: Parallel"
has "$s1" "podManagementPolicy: Parallel"
has "$s0" "rollingUpdate: {maxUnavailable: 2}"
has "$s1" "rollingUpdate: {maxUnavailable: 2}"
hasnot "$(doc "$own" StatefulSet t)" "podManagementPolicy"
hasnot "$s0" "claimName: t-state-standby"
hasnot "$s0" 'dbtrail.io/standby: "true"'
has "$s1" "claimName: t-state-standby"
count "$s1" 'dbtrail.io/standby: "true"' 2
[ -n "$(doc "$sb" PersistentVolumeClaim t-state-standby)" ] || fail "server.standby: no state volume for the second pod"
for d in "$s0" "$s1"; do
  count "$d" "replicas: 1" 1
  # Both are given the same settings: which one waits is decided on the
  # history store.
  has "$d" "name: BINTRAIL_CONSOLE_STANDBY"
  has "$d" 'value: "https://t-follow:8443"'
  has "$d" 'value: "/run/follow/follow-tls.crt"'
  has "$d" "name: BINTRAIL_CONSOLE_FOLLOW_LISTEN"
  # Ready only with the turn; alive either way.
  count "$d" "httpGet: {path: /api/active, port: http}" 1
  count "$d" "httpGet: {path: /api/healthz, port: http}" 2
  # Never both on one node.
  has "$d" "podAntiAffinity:"
  has "$d" "requiredDuringSchedulingIgnoredDuringExecution:"
  has "$d" "topologyKey: kubernetes.io/hostname"
done
# The pod that waits serves nothing: the follow Service names only the one
# that runs, and so does the web interface's (the default for a Service).
has "$(doc "$sb" Service t-follow)" "publishNotReadyAddresses: false"
hasnot "$(doc "$sb" Service t)" "publishNotReadyAddresses"
# An affinity of yours replaces the chart's.
sba=$(doc "$(helm template t "$chart" --set "$sbset" --set server.affinity.nodeAffinity.x=y)" StatefulSet t-standby)
has "$sba" "nodeAffinity:"
hasnot "$sba" "podAntiAffinity:"
helm lint --strict "$chart" --set "$sbset" >/dev/null || fail "server.standby does not lint"
refused "needs port.ownCopy.enabled" --set server.standby.enabled=true
refused "needs port.ownCopy.enabled" --set port.replicas=2,server.standby.enabled=true
refused "the chart sets it" --set "$sbset" --set-string console.env.BINTRAIL_CONSOLE_STANDBY=0
refused "the chart sets it" --set "$sbset" --set console.env.BINTRAIL_FOLLOW_FROM=x
refused "/server/standby" --set "$sbset" --set server.standby.replicas=2

# Two history servers, one writable and one its replica (historyStore.replica,
# #3888).
[ "$(nopw "$(helm template t "$chart" --set historyStore.replica.enabled=false)")" = "$(nopw "$all")" ] || fail "historyStore.replica.enabled=false does not render as the default"
for w in "t-history-b" "t-history-a" "BINTRAIL_INDEX_PAIR" "gtid-mode" "dbtrail_ha"; do hasnot "$all" "$w"; done
pair=$(helm template t "$chart" --set historyStore.replica.enabled=true)
h0=$(doc "$pair" StatefulSet t-history)
h1=$(doc "$pair" StatefulSet t-history-b)
[ -n "$h0" ] && [ -n "$h1" ] || fail "historyStore.replica: the two StatefulSets are not both rendered"
for h in "$h0" "$h1"; do
  # An upgrade must replace the replica too, which is never ready.
  has "$h" "podManagementPolicy: Parallel"
  has "$h" "rollingUpdate: {maxUnavailable: 2}"
  has "$h" "--gtid-mode=ON"
  has "$h" "--enforce-gtid-consistency=ON"
  has "$h" "--log-bin=binlog"
  has "$h" "--binlog-expire-logs-seconds=86400"
  has "$h" "--plugin-load-add=mysql_clone.so"
  hasnot "$h" "--skip-log-bin"
  hasnot "$h" "mysqladmin"
  # Ready only as the writable server: its own record names it, it takes
  # writes, and the other has not taken over since.
  has "$h" "primary_uuid = @@server_uuid AND @@global.super_read_only = 0"
  has "$h" '[ -z "$other" ] || [ "$other" -le "$me" ]'
  # Never both on one node.
  has "$h" "podAntiAffinity"
  has "$h" "topologyKey: kubernetes.io/hostname"
done
has "$h0" "--server-id=1"
has "$h1" "--server-id=2"
has "$h0" "claimName: t-history"
hasnot "$h0" "claimName: t-history-b"
has "$h1" "claimName: t-history-b"
hasnot "$h0" 'dbtrail.io/history-second: "true"'
count "$h1" 'dbtrail.io/history-second: "true"' 2
# Each asks the other one.
has "$h0" "mysql -h t-history-b -u root"
has "$h1" "mysql -h t-history-a -u root"
[ -n "$(doc "$pair" PersistentVolumeClaim t-history-b)" ] || fail "historyStore.replica: no volume for the second server"
# Each server by itself, ready or not; the one address keeps its selector.
for l in a b; do
  svc=$(doc "$pair" Service "t-history-$l")
  has "$svc" "publishNotReadyAddresses: true"
done
has "$(doc "$pair" Service t-history-a)" "statefulset.kubernetes.io/pod-name: t-history-0"
has "$(doc "$pair" Service t-history-b)" "statefulset.kubernetes.io/pod-name: t-history-b-0"
hasnot "$(doc "$pair" Service t-history)" "publishNotReadyAddresses"
hasnot "$(doc "$pair" Service t-history)" "pod-name"
# The server pod keeps the pair, through the two addresses, and still writes
# through the one.
ps=$(doc "$pair" StatefulSet t)
has "$ps" 'value: "t-history-a:3306,t-history-b:3306"'
has "$ps" "name: BINTRAIL_INDEX_PAIR_TAKEOVER_AFTER"
has "$ps" "@tcp(t-history:3306)/bintrail_index"
has "$(doc "$(helm template t "$chart" --set historyStore.replica.enabled=true,historyStore.replica.takeoverAfter=45s,historyStore.replica.binlogHours=2)" StatefulSet t-history-b)" "--binlog-expire-logs-seconds=7200"
# With server.standby, both DBTrail pods keep it.
count "$(helm template t "$chart" --set "$sbset" --set historyStore.replica.enabled=true)" 'value: "t-history-a:3306,t-history-b:3306"' 2
# An affinity of yours replaces the chart's.
hasnot "$(doc "$(helm template t "$chart" --set historyStore.replica.enabled=true --set historyStore.affinity.nodeAffinity.x=y)" StatefulSet t-history-b)" "podAntiAffinity"
helm lint --strict "$chart" --set historyStore.replica.enabled=true >/dev/null || fail "historyStore.replica does not lint"
refused "the MySQL is yours, and so is its replica" --set historyStore.replica.enabled=true,historyStore.externalDsnSecret=dsn
refused "historyStore.replica sets it" --set historyStore.replica.enabled=true --set console.env.BINTRAIL_INDEX_PAIR=x
refused "historyStore.replica sets it" --set console.env.BINTRAIL_INDEX_PAIR_TAKEOVER_AFTER=30s
refused "/historyStore/replica" --set historyStore.replica.enabled=true,historyStore.replica.takeoverAfter=soon
refused "/historyStore/replica" --set historyStore.replica.replicas=2

# The chart is the newest release (the release commit sets it), and the check
# itself does what it says.
bash check-version.sh || fail "Chart.yaml is not the newest release of docs/CHANGELOG.md"
bash check-version_test.sh >/dev/null || fail "check-version_test.sh failed: run it to see which case"

[ "$bad" = 0 ] && echo "chart OK"
exit "$bad"
