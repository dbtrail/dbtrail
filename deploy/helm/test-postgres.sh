#!/usr/bin/env bash
# test.sh for the chart for PostgreSQL servers (dbtrail-postgres): lints and
# renders it, and checks what must and must not render. Needs helm. Run from
# anywhere; exits 1 and says what it found.
set -euo pipefail
cd "$(dirname "$0")"
chart=dbtrail-postgres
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
# has, for text of more than one line (grep -F takes each line as a pattern).
hasblock() { [[ "$1" == *"$2"* ]] || fail "not rendered: $2"; }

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

count "$ext" "kind: StatefulSet" 1
count "$ext" "kind: PersistentVolumeClaim" 1
hasnot "$ext" "kind: Secret"
hasnot "$ext" "image: mysql:"
has "$ext" "{name: dsn, key: INDEX_DSN}"
has "$ext" "{name: mine, key: port-password}"

# The protections. Each is counted in both renders, so one taken out of one
# pod or one container is seen.
count "$all" "updateStrategy: {type: RollingUpdate}" 2
count "$ext" "updateStrategy: {type: RollingUpdate}" 1
yaml=$(grep -v '^[[:space:]]*#' <<<"$all")
for w in OnDelete Parallel maxUnavailable partition; do hasnot "$yaml" "$w"; done
# Nothing runs as root: two pods, six containers (web-login, history-check, registration-check,
# console, router, history store) in $all; one pod and five containers in $ext.
count "$all" "runAsNonRoot: true" 2
count "$ext" "runAsNonRoot: true" 1
count "$all" "runAsUser: 999" 2
count "$ext" "runAsUser: 999" 1
count "$all" 'drop: ["ALL"]' 6
count "$ext" 'drop: ["ALL"]' 5
count "$all" "allowPrivilegeEscalation: false" 6
count "$ext" "allowPrivilegeEscalation: false" 5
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
# An upgrade reads the Secret back instead of making new passwords.
secret_tpl=$(cat "$chart/templates/secret.yaml")
has "$secret_tpl" '(lookup "v1" "Secret" .Release.Namespace .Release.Name).data'
has "$secret_tpl" 'index $old $key | default (randAlphaNum 32 | b64enc)'

# The PostgreSQL port, in place of any other: the compose file's pg-router.
count "$all" "exec bintrail-console watch" 1
count "$all" "exec bintrail-console pg-router" 1
hasnot "$all" "bintrail-console router"
count "$all" "- {name: postgres, containerPort: 5433}" 1
count "$all" "- {name: postgres, port: 5433, targetPort: postgres}" 1
count "$all" "name: t-postgres" 1
hasnot "$all" "3309"
hasnot "$all" "BINTRAIL_CONSOLE_ROUTER_URL"
# The web interface reads the router's status where the router serves it: on
# the pod's own 127.0.0.1 (the compose file's port, on every interface there),
# so nothing else in the cluster reaches it.
status=$(sed -n 's/.*BINTRAIL_PG_ROUTER_STATUS_ADDR: \${PG_ROUTER_STATUS_ADDR-\(:[0-9]*\)}$/\1/p' "$compose")
[ -n "$status" ] || fail "no BINTRAIL_PG_ROUTER_STATUS_ADDR default read from $compose"
hasblock "$all" "- name: BINTRAIL_PG_ROUTER_STATUS_ADDR
              value: \"127.0.0.1$status\""
hasblock "$all" "- name: BINTRAIL_CONSOLE_PG_ROUTER_URL
              value: \"http://127.0.0.1$status\""
hasnot "$all" "containerPort: ${status#:}"
# The web interface is told this installation is for PostgreSQL: with no
# server yet nothing else says so, and it opened the MySQL form (#3870).
hasblock "$all" "- name: BINTRAIL_CONSOLE_FAMILY
              value: \"postgres\""
# Every fixed setting of the compose file's pg-router, with its value.
pgr=$(sed -n '/^  pg-router:/,/^  # ── /p' "$compose")
fixed=$(grep -E '^      [A-Z][A-Z0-9_]*: [^$]+$' <<<"$pgr" || true)
[ -n "$fixed" ] || fail "no fixed settings read from the pg-router of $compose"
while read -r k v; do
  hasblock "$all" "- name: ${k%:}
              value: \"$v\""
done <<<"$fixed"

# The Go memory limit: install.sh's share of the 16 GB machine, taken of each
# container's own limit, at least 512 MiB but never above that limit, and none
# without a limit; one set by hand wins. The scripts
# the chart renders are run here, with the limit Kubernetes would give.
script() { # script <exec line> [render]: the rendered script that ends with it
  awk -v end="$1" '
    /^            - \|$/ { s = ""; on = 1; next }
    on { line = $0; sub(/^              /, "", line); s = s line "\n" }
    on && index($0, end) { print s; exit }' <<<"${2:-$all}"
}
gomem() { # gomem <script> <limit bytes> [GOMEMLIMIT]: what the script sets
  local env=(); [ "$2" = - ] || env=(DBTRAIL_MEMORY_LIMIT="$2")
  [ $# -ge 3 ] && env+=(GOMEMLIMIT="$3")
  env -i PATH="$PATH" "${env[@]}" sh -c "${1//exec bintrail-console/: }" 2>&1 >/dev/null |
    sed -n 's/^Go memory limit (GOMEMLIMIT): //p'
}
is() { [ "$1" = "$2" ] || fail "$3: GOMEMLIMIT $1, want $2"; }
con=$(script "exec bintrail-console watch")
rtr=$(script "exec bintrail-console pg-router")
[ -n "$con" ] && [ -n "$rtr" ] || fail "the scripts of the console and the router were not found"
count "$all" "resourceFieldRef: {containerName: console, resource: limits.memory}" 1
count "$all" "resourceFieldRef: {containerName: router, resource: limits.memory}" 1
is "$(gomem "$con" 6400000000)" 3200000000 "console at its default 6400M (a fifth of 16 GB)"
is "$(gomem "$rtr" 4800000000)" 4000000000 "router at its default 4800M (a quarter of 16 GB)"
# docs/kubernetes.md's small example: under each limit, not above it.
is "$(gomem "$con" 2000000000)" 1000000000 "console at 2000M"
is "$(gomem "$rtr" 1200000000)" 1000000000 "router at 1200M"
is "$(gomem "$rtr" 600000000)" 536870912 "router at 600M (the 512 MiB floor)"
is "$(gomem "$rtr" 400000000)" 400000000 "router at 400M (the floor is not above the limit)"
is "$(gomem "$con" 536870912)" 536870912 "console at exactly 512 MiB"
is "$(gomem "$con" 6400000000 off)" off "console, GOMEMLIMIT=off set by hand"
is "$(gomem "$rtr" 4800000000 3GiB)" 3GiB "router, GOMEMLIMIT=3GiB set by hand"
is "$(gomem "$con" "")" none "console with no limit read"
is "$(gomem "$rtr" 4.8G)" none "router with a limit that is not a number"
# No memory limit: Kubernetes would pass the node's memory, so the chart asks
# for nothing, and the script, which then gets no limit, sets none.
# (A map given with --set or -f merges into the chart's: limits: {} keeps
# its memory. null is what takes it out.)
for set in "console.resources.limits=null,router.resources.limits=null" \
  "console.resources.limits.memory=null,router.resources.limits.memory=null,console.resources.limits.cpu=2"; do
  out=$(helm template t "$chart" --set "$set") || { fail "not rendered: $set"; continue; }
  hasnot "$out" "- name: DBTRAIL_MEMORY_LIMIT"
  hasnot "$out" "resourceFieldRef"
  is "$(gomem "$(script "exec bintrail-console watch" "$out")" -)" none "console with no limit ($set)"
  is "$(gomem "$(script "exec bintrail-console pg-router" "$out")" -)" none "router with no limit ($set)"
done
# One container with a limit and one without: only that one gets it.
out=$(helm template t "$chart" --set router.resources.limits=null)
count "$out" "resourceFieldRef: {containerName: console, resource: limits.memory}" 1
hasnot "$out" "resourceFieldRef: {containerName: router"
# The script goes on to start the program in every case above.
out=$(env -i PATH="$PATH" DBTRAIL_MEMORY_LIMIT=x sh -c "${rtr//exec bintrail-console pg-router/echo started}" 2>/dev/null)
[ "$out" = started ] || fail "the router's script stops before the program when the limit is not a number"
# A value set by hand reaches the container as GOMEMLIMIT.
out=$(helm template t "$chart" --set-string console.env.GOMEMLIMIT=off,router.env.GOMEMLIMIT=2GiB)
count "$out" "- name: GOMEMLIMIT" 2

# A value set by hand replaces the chart's own, once.
out=$(helm template t "$chart" --set-string router.env.BINTRAIL_PG_ROUTER_LISTEN=0.0.0.0:5434)
count "$out" "BINTRAIL_PG_ROUTER_LISTEN" 1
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
only_here=" BINTRAIL_INDEX_DSN BINTRAIL_CONSOLE_ALLOWED_HOSTS INDEX_PASSWORD DBTRAIL_MEMORY_LIMIT BINTRAIL_K8S_NAMESPACE BINTRAIL_K8S_PORT_HOST BINTRAIL_CONSOLE_MONITORING_TOKEN_FILE BINTRAIL_CONSOLE_HISTORY_TOKEN_FILE BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE "
for v in $(sed -n 's/^ *- name: \([A-Z][A-Z0-9_]*\)$/\1/p' <<<"$all" | sort -u); do
  grep -q "^      $v: " "$compose" || [[ "$only_here" == *" $v "* ]] || fail "$v is not in $compose"
done

# Wrong values are refused, saying which. One line: the words, then the args.
said=""
refused() {
  local words=$1 out
  shift
  if out=$(helm template "${release:-t}" "$chart" "$@" 2>&1); then
    fail "rendered: $*"
  else
    grep -qF -- "$words" <<<"$out" || fail "$* is refused without saying \"$words\": $out"
    said="$said$out"$'\n'
  fi
}
refused "replicas" --set console.replicas=2
refused "/server" --set server.replicas=2
refused "/server/nodeSelector/pool" --set server.nodeSelector.pool=1
refused "/podDisruptionBudget" --set podDisruptionBudget.minAvailable=1
refused "/state/size" --set state.size=lots
refused "/historyStore/size" --set historyStore.size=0Gi
refused "/historyStore/bufferPool" --set historyStore.bufferPool=4096
refused "/console/env/BINTRAIL_CONSOLE_SQL_MEMORY" --set console.env.BINTRAIL_CONSOLE_SQL_MEMORY=4
refused "/console/allowedHosts/0" --set 'console.allowedHosts={http://a}'
refused "/historyStore/resources" --set historyStore.resources.memory=1Gi
refused "historyStore.externalDsnSecret" --set console.env.BINTRAIL_INDEX_DSN=x
refused "port-password" --set router.env.BINTRAIL_CONSOLE_TOKEN=x
refused "router.resources.limits.memory" --set router.env.DBTRAIL_MEMORY_LIMIT=x
refused "console.resources.limits.memory" --set console.env.DBTRAIL_MEMORY_LIMIT=x
release=$(printf 'a%.0s' {1..41}) refused "40 characters"

# What a PostgreSQL user reads says PostgreSQL and "history store", and never
# the other database's name: helm show chart and values, the words after
# install, the refusals, and the names in the cluster. The history store's
# image, its variables and its paths are the one exception.
# helm template leaves NOTES.txt out, and helm install --dry-run asks for a
# cluster: the notes are rendered from a copy of the chart, as the text of a
# YAML block.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp -R "$chart" "$tmp/c"
{ echo '{{- define "notes" }}'; cat "$chart/templates/NOTES.txt"; echo '{{- end }}'; } >"$tmp/c/templates/_notes.tpl"
rm "$tmp/c/templates/NOTES.txt"
printf 'notes: |\n{{- include "notes" . | nindent 2 }}\n' >"$tmp/c/templates/notes.yaml"
notes=$(helm template t "$tmp/c" --show-only templates/notes.yaml) || fail "the notes do not render"
has "$notes" "rollout status statefulset/t"
# The port serves a database only once it may forward: the notes say so.
has "$notes" "exec t-0 -- dbtrail server forward-user <dbname> --capture-account"
has "$notes" "port=5433"
# A client pod on the Service, and the password question kubectl may hide (#3556).
has "$notes" "run psql --rm -it --image=postgres:17 -- psql \"host=t-postgres port=5433"
has "$notes" "do not press Enter: that sends"
count "$all" "name: BINTRAIL_K8S_NAMESPACE" 1
has "$all" "value: t-postgres"
# The guide is the chart's README, what helm show readme prints.
readme=$(helm show readme "$chart")
has "$readme" "# DBTrail for PostgreSQL on Kubernetes"
for f in Chart.yaml values.yaml values-small.yaml values-medium.yaml values-large.yaml values.schema.json README.md; do
  if grep -in mysql "$chart/$f" | grep -v '^[0-9]*:  image: mysql:[0-9.]*$'; then fail "$chart/$f names it (above)"; fi
done
if grep -i mysql <<<"$notes$said"; then fail "the notes or a refusal names it (above)"; fi
allowed='image: mysql:[0-9.]+$|MYSQL_ROOT_PASSWORD_FILE$|MYSQL_DATABASE$|\[mysqladmin, ping|mountPath: /var/lib/mysql,'
if grep -i mysql <<<"$all" | grep -vE "$allowed"; then fail "the render names it (above)"; fi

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

# The PostgreSQL port in pods of its own (port.replicas, #3585).
# doc <render> <kind> <name>: that one object of the render.
doc() { awk -v k="kind: $2" -v n="  name: $3" 'BEGIN { RS = "\n---\n" } index($0, k "\n") && index($0, "\n" n "\n")' <<<"$1"; }
nopw() { grep -v -e '-password: ' -e '^  monitoring-token: ' -e '^  history-token: ' -e '^  registration-token: ' <<<"$1"; }
# 0, the default, renders as before: the same as nothing set, the router in
# dbtrail-0 with its status on 127.0.0.1, and nothing of the router pods.
r0=$(helm template t "$chart" --set port.replicas=0)
[ "$(nopw "$r0")" = "$(nopw "$all")" ] || fail "port.replicas=0 does not render as the default"
for w in "kind: Deployment" "port-routers" "component: router" "/readyz" "preStop" "DRAIN_TIMEOUT" "podAffinity" "router-token" "port-tls" "TLS_CERT" "publishNotReadyAddresses: false"; do
  hasnot "$all" "$w"; hasnot "$ext" "$w"; hasnot "$pdb" "$w"
done
# A certificate of yours with 0: in the router in dbtrail-0, and nothing else.
t0=$(helm template t "$chart" --set port.tlsSecret=mycert)
sts=$(doc "$t0" StatefulSet t)
count "$sts" "secretName: mycert" 1
count "$sts" "- {name: port-tls, mountPath: /run/port-tls, readOnly: true}" 1
hasblock "$sts" "- name: BINTRAIL_PG_ROUTER_TLS_CERT
              value: \"/run/port-tls/tls.crt\""
hasblock "$sts" "- name: BINTRAIL_PG_ROUTER_TLS_KEY
              value: \"/run/port-tls/tls.key\""
count "$t0" "kind: Secret" 1
hasnot "$t0" "kind: Deployment"
# 1: one router pod, the router out of dbtrail-0, its status on the pod
# network with a token, the port's Service on the ready router pods.
r1=$(helm template t "$chart" --set port.replicas=1)
sts=$(doc "$r1" StatefulSet t)
dep=$(doc "$r1" Deployment t-router)
[ -n "$sts" ] && [ -n "$dep" ] || fail "port.replicas=1: no dbtrail-0 or no router Deployment"
count "$dep" "replicas: 1" 1
count "$r1" "exec bintrail-console pg-router" 1
count "$dep" "exec bintrail-console pg-router" 1
if grep -qx ' *- name: router' <<<"$sts"; then fail "port.replicas=1: the router container is still in dbtrail-0"; fi
hasnot "$sts" "/readyz"
hasnot "$r1" "kind: PodDisruptionBudget"
count "$dep" "rollingUpdate: {maxSurge: 1, maxUnavailable: 0}" 1
count "$dep" "httpGet: {path: /readyz, port: status}" 1
count "$dep" "- {name: status, containerPort: 9092}" 1
count "$dep" 'exec: {command: ["/bin/sh", "-c", "sleep 10"]}' 1
count "$dep" "terminationGracePeriodSeconds: 60" 1
hasblock "$dep" "- name: BINTRAIL_PG_ROUTER_DRAIN_TIMEOUT
              value: \"30s\""
hasblock "$dep" "- name: BINTRAIL_PG_ROUTER_STATUS_ADDR
              value: \":9092\""
count "$dep" "- {name: state, mountPath: /var/lib/bintrail, readOnly: true}" 1
count "$dep" "runAsNonRoot: true" 1
count "$dep" 'drop: ["ALL"]' 1
count "$dep" "resourceFieldRef: {containerName: router, resource: limits.memory}" 1
# (Without the wait for the status token, checked below: here it would wait
# for a file this machine does not have.)
is "$(gomem "$(script "exec bintrail-console pg-router" "$dep" | grep -v router-status-token)" 4800000000)" 4000000000 "a router pod at its default 4800M"
hasblock "$sts" "- name: BINTRAIL_CONSOLE_PG_ROUTER_URL
              value: \"dns+http://t-port-routers:9092\""
port_svc=$(doc "$r1" Service t-postgres)
has "$port_svc" "app.kubernetes.io/component: router"
has "$port_svc" "publishNotReadyAddresses: false"
heads=$(doc "$r1" Service t-port-routers)
has "$heads" "clusterIP: None"
has "$heads" "publishNotReadyAddresses: true"
has "$heads" "- {name: status, port: 9092, targetPort: status}"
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
# The status token (with replicas): a file on the state volume that
# dbtrail-0's status-token step makes once, read by the router pods and the web
# interface (no Secret: one made by the chart would change at every render of
# helm template or Argo CD). Checked container by container.
tok=/var/lib/bintrail/router-status-token
ctr() { awk -v n="$2" '$0 == "        - name: " n { on = 1; print; next } on && /^        - name: / { exit } on && /^      [a-zA-Z]/ { exit } on' <<<"$1"; }
c=$(ctr "$dep" router)
grep -A1 'name: BINTRAIL_PG_ROUTER_STATUS_TOKEN_FILE$' <<<"$c" | grep -qF -- "value: \"$tok\"" || fail "the router pods do not read the token file"
grep -qF -- "[ -s $tok ] || {" <<<"$c" || fail "the router pods do not wait for their token"
grep -qF -- "- {name: state, mountPath: /var/lib/bintrail, readOnly: true}" <<<"$c" || fail "the router pods do not mount the state volume read-only"
c=$(ctr "$sts" console)
grep -A1 'name: BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE$' <<<"$c" | grep -qF -- "value: \"$tok\"" || fail "the web interface sends no token"
grep -qF -- "- {name: state, mountPath: /var/lib/bintrail}" <<<"$c" || fail "the web interface does not mount the state volume"
c=$(ctr "$sts" status-token)
grep -qF -- "f=$tok" <<<"$c" || fail "no status-token step in dbtrail-0, or it writes elsewhere"
grep -qF -- "- {name: state, mountPath: /var/lib/bintrail}" <<<"$c" || fail "the status-token step does not mount the state volume"
hasnot "$all" "status-token"
hasnot "$all" "$tok"
hasnot "$r1" "router-token"
hasnot "$r1" "router_status_token"
if grep -qE 'secretName: t$|index-password' <<<"$dep"; then fail "a router pod mounts the Secret with the index password"; fi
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
# The certificate: the chart's own, one for every router pod, for the port's
# Service names, its key the certificate's.
csec=$(doc "$r1" Secret t-port-tls)
has "$csec" "type: kubernetes.io/tls"
has "$csec" "helm.sh/resource-policy: keep"
count "$dep" "secretName: t-port-tls" 1
hasblock "$dep" "- name: BINTRAIL_PG_ROUTER_TLS_CERT
              value: \"/run/port-tls/tls.crt\""
crt=$(sed -n 's/^  tls.crt: //p' <<<"$csec" | base64 -d)
key=$(sed -n 's/^  tls.key: //p' <<<"$csec" | base64 -d)
sans=$(openssl x509 -noout -ext subjectAltName <<<"$crt" 2>/dev/null) || fail "the chart's certificate cannot be read"
for n in t-postgres t-postgres.default t-postgres.default.svc t-postgres.default.svc.cluster.local; do has "$sans" "DNS:$n"; done
[ "$(openssl x509 -noout -pubkey <<<"$crt" 2>/dev/null)" = "$(openssl pkey -pubout <<<"$key" 2>/dev/null)" ] || fail "the chart's key is not its certificate's"
[ "$(openssl x509 -noout -checkend $((3600 * 24 * 3000)) <<<"$crt" >/dev/null 2>&1; echo $?)" = 0 ] || fail "the chart's certificate expires within 3000 days"
# Each key at the path its variable names, in the router pods and in dbtrail-0
# (a certificate of yours with 0).
for d in "$dep" "$(doc "$t0" StatefulSet t)"; do
  count "$d" "- {key: tls.crt, path: tls.crt}" 1
  count "$d" "- {key: tls.key, path: tls.key}" 1
  hasblock "$d" "- name: BINTRAIL_PG_ROUTER_TLS_KEY
              value: \"/run/port-tls/tls.key\""
done
# An upgrade reads it back instead of making new ones (helm template never
# reaches a cluster: the template's text is what can be checked).
ptpl=$(cat "$chart/templates/port-secrets.yaml")
count "$ptpl" '(lookup "v1" "Secret" .Release.Namespace $name).data | default dict' 1
has "$ptpl" 'if and (index $old "tls.crt") (index $old "tls.key")'
# The token travels in clear text: only dbtrail-0 reaches the status port,
# every pod the PostgreSQL port; off with port.networkPolicy false, none with 0.
np=$(doc "$r1" NetworkPolicy t-port-routers)
[ -n "$np" ] || fail "port.replicas=1: no NetworkPolicy over the router pods"
has "$np" "policyTypes: [Ingress]"
has "$np" "- {port: postgres, protocol: TCP}"
has "$np" "- {port: status, protocol: TCP}"
count "$np" "app.kubernetes.io/component: router" 1
count "$np" "app.kubernetes.io/component: server" 1
count "$np" "from:" 1
for w in namespaceSelector ipBlock namespaces:; do hasnot "$np" "$w"; done
[ "$(awk '/- ports:/{p=1} /- from:/{p=0} p' <<<"$np" | grep -c 'port: status')" = 0 ] || fail "the open rule lets the status port through"
hasnot "$(helm template t "$chart" --set port.replicas=1,port.networkPolicy=false)" "kind: NetworkPolicy"
hasnot "$all" "kind: NetworkPolicy"
refused "/port/networkPolicy" --set-string port.networkPolicy=no
# Yours instead: none of the chart's made.
r=$(helm template t "$chart" --set port.replicas=1,port.tlsSecret=mycert)
count "$r" "kind: Secret" 1
count "$(doc "$r" Deployment t-router)" "secretName: mycert" 1
hasnot "$(helm template t "$chart" --set port.replicas=1,existingSecret=mine,port.tlsSecret=mycert)" "kind: Secret"
refused "/port" --set port.statusTokenSecret=x
# 2 and 3: one at a time and none extra. No budget over the router pods (a
# drain moves them all with dbtrail-0; one kept would wait forever, EKS
# #3640); the other budget leaves them out.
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
d=$(doc "$(helm template t "$chart" --set port.replicas=1,port.drainTimeoutSeconds=120)" Deployment t-router)
has "$d" "terminationGracePeriodSeconds: 150"
has "$d" 'value: "120s"'
r=$(helm template t "$chart" --set port.replicas=2,server.nodeSelector.pool=a \
  --set 'server.tolerations[0].key=k,server.tolerations[0].operator=Exists')
has "$(doc "$r" Deployment t-router)" "pool: a"
has "$(doc "$r" Deployment t-router)" "key: k"
# Every environment variable of the router pods is one of the compose file's,
# or on this list; and the render names no other database.
r=$(helm template t "$chart" --set port.replicas=2)
for v in $(sed -n 's/^ *- name: \([A-Z][A-Z0-9_]*\)$/\1/p' <<<"$r" | sort -u); do
  grep -q "^      $v: " "$compose" || [[ "$only_here BINTRAIL_PG_ROUTER_DRAIN_TIMEOUT " == *" $v "* ]] || fail "$v is not in $compose"
done
if grep -i mysql <<<"$r" | grep -vE "$allowed"; then fail "the render with port.replicas names it (above)"; fi
helm lint --strict "$chart" --set port.replicas=2 >/dev/null || fail "port.replicas=2 does not lint"
said=""
refused "/port/replicas" --set port.replicas=-1
refused "/port/replicas" --set port.replicas=1.5
refused "/port/replicas" --set-string port.replicas=2
refused "/port/drainTimeoutSeconds" --set port.drainTimeoutSeconds=-1
refused "/port" --set port.other=x
refused "port.drainTimeoutSeconds" --set port.replicas=1,router.env.BINTRAIL_PG_ROUTER_DRAIN_TIMEOUT=1m
refused "BINTRAIL_PG_ROUTER_STATUS_ADDR is not set here" --set port.replicas=1,router.env.BINTRAIL_PG_ROUTER_STATUS_ADDR=127.0.0.1:9092
refused "BINTRAIL_PG_ROUTER_STATUS_TOKEN is not set here" --set port.replicas=1,router.env.BINTRAIL_PG_ROUTER_STATUS_TOKEN=x
refused "BINTRAIL_PG_ROUTER_STATUS_TOKEN_FILE is not set here" --set port.replicas=1,router.env.BINTRAIL_PG_ROUTER_STATUS_TOKEN_FILE=/x
refused "BINTRAIL_CONSOLE_PG_ROUTER_TOKEN is not set here" --set port.replicas=1,console.env.BINTRAIL_CONSOLE_PG_ROUTER_TOKEN=x
refused "BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE is not set here" --set port.replicas=1,console.env.BINTRAIL_CONSOLE_PG_ROUTER_TOKEN_FILE=/x
helm template t "$chart" --set router.env.BINTRAIL_PG_ROUTER_STATUS_ADDR=127.0.0.1:9093,router.env.BINTRAIL_PG_ROUTER_DRAIN_TIMEOUT=1m >/dev/null || fail "with port.replicas 0 the router's own settings are refused"
if grep -i mysql <<<"$said"; then fail "a refusal names it (above)"; fi
notes2=$(helm template t "$tmp/c" --set port.replicas=2 --show-only templates/notes.yaml) || fail "the notes do not render with port.replicas"
has "$notes2" "rollout status deployment/t-router"
if grep -i mysql <<<"$notes2"; then fail "the notes with port.replicas name it (above)"; fi

# The release stops unless both charts name its tag: release.yaml runs
# check-version.sh once for each.
rel=$(grep -v '^[[:space:]]*#' ../../.github/workflows/release.yaml)
count "$rel" 'bash deploy/helm/check-version.sh "$TAG"' 2
count "$(grep -v 'CHART=' <<<"$rel")" 'bash deploy/helm/check-version.sh "$TAG"' 1
count "$rel" 'CHART=deploy/helm/dbtrail-postgres/Chart.yaml bash deploy/helm/check-version.sh "$TAG"' 1

# The chart is the newest release, as the other chart.
CHART="$PWD/$chart/Chart.yaml" bash check-version.sh || fail "$chart/Chart.yaml is not the newest release of docs/CHANGELOG.md"

# DuckDB's spatial extension is for the other chart only (#3714).
for r in "$all" "$ext" "$(helm template t "$chart" --set port.replicas=2)"; do
  for w in spatial dbtrail-duckdb extensions.duckdb.org; do hasnot "$r" "$w"; done
done
refused "duckdbSpatial" --set duckdbSpatial.download=true

[ "$bad" = 0 ] && echo "chart OK"
exit "$bad"
