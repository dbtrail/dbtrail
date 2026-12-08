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
# Nothing runs as root: two pods, four containers (web-login, console, router,
# history store) in $all; one pod and three containers in $ext.
count "$all" "runAsNonRoot: true" 2
count "$ext" "runAsNonRoot: true" 1
count "$all" "runAsUser: 999" 2
count "$ext" "runAsUser: 999" 1
count "$all" 'drop: ["ALL"]' 4
count "$ext" 'drop: ["ALL"]' 3
count "$all" "allowPrivilegeEscalation: false" 4
count "$ext" "allowPrivilegeEscalation: false" 3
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
only_here=" BINTRAIL_INDEX_DSN BINTRAIL_CONSOLE_ALLOWED_HOSTS INDEX_PASSWORD DBTRAIL_MEMORY_LIMIT BINTRAIL_K8S_NAMESPACE BINTRAIL_K8S_PORT_HOST "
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
has "$notes" "type it even when"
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

# The release stops unless both charts name its tag: release.yaml runs
# check-version.sh once for each.
rel=$(grep -v '^[[:space:]]*#' ../../.github/workflows/release.yaml)
count "$rel" 'bash deploy/helm/check-version.sh "$TAG"' 2
count "$(grep -v 'CHART=' <<<"$rel")" 'bash deploy/helm/check-version.sh "$TAG"' 1
count "$rel" 'CHART=deploy/helm/dbtrail-postgres/Chart.yaml bash deploy/helm/check-version.sh "$TAG"' 1

# The chart is the newest release, as the other chart.
CHART="$PWD/$chart/Chart.yaml" bash check-version.sh || fail "$chart/Chart.yaml is not the newest release of docs/CHANGELOG.md"

[ "$bad" = 0 ] && echo "chart OK"
exit "$bad"
