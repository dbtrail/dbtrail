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
only_here=" BINTRAIL_INDEX_DSN BINTRAIL_CONSOLE_ALLOWED_HOSTS INDEX_PASSWORD BINTRAIL_K8S_NAMESPACE BINTRAIL_K8S_PORT_HOST "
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
has "$notes" "type it even"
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

# The chart is the newest release (the release commit sets it), and the check
# itself does what it says.
bash check-version.sh || fail "Chart.yaml is not the newest release of docs/CHANGELOG.md"
bash check-version_test.sh >/dev/null || fail "check-version_test.sh failed: run it to see which case"

[ "$bad" = 0 ] && echo "chart OK"
exit "$bad"
