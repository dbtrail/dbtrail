#!/usr/bin/env bash
# Lints and renders the plugin's chart, and checks what must and must not
# render. Needs helm. Run from anywhere; exits 1 and says what it found.
set -euo pipefail
cd "$(dirname "$0")"
chart=plugin-dbtrail
bad=0
fail() { echo "FAIL: $*" >&2; bad=1; }

has() { grep -qF -- "$2" <<<"$1" || fail "not rendered: $2"; }
hasnot() { if grep -qF -- "$2" <<<"$1"; then fail "rendered and must not be: $2"; fi; }
count() { local n; n=$(grep -cF -- "$2" <<<"$1") || true; [ "$n" = "$3" ] || fail "\"$2\" rendered $n times, not $3"; }
# refused <words> <helm args...>: the render fails and says words.
refused() {
  local want=$1 out; shift
  if out=$(helm template t "$chart" "$@" 2>&1); then
    fail "rendered with $*"
  elif ! grep -qF -- "$want" <<<"$out"; then
    fail "refused $* without saying \"$want\": $out"
  fi
}

helm version --short
url=(--set dbtrail.url=http://dbtrail.dbtrail.svc.cluster.local:8090 --set dbtrail.family=mysql)
helm lint --strict "$chart" "${url[@]}"
helm lint --strict "$chart" "${url[@]}" --set dbtrail.historyTokenSecret.name=dbtrail-history
helm lint --strict "$chart" "${url[@]}" --set dbtrail.registrationTokenSecret.name=dbtrail-registration

plain=$(helm template t "$chart")
all=$(helm template t "$chart" "${url[@]}")
own=$(helm template t "$chart" "${url[@]}" --set dbtrail.tokenSecret.name=mine --set dbtrail.tokenSecret.key=tok)

# The monitoring token, from the plugin's own Secret, and never a password.
token='            - name: DBTRAIL_TOKEN
              valueFrom:
                secretKeyRef:
                  name: dbtrail-monitoring
                  key: monitoring-token'
# The whole block, as one string: grep -F with a multi-line needle would
# match any one of its lines (valueFrom: is in POD_NAMESPACE too).
hasblock() { [[ "$1" == *"$2"* ]] || fail "not rendered as one block: $2"; }
hasblock "$all" "$token"
own_token=${token//dbtrail-monitoring/mine}
own_token=${own_token//key: monitoring-token/key: tok}
hasblock "$own" "$own_token"
# The checker itself: a block that differs in one line is not found.
if [[ "$own" == *"$token"* ]]; then fail "tokenSecret.name=mine still renders dbtrail-monitoring"; fi
count "$all" "DBTRAIL_TOKEN" 1
# Without dbtrail.url there is no DBTrail to read: no token either.
hasnot "$plain" "DBTRAIL_TOKEN"
for r in "$plain" "$all" "$own"; do
  for w in DBTRAIL_PASSWORD DBTRAIL_USER web-password DBTRAIL_LOGINS DBTRAIL_MYSQL_USER_HOST openeverest-logins; do
    hasnot "$r" "$w"
  done
  # No Kubernetes credentials and no access to Kubernetes.
  count "$r" "automountServiceAccountToken: false" 1
  hasnot "$r" "automountServiceAccountToken: true"
  hasnot "$r" "serviceAccountName"
  for k in ServiceAccount Role RoleBinding ClusterRole ClusterRoleBinding Secret; do
    if grep -qx "kind: $k" <<<"$r"; then fail "renders a $k"; fi
  done
  count "$r" "replicas: 1" 1
  # Above the backend's shutdownGrace (110s; TestShutdownGraceFits reads it).
  count "$r" "terminationGracePeriodSeconds: 120" 1
done

# The history token: off by default, from its own Secret when named.
for r in "$plain" "$all" "$own"; do hasnot "$r" "DBTRAIL_HISTORY_TOKEN"; done
hist=$(helm template t "$chart" "${url[@]}" --set dbtrail.historyTokenSecret.name=dbtrail-history)
hist_block='            - name: DBTRAIL_HISTORY_TOKEN
              valueFrom:
                secretKeyRef:
                  name: dbtrail-history
                  key: history-token'
hasblock "$hist" "$hist_block"
hasblock "$hist" "$token"
count "$hist" "DBTRAIL_HISTORY_TOKEN" 1
count "$hist" "DBTRAIL_TOKEN" 1
hasnot "$hist" "optional"
# The same Secret as the monitoring token, with its own key, is fine.
same=$(helm template t "$chart" "${url[@]}" --set dbtrail.historyTokenSecret.name=dbtrail-monitoring)
hasblock "$same" "${hist_block//dbtrail-history/dbtrail-monitoring}"
for k in ServiceAccount Role RoleBinding ClusterRole ClusterRoleBinding Secret; do
  if grep -qx "kind: $k" <<<"$hist"; then fail "with a history token, renders a $k"; fi
done
refused "dbtrail.historyTokenSecret needs dbtrail.url" --set dbtrail.historyTokenSecret.name=dbtrail-history
refused "names the monitoring token's key" "${url[@]}" --set dbtrail.historyTokenSecret.name=dbtrail-monitoring --set dbtrail.historyTokenSecret.key=monitoring-token
# A release upgraded with --reuse-values from a chart without the value has
# none: it renders, with no history token, and naming just the Secret then
# uses the default key.
old=$(helm template t "$chart" "${url[@]}" --set dbtrail.historyTokenSecret=null) || fail "no historyTokenSecret value does not render"
hasnot "$old" "DBTRAIL_HISTORY_TOKEN"
hasblock "$old" "$token"
nokey=$(mktemp)
printf "dbtrail:\n  historyTokenSecret:\n    key: null\n" > "$nokey"
old_named=$(helm template t "$chart" "${url[@]}" -f "$nokey" --set dbtrail.historyTokenSecret.name=dbtrail-history) || fail "a name alone does not render"
rm -f "$nokey"
hasblock "$old_named" "$hist_block"
empty_key=$(helm template t "$chart" "${url[@]}" --set dbtrail.historyTokenSecret.name=dbtrail-history --set dbtrail.historyTokenSecret.key=) || fail "an empty key does not render"
hasblock "$empty_key" "$hist_block"

# The registration token: off by default, from its own Secret when named.
for r in "$plain" "$all" "$own" "$hist"; do hasnot "$r" "DBTRAIL_REGISTRATION_TOKEN"; done
reg=$(helm template t "$chart" "${url[@]}" --set dbtrail.registrationTokenSecret.name=dbtrail-registration)
reg_block='            - name: DBTRAIL_REGISTRATION_TOKEN
              valueFrom:
                secretKeyRef:
                  name: dbtrail-registration
                  key: registration-token'
hasblock "$reg" "$reg_block"
hasblock "$reg" "$token"
hasnot "$reg" "DBTRAIL_HISTORY_TOKEN"
count "$reg" "DBTRAIL_REGISTRATION_TOKEN" 1
hasnot "$reg" "optional"
# The three tokens as three keys of one Secret.
three=$(helm template t "$chart" "${url[@]}" --set dbtrail.historyTokenSecret.name=dbtrail-monitoring --set dbtrail.registrationTokenSecret.name=dbtrail-monitoring)
hasblock "$three" "$token"
hasblock "$three" "${hist_block//dbtrail-history/dbtrail-monitoring}"
hasblock "$three" "${reg_block//dbtrail-registration/dbtrail-monitoring}"
for k in ServiceAccount Role RoleBinding ClusterRole ClusterRoleBinding Secret; do
  if grep -qx "kind: $k" <<<"$reg"; then fail "with a registration token, renders a $k"; fi
done
refused "dbtrail.registrationTokenSecret needs dbtrail.url" --set dbtrail.registrationTokenSecret.name=dbtrail-registration

# What OpenEverest reads since 2.0.0-alpha.2
# (spec.access.delegated.permissions): two reads, and update, which the
# plugin only asks about, only with a registration token.
delegated() { awk '/^      permissions:/{p=1; next} p && /^  [^ ]/{p=0} p && /verb:/{print $NF}' <<<"$1" | tr '\n' ' '; }
for r in "$plain" "$all" "$own" "$hist"; do
  [ "$(delegated "$r")" = "read read-connection " ] || fail "without a registration token, the Plugin declares to OpenEverest: $(delegated "$r")"
done
[ "$(delegated "$reg")" = "read read-connection update " ] || fail "with a registration token, the Plugin declares to OpenEverest: $(delegated "$reg")"
[ "$(delegated "$three")" = "read read-connection update " ] || fail "with the three tokens, the Plugin declares to OpenEverest: $(delegated "$three")"

# The Plugin object is written in the version the cluster serves. OpenEverest
# 2.0.0 serves v1 only, and so does a render without a cluster: v1 has state,
# the OpenEverest versions it runs on and the contract stamp, and neither
# enabled nor the permissions list of 2.0.0-alpha.1.
for r in "$plain" "$all" "$own" "$hist" "$reg" "$three"; do
  count "$r" "apiVersion: extensions.openeverest.io/v1" 1
  hasnot "$r" "v1alpha1"
  has "$r" "  state: Enabled"
  has "$r" '  compatibleHostVersions: ">=2.0.0 <3.0.0"'
  has "$r" '    openeverest.io/contract-version: "2.0.0"'
  if grep -q '^  enabled:' <<<"$r"; then fail "the v1 Plugin has enabled"; fi
  if grep -q '^  permissions:' <<<"$r"; then fail "the v1 Plugin has the permissions list of 2.0.0-alpha.1"; fi
done
has "$(helm template t "$chart" --set plugin.enabled=false)" "  state: Disabled"
# 2.0.0-alpha.1 and 2.0.0-alpha.2 serve v1alpha1 only: there the object keeps
# the form they read, with the read-only list 2.0.0-alpha.1 takes.
av=(--api-versions extensions.openeverest.io/v1alpha1)
alpha=$(helm template t "$chart" "${url[@]}" "${av[@]}")
alpha_reg=$(helm template t "$chart" "${url[@]}" "${av[@]}" --set dbtrail.registrationTokenSecret.name=dbtrail-registration)
for r in "$alpha" "$alpha_reg"; do
  count "$r" "apiVersion: extensions.openeverest.io/v1alpha1" 1
  has "$r" "  enabled: true"
  hasnot "$r" "  state:"
  hasnot "$r" "compatibleHostVersions"
  hasnot "$r" "contract-version"
  verbs=$(awk '/^  permissions:/{p=1; next} p && /^  [^ ]/{p=0} p && /verb:/{print $NF}' <<<"$r" | sort -u | tr '\n' ' ')
  [ "$verbs" = "read read-connection " ] || fail "on an alpha, the Plugin's permissions are not read-only: $verbs"
done
[ "$(delegated "$alpha")" = "read read-connection " ] || fail "on an alpha without a registration token, the Plugin declares: $(delegated "$alpha")"
[ "$(delegated "$alpha_reg")" = "read read-connection update " ] || fail "on an alpha with a registration token, the Plugin declares: $(delegated "$alpha_reg")"
# A cluster that serves both gets v1.
has "$(helm template t "$chart" "${av[@]}" --api-versions extensions.openeverest.io/v1)" "apiVersion: extensions.openeverest.io/v1"
hasnot "$(helm template t "$chart" "${av[@]}" --api-versions extensions.openeverest.io/v1)" "v1alpha1"
refused "names the monitoring token's key" "${url[@]}" --set dbtrail.registrationTokenSecret.name=dbtrail-monitoring --set dbtrail.registrationTokenSecret.key=monitoring-token
refused "names the history token's key" "${url[@]}" --set dbtrail.historyTokenSecret.name=h --set dbtrail.registrationTokenSecret.name=h --set dbtrail.registrationTokenSecret.key=history-token
# From a chart without the value (--reuse-values), and a name with no key.
old=$(helm template t "$chart" "${url[@]}" --set dbtrail.registrationTokenSecret=null) || fail "no registrationTokenSecret value does not render"
hasnot "$old" "DBTRAIL_REGISTRATION_TOKEN"
empty_key=$(helm template t "$chart" "${url[@]}" --set dbtrail.registrationTokenSecret.name=dbtrail-registration --set dbtrail.registrationTokenSecret.key=) || fail "an empty registration key does not render"
hasblock "$empty_key" "$reg_block"

# Where OpenEverest is: nothing by default, so the plugin uses the Service of
# its own namespace; the hub installs it into the namespace OpenEverest runs
# in, and the chart names no namespace anywhere.
for r in "$plain" "$all"; do
  hasnot "$r" "OPENEVEREST_URL"
  hasnot "$r" "OPENEVEREST_NAMESPACE"
  hasnot "$r" "EVEREST_API_URL"
  hasnot "$r" "everest-system"
done
has "$plain" "            - name: POD_NAMESPACE"
where=$(helm template t "$chart" --set openeverest.url=https://oe.example.com --set openeverest.namespace=oe)
has "$where" '            - {name: OPENEVEREST_URL, value: "https://oe.example.com"}'
has "$where" '            - {name: OPENEVEREST_NAMESPACE, value: "oe"}'
has "$(helm template t "$chart" --set everestAPIURL=http://everest.x.svc:8080)" '            - {name: EVEREST_API_URL, value: "http://everest.x.svc:8080"}'
# From a chart without the value (--reuse-values).
helm template t "$chart" --set openeverest=null >/dev/null || fail "no openeverest value does not render"
[ "$(helm template t "$chart" -n somewhere-else | grep -c 'namespace: somewhere-else')" -ge 1 ] || fail "the Plugin's backend does not point at the release's namespace"

# Values that are gone refuse to render, and say where to look.
refused "dbtrail.passwordSecret and dbtrail.user are gone" "${url[@]}" --set dbtrail.user=admin
refused "dbtrail.passwordSecret and dbtrail.user are gone" "${url[@]}" --set dbtrail.passwordSecret.name=dbtrail-web
refused "dbtrail.logins is gone" "${url[@]}" --set dbtrail.logins.enabled=true
refused "dbtrail.logins is gone" "${url[@]}" --set dbtrail.logins.enabled=false
refused "dbtrail.logins is gone" --set dbtrail.logins.mysqlUserHost=%
refused "dbtrail.family must be mysql or postgres" --set dbtrail.url=http://dbtrail.dbtrail.svc:8090

[ "$bad" = 0 ] && echo "chart OK"
exit "$bad"
