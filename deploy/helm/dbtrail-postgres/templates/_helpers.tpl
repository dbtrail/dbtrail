{{- define "dbtrail.selector" -}}
app.kubernetes.io/name: dbtrail-postgres
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "dbtrail.labels" -}}
{{ include "dbtrail.selector" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{- define "dbtrail.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}

{{- define "dbtrail.secret" -}}
{{ .Values.existingSecret | default .Release.Name }}
{{- end }}

{{/* A map of name: value as a container's env. */}}
{{- define "dbtrail.env" -}}
{{- range $name, $value := . }}
- name: {{ $name }}
  value: {{ $value | quote }}
{{- end }}
{{- end }}

{{/* The Go memory limit, as install.sh writes it for the compose file: a
share of the memory, at least 512 MiB. There each service gets a share of the
machine (a fifth, a quarter); here the same share of the 16 GB machine is
taken of the container's own limit, so a smaller limit gets a smaller one, and
never more than the limit itself. DBTRAIL_MEMORY_LIMIT is that limit in bytes,
from Kubernetes, and only for a container that has one: without it Kubernetes
would give the node's memory, and none is set, as with no limit in the
compose file. A GOMEMLIMIT the user sets wins ("off" is none). */}}
{{- define "dbtrail.goMemLimit" -}}
if [ -z "${GOMEMLIMIT:-}" ]; then
  case "${DBTRAIL_MEMORY_LIMIT:-}" in
    ''|*[!0-9]*) ;;
    *)
      m=$((DBTRAIL_MEMORY_LIMIT / {{ .den }} * {{ .num }}))
      floor=536870912
      [ "$floor" -gt "$DBTRAIL_MEMORY_LIMIT" ] && floor=$DBTRAIL_MEMORY_LIMIT
      [ "$m" -lt "$floor" ] && m=$floor
      export GOMEMLIMIT=$m ;;
  esac
fi
echo "Go memory limit (GOMEMLIMIT): ${GOMEMLIMIT:-none}" >&2
{{- end }}

{{/* The container's memory limit in bytes, for dbtrail.goMemLimit, when it
has one: (dict "name" <container> "resources" <its resources>). */}}
{{- define "dbtrail.memoryLimitEnv" -}}
{{- if dig "limits" "memory" "" (.resources | default dict) }}
- name: DBTRAIL_MEMORY_LIMIT
  valueFrom:
    resourceFieldRef: {containerName: {{ .name }}, resource: limits.memory}
{{- end }}
{{- end }}

{{/* What both containers may do: nothing as root. 999 is the image's user. */}}
{{- define "dbtrail.containerSecurity" -}}
allowPrivilegeEscalation: false
capabilities:
  drop: ["ALL"]
{{- end }}

{{- define "dbtrail.podSecurity" -}}
runAsNonRoot: true
runAsUser: 999
runAsGroup: 999
fsGroup: 999
fsGroupChangePolicy: OnRootMismatch
seccompProfile:
  type: RuntimeDefault
{{- end }}

{{/* The router container (the PostgreSQL port): in dbtrail-0, or with "pod"
in each router pod (port.replicas), where it also serves its status on the
pod network and gets its readiness and its wait before the stop.
(dict "root" $ "env" <its settings> ["pod" true]) */}}
{{- define "dbtrail.routerContainer" -}}
{{- $root := .root -}}
- name: router
  image: {{ include "dbtrail.image" $root }}
  {{- if include "dbtrail.portTLSSecret" $root }}
  # The port's certificate is the Secret's (port.tlsSecret, or the chart's
  # own with port.replicas), the same in every router.
  {{- else }}
  # It makes its own certificate when it starts: nothing to wait for.
  {{- end }}
  command: ["/bin/sh", "-c"]
  args:
    - |
      {{- if .pod }}
      # Its status token, which dbtrail-0's status-token step makes (up to 5
      # minutes): without it, it stops and Kubernetes starts it again.
      n=0
      while [ ! -s {{ include "dbtrail.statusTokenFile" . }} ] && [ $n -lt 300 ]; do sleep 1; n=$((n+1)); done
      [ -s {{ include "dbtrail.statusTokenFile" . }} ] || { echo "The router's status token {{ include "dbtrail.statusTokenFile" . }} is not there yet: dbtrail-0 makes it when it starts." >&2; exit 1; }
      {{- end }}
      {{- include "dbtrail.goMemLimit" (dict "num" 5 "den" 6) | nindent 6 }}
      exec bintrail-console pg-router
  env:
    # One more password of the PostgreSQL port, beside the one DBTrail
    # makes. Only here: in the console it would be an API token.
    - name: BINTRAIL_CONSOLE_TOKEN
      valueFrom:
        secretKeyRef: {name: {{ include "dbtrail.secret" $root }}, key: port-password}
    {{- include "dbtrail.memoryLimitEnv" (dict "name" "router" "resources" $root.Values.router.resources) | nindent 4 }}
    {{- include "dbtrail.env" (merge (deepCopy ($root.Values.router.env | default dict)) .env) | nindent 4 }}
  {{- with $root.Values.router.envFromSecret }}
  envFrom:
    - secretRef: {name: {{ . }}}
  {{- end }}
  ports:
    - {name: postgres, containerPort: 5433}
    {{- if .pod }}
    - {name: status, containerPort: 9092}
    {{- end }}
  {{- if .pod }}
  {{- include "dbtrail.routerPodProbes" "status" | nindent 2 }}
  {{- end }}
  securityContext:
    {{- include "dbtrail.containerSecurity" $root | nindent 4 }}
  resources:
    {{- toYaml $root.Values.router.resources | nindent 4 }}
  volumeMounts:
    - {name: state, mountPath: /var/lib/bintrail, readOnly: true}
    {{- if include "dbtrail.portTLSSecret" $root }}
    - {name: port-tls, mountPath: /run/port-tls, readOnly: true}
    {{- end }}
{{- end }}

{{/* A router pod's readiness and its wait before the stop, on the named port
that serves /readyz. Never in dbtrail-0: a pod is ready only when all its
containers are, and a router not ready there would take the web interface
out of its Service too. */}}
{{- define "dbtrail.routerPodProbes" -}}
# Sent clients only while /readyz says so: the port is open, its settings
# were read, and a copy can be read here.
readinessProbe:
  httpGet: {path: /readyz, port: {{ . }}}
  periodSeconds: 5
  timeoutSeconds: 3
  failureThreshold: 2
lifecycle:
  # A pod being stopped leaves the port's Service at once; these 10 s keep
  # the port open while every node learns it. Then the stop signal: the
  # router takes no new connections and lets running statements finish
  # (port.drainTimeoutSeconds).
  preStop:
    exec: {command: ["/bin/sh", "-c", "sleep 10"]}
{{- end }}

{{/* port.replicas as a number: 0 is the router inside dbtrail-0. */}}
{{- define "dbtrail.portReplicas" -}}
{{ int (.Values.port.replicas | default 0) }}
{{- end }}

{{/* The Secret with the port's certificate (tls.crt, tls.key), "" for none:
port.tlsSecret, else with port.replicas the chart's own, one for every
router pod (each router would otherwise make up a certificate of its own). */}}
{{- define "dbtrail.portTLSSecret" -}}
{{- if .Values.port.tlsSecret }}
{{- .Values.port.tlsSecret }}
{{- else if ne (include "dbtrail.portReplicas" .) "0" }}
{{- .Release.Name }}-port-tls
{{- end }}
{{- end }}

{{/* The token the routers' status asks for on the pod network (with
port.replicas), which the web interface sends. A file on the state volume,
made once by dbtrail-0's status-token step (dbtrail.statusTokenInit) and read
by the router pods and the web interface, which all mount that volume. Not a
Secret: a Secret made by the chart has to be read back with lookup, which is
empty for a render that does not read the cluster (helm template, Argo CD), so
every sync would make a new token, and the routers and the web interface,
which read it once at start, would disagree after one of them restarted. The
file stays until the volume is deleted, and is no more secret than the logins
beside it. */}}
{{- define "dbtrail.statusTokenFile" -}}
/var/lib/bintrail/router-status-token
{{- end }}

{{/* The init container that makes the status token when it is not there:
48 random hex characters, one line, readable by the image's user only. */}}
{{- define "dbtrail.statusTokenInit" -}}
# The routers' status token, once (dbtrail.statusTokenFile).
- name: status-token
  image: {{ include "dbtrail.image" . }}
  command: ["/bin/sh", "-c"]
  args:
    - |
      f={{ include "dbtrail.statusTokenFile" . }}
      [ -n "$(tr -d ' \t\r\n' < "$f" 2>/dev/null)" ] && exit 0
      umask 077
      od -An -N24 -tx1 /dev/urandom | tr -d ' \n' > "$f.new" && [ -s "$f.new" ] && mv "$f.new" "$f" || { echo "the routers' status token could not be written in $f" >&2; exit 1; }
  securityContext:
    {{- include "dbtrail.containerSecurity" . | nindent 4 }}
  volumeMounts:
    - {name: state, mountPath: /var/lib/bintrail}
{{- end }}

{{/* The port's certificate as a volume, when there is one. */}}
{{- define "dbtrail.portTLSVolume" -}}
{{- with include "dbtrail.portTLSSecret" . -}}
- name: port-tls
  secret:
    secretName: {{ . }}
    defaultMode: 0440
    items:
      - {key: tls.crt, path: tls.crt}
      - {key: tls.key, path: tls.key}
{{- end }}
{{- end }}

{{/* Where the server pod runs with port.replicas, and where each router pod
runs: server's own placement, plus one podAffinity term. They share the state
volume, a ReadWriteOnce disk: on two nodes, the second pod could not attach it
(Multi-Attach).

- A router pod ("router" true) has a REQUIRED term on dbtrail-0 alone
  (component server): it goes where dbtrail-0 is and never picks the node.
  Until dbtrail-0 is placed it waits (Pending).
- dbtrail-0 has a PREFERRED term (weight 100) on the router pods: a new
  dbtrail-0 goes back to their node, and the volume stays where it is. Only a
  preference, so dbtrail-0 is never held by them: if their node is gone, cut
  off or full, it starts on another node, and new router pods follow it once
  the old ones are gone. (If it ever starts elsewhere while router pods still
  hold the volume, it waits for the volume: delete the router pods, and the
  new ones follow it.)

nodeSelector and tolerations are server's, so a router pod may run where
dbtrail-0 does. topologySpreadConstraints are not copied to the router pods:
they spread, and these have to be together. (dict "root" $ "router" bool) */}}
{{- define "dbtrail.portPlacement" -}}
{{- $v := .root.Values.server }}
{{- $affinity := deepCopy ($v.affinity | default dict) }}
{{- $pod := get $affinity "podAffinity" | default dict }}
{{- $selector := dict "matchLabels" (merge (include "dbtrail.selector" .root | fromYaml) (dict "app.kubernetes.io/component" (ternary "server" "router" .router))) }}
{{- $term := dict "topologyKey" "kubernetes.io/hostname" "labelSelector" $selector }}
{{- if .router }}
{{- $terms := get $pod "requiredDuringSchedulingIgnoredDuringExecution" | default list }}
{{- $_ := set $pod "requiredDuringSchedulingIgnoredDuringExecution" (append $terms $term) }}
{{- else }}
{{- $terms := get $pod "preferredDuringSchedulingIgnoredDuringExecution" | default list }}
{{- $_ := set $pod "preferredDuringSchedulingIgnoredDuringExecution" (append $terms (dict "weight" 100 "podAffinityTerm" $term)) }}
{{- end }}
{{- $_ := set $affinity "podAffinity" $pod }}
{{- $place := dict "nodeSelector" $v.nodeSelector "tolerations" $v.tolerations "affinity" $affinity }}
{{- if not .router }}
{{- $_ := set $place "topologySpreadConstraints" $v.topologySpreadConstraints }}
{{- end }}
{{- include "dbtrail.placement" $place }}
{{- end }}

{{/* Where a pod may run, from its block of values (server or historyStore):
nodeSelector, tolerations, affinity, topologySpreadConstraints. Each only when
set, so with none set the pod is rendered as before. */}}
{{- define "dbtrail.placement" -}}
{{- with .nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .affinity }}
affinity:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .topologySpreadConstraints }}
topologySpreadConstraints:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}

{{- /* One optional token's check at pod start, for the history token and the
registration token: an init container that hands <name>-token to the web
interface only when the Secret's key is set and differs from each of
.others, and writes <name>-token.off otherwise. checks.yaml does the same
when helm reads the cluster, which helm template and Argo CD do not. It never
fails the pod. The .off file is empty when the Secret has no key with <name>
in its name (the token is off and nothing is logged), or one code the web
interface turns into the reason (misnamed-key:<key>, empty-value,
same-as:<key>, copy-failed). Key names only, never a value. Takes root,
name ("history", "registration") and others (the keys it must differ from). */ -}}
{{- define "dbtrail.tokenCheck" -}}
{{- $n := .name }}
{{- $glob := "" }}
{{- range $c := splitList "" $n }}{{ $glob = printf "%s[%s%s]" $glob (upper $c) $c }}{{ end -}}
- name: {{ $n }}-check
  # The {{ $n }} token, checked at pod start against the Secret's
  # {{ join ", " .others }} (dbtrail.tokenCheck in _helpers.tpl).
  image: {{ include "dbtrail.image" .root }}
  command: ["/bin/sh", "-c"]
  args:
    - |
      s=/run/{{ $n }}-secret; d=/run/{{ $n }}-token
      rm -f "$d/{{ $n }}-token" "$d/{{ $n }}-token.off" "$d/.{{ $n }}-token"
      rd() { tr -d ' \t\r\n' < "$1" 2>/dev/null; }
      off() { if [ -n "$1" ]; then printf '%s\n' "$1"; fi > "$d/{{ $n }}-token.off"; exit 0; }
      if [ ! -e "$s/{{ $n }}-token" ]; then
        for f in "$s"/*; do
          k=${f##*/}
          case "$k" in *{{ $glob }}*) off "misnamed-key:$k" ;; esac
        done
        off ""
      fi
      h=$(rd "$s/{{ $n }}-token")
      [ -n "$h" ] || off "empty-value"
      for k in {{ join " " .others }}; do
        if [ -e "$s/$k" ] && [ "$h" = "$(rd "$s/$k")" ]; then off "same-as:$k"; fi
      done
      cp "$s/{{ $n }}-token" "$d/.{{ $n }}-token" && mv "$d/.{{ $n }}-token" "$d/{{ $n }}-token" || off "copy-failed"
      exit 0
  securityContext:
    {{- include "dbtrail.containerSecurity" .root | nindent 4 }}
  volumeMounts:
    - {name: {{ $n }}-secret, mountPath: /run/{{ $n }}-secret, readOnly: true}
    - {name: {{ $n }}-token, mountPath: /run/{{ $n }}-token}
{{- end }}
