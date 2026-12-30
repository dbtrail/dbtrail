{{- define "dbtrail.selector" -}}
app.kubernetes.io/name: dbtrail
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

{{/* The router container (the MySQL port): in dbtrail-0, or with "pod" in
each router pod (port.replicas), where it also gets its readiness and its
wait before the stop. (dict "root" $ "env" <its settings> ["pod" true]) */}}
{{- define "dbtrail.routerContainer" -}}
{{- $root := .root -}}
- name: router
  image: {{ include "dbtrail.image" $root }}
  # The router reads the port's certificate and its status token once, at
  # start. The console makes the certificate on its first start and
  # dbtrail-0's status-token step makes the token: wait for both (up to 5
  # minutes). Without the token it stops, and Kubernetes starts it again.
  command: ["/bin/sh", "-c"]
  args:
    - |
      n=0
      while { [ ! -s /var/lib/bintrail/console-mysql-port-cert.pem ] || [ ! -s {{ include "dbtrail.statusTokenFile" . }} ]; } && [ $n -lt 300 ]; do sleep 1; n=$((n+1)); done
      [ -s {{ include "dbtrail.statusTokenFile" . }} ] || { echo "The router's status token {{ include "dbtrail.statusTokenFile" . }} is not there yet: dbtrail-0 makes it when it starts." >&2; exit 1; }
      exec bintrail-console router
  env:
    # One more password of the MySQL port, beside the one DBTrail
    # makes. Only here: in the console it would be an API token.
    - name: BINTRAIL_CONSOLE_TOKEN
      valueFrom:
        secretKeyRef: {name: {{ include "dbtrail.secret" $root }}, key: port-password}
    {{- include "dbtrail.env" (merge (deepCopy ($root.Values.router.env | default dict)) .env) | nindent 4 }}
  {{- with $root.Values.router.envFromSecret }}
  envFrom:
    - secretRef: {name: {{ . }}}
  {{- end }}
  ports:
    - {name: mysql, containerPort: 3309}
    - {name: router-metrics, containerPort: 9091}
  {{- if .pod }}
  {{- include "dbtrail.routerPodProbes" "router-metrics" | nindent 2 }}
  {{- end }}
  securityContext:
    {{- include "dbtrail.containerSecurity" $root | nindent 4 }}
  resources:
    {{- toYaml $root.Values.router.resources | nindent 4 }}
  volumeMounts:
    - {name: state, mountPath: /var/lib/bintrail, readOnly: true}
    {{- if not .pod }}
    {{- include "dbtrail.spatialMount" true | nindent 4 }}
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

{{/* The token the router's /status asks for on the pod network, which the
web interface sends. A file on the state volume, made once by dbtrail-0's
status-token step (dbtrail.statusTokenInit) and read by the router and the web
interface, which both mount that volume. Not a Secret: a Secret made by the
chart has to be read back with lookup, which is empty for a render that does
not read the cluster (helm template, Argo CD), so every sync would make a new
token, and the router and the web interface, which read it once at start,
would disagree after one of them restarted. The file stays until the volume
is deleted, and is no more secret than the logins beside it. */}}
{{- define "dbtrail.statusTokenFile" -}}
/var/lib/bintrail/router-status-token
{{- end }}

{{/* The init container that makes the status token when it is not there:
48 random hex characters, one line, readable by the image's user only.
Before that it makes the folder of DuckDB's spatial extension, which later
containers of this pod mount by itself (dbtrail.spatialMount). Kubernetes would
make a missing one as root: where fsGroup does nothing (a hostPath volume) user
999 could not write there, and where root may not write (NFS with root_squash)
no container that mounts it would start. */}}
{{- define "dbtrail.statusTokenInit" -}}
# The router's status token, once (dbtrail.statusTokenFile).
- name: status-token
  image: {{ include "dbtrail.image" . }}
  command: ["/bin/sh", "-c"]
  args:
    - |
      mkdir -p /var/lib/bintrail/dbtrail-duckdb || echo "the folder for DuckDB's spatial extension, dbtrail-duckdb, could not be made on the state volume (the words are above): this pod's next steps may not start, or the extension cannot be added. Free space on that volume, or let user 999 write in it, then delete the pod." >&2
      f={{ include "dbtrail.statusTokenFile" . }}
      [ -n "$(tr -d ' \t\r\n' < "$f" 2>/dev/null)" ] && exit 0
      umask 077
      od -An -N24 -tx1 /dev/urandom | tr -d ' \n' > "$f.new" && [ -s "$f.new" ] && mv "$f.new" "$f" || { echo "the router's status token could not be written in $f" >&2; exit 1; }
  securityContext:
    {{- include "dbtrail.containerSecurity" . | nindent 4 }}
  volumeMounts:
    - {name: state, mountPath: /var/lib/bintrail}
{{- end }}

{{/* The folder DBTrail's programs look for DuckDB's spatial extension in, a
folder of the state volume: it stays through a pod restart. Only the
duckdb-spatial step mounts it to write; true makes it read-only. Mounted with
duckdbSpatial.download false too, for a file put there by hand. For dbtrail-0
only, whose status-token step makes the folder first: a router pod can start
before it, and Kubernetes would then make the folder as root. The router pods
are given the same folder by its path on the state volume
(BINTRAIL_DUCKDB_EXTENSION_DIR in server.yaml). */}}
{{- define "dbtrail.spatialMount" -}}
- {name: state, mountPath: /var/lib/dbtrail-duckdb, subPath: dbtrail-duckdb{{ if . }}, readOnly: true{{ end }}}
{{- end }}

{{/* The init container that downloads that file when it is not there, checks
it against its SHA-256 and never fails the pod (files/duckdb-spatial.sh). It
mounts only its own folder of the volume, not the logins beside it. */}}
{{- define "dbtrail.spatialInit" -}}
# DuckDB's spatial extension, downloaded once (duckdbSpatial.download).
- name: duckdb-spatial
  image: {{ include "dbtrail.image" . }}
  command: ["/bin/sh", "-c"]
  args:
    - |
      {{- .Files.Get "files/duckdb-spatial.sh" | trim | nindent 6 }}
  securityContext:
    {{- include "dbtrail.containerSecurity" . | nindent 4 }}
  volumeMounts:
    {{- include "dbtrail.spatialMount" false | nindent 4 }}
{{- end }}

{{/* port.replicas as a number: 0 is the router inside dbtrail-0. */}}
{{- define "dbtrail.portReplicas" -}}
{{ int (.Values.port.replicas | default 0) }}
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

{{/* port.ownCopy: "true" when each router pod keeps a copy of its own, on a
volume of its own (#3888); empty otherwise. Only with router pods. */}}
{{- define "dbtrail.ownCopy" -}}
{{- if and (ne (include "dbtrail.portReplicas" .) "0") ((.Values.port.ownCopy | default dict).enabled) }}true{{ end }}
{{- end }}

{{/* Where the router pods run with port.ownCopy: ownCopy's own placement.
With no topologySpreadConstraints given, one of the chart's: over the nodes,
where it can (ScheduleAnyway: on one node they all still start). */}}
{{- define "dbtrail.ownCopyPlacement" -}}
{{- $v := .Values.port.ownCopy }}
{{- $spread := $v.topologySpreadConstraints }}
{{- if not $spread }}
{{- $selector := dict "matchLabels" (merge (include "dbtrail.selector" . | fromYaml) (dict "app.kubernetes.io/component" "router")) }}
{{- $spread = list (dict "maxSkew" 1 "topologyKey" "kubernetes.io/hostname" "whenUnsatisfiable" "ScheduleAnyway" "labelSelector" $selector) }}
{{- end }}
{{- include "dbtrail.placement" (dict "nodeSelector" $v.nodeSelector "tolerations" $v.tolerations "affinity" $v.affinity "topologySpreadConstraints" $spread) }}
{{- end }}

{{/* server.standby: "true" when a second pod like dbtrail-0 waits on another
node to take its place (#3888); empty otherwise. Only with port.ownCopy: it
keeps its volume like dbtrail-0's through the same listener the router pods'
follow containers ask. */}}
{{- define "dbtrail.standby" -}}
{{- if and (include "dbtrail.ownCopy" .) (((.Values.server | default dict).standby | default dict).enabled) }}true{{ end }}
{{- end }}

{{/* Where dbtrail-0 runs, and with server.standby the pod that waits for its
turn: server's own placement. With server.standby and no affinity of yours,
the chart's: never two of them on one node, which is the point of the second
one (required: a second pod that cannot be placed stays Pending and says
so). */}}
{{- define "dbtrail.serverPlacement" -}}
{{- $v := .Values.server }}
{{- $affinity := $v.affinity }}
{{- if and (include "dbtrail.standby" .) (not $affinity) }}
{{- $selector := dict "matchLabels" (merge (include "dbtrail.selector" . | fromYaml) (dict "app.kubernetes.io/component" "server")) }}
{{- $affinity = dict "podAntiAffinity" (dict "requiredDuringSchedulingIgnoredDuringExecution" (list (dict "topologyKey" "kubernetes.io/hostname" "labelSelector" $selector))) }}
{{- end }}
{{- include "dbtrail.placement" (dict "nodeSelector" $v.nodeSelector "tolerations" $v.tolerations "affinity" $affinity "topologySpreadConstraints" $v.topologySpreadConstraints) }}
{{- end }}

{{/* historyStore.replica: "true" when the chart runs two MySQL servers for
the history, one writable and one its replica (#3888); empty otherwise. */}}
{{- define "dbtrail.historyPair" -}}
{{- if and (not .Values.historyStore.externalDsnSecret) ((.Values.historyStore.replica | default dict).enabled) }}true{{ end }}
{{- end }}

{{/* Where the history store's pods run: historyStore's own placement. With
historyStore.replica and no affinity of yours, the chart's: never the two
servers on one node, which is the point of the second one (required: a
second pod that cannot be placed stays Pending and says so). */}}
{{- define "dbtrail.historyPlacement" -}}
{{- $v := .Values.historyStore }}
{{- $affinity := $v.affinity }}
{{- if and (include "dbtrail.historyPair" .) (not $affinity) }}
{{- $selector := dict "matchLabels" (merge (include "dbtrail.selector" . | fromYaml) (dict "app.kubernetes.io/component" "history")) }}
{{- $affinity = dict "podAntiAffinity" (dict "requiredDuringSchedulingIgnoredDuringExecution" (list (dict "topologyKey" "kubernetes.io/hostname" "labelSelector" $selector))) }}
{{- end }}
{{- include "dbtrail.placement" (dict "nodeSelector" $v.nodeSelector "tolerations" $v.tolerations "affinity" $affinity "topologySpreadConstraints" $v.topologySpreadConstraints) }}
{{- end }}
