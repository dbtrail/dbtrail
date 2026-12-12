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
48 random hex characters, one line, readable by the image's user only. */}}
{{- define "dbtrail.statusTokenInit" -}}
# The router's status token, once (dbtrail.statusTokenFile).
- name: status-token
  image: {{ include "dbtrail.image" . }}
  command: ["/bin/sh", "-c"]
  args:
    - |
      f={{ include "dbtrail.statusTokenFile" . }}
      [ -s "$f" ] && exit 0
      umask 077
      od -An -N24 -tx1 /dev/urandom | tr -d ' \n' > "$f.new" && [ -s "$f.new" ] && mv "$f.new" "$f" || { echo "the router's status token could not be written in $f" >&2; exit 1; }
  securityContext:
    {{- include "dbtrail.containerSecurity" . | nindent 4 }}
  volumeMounts:
    - {name: state, mountPath: /var/lib/bintrail}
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
