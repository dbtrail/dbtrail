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
  # The router reads the port's certificate once, at start. The console
  # makes it on its first start: wait for it there (up to 5 minutes).
  command: ["/bin/sh", "-c"]
  args:
    - |
      n=0
      while [ ! -s /var/lib/bintrail/console-mysql-port-cert.pem ] && [ $n -lt 300 ]; do sleep 1; n=$((n+1)); done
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
    - {name: router-token, mountPath: /run/router-token, readOnly: true}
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

{{/* The Secret with the token of the router's /status, which it serves on
the pod network (port 9091): port.statusTokenSecret, else the chart's own.
Never the Secret with the index password. */}}
{{- define "dbtrail.routerTokenSecret" -}}
{{ .Values.port.statusTokenSecret | default (printf "%s-router-token" .Release.Name) }}
{{- end }}

{{/* The router's status token as a volume: the one key, read by the owner's
group only. */}}
{{- define "dbtrail.routerTokenVolume" -}}
- name: router-token
  secret:
    secretName: {{ include "dbtrail.routerTokenSecret" . }}
    defaultMode: 0440
    items:
      - {key: router_status_token, path: router_status_token}
{{- end }}

{{/* port.replicas as a number: 0 is the router inside dbtrail-0. */}}
{{- define "dbtrail.portReplicas" -}}
{{ int (.Values.port.replicas | default 0) }}
{{- end }}

{{/* Where the server pod runs with port.replicas, and where each router pod
runs: server's own placement, with one more required podAffinity term that
puts dbtrail-0 and every router pod on one node. They share the state volume,
a ReadWriteOnce disk: on two nodes, the second pod could not attach it
(Multi-Attach). The term selects both kinds of pod, so whichever starts first
(no other is running) may start on any node, and every other one follows it.
nodeSelector and tolerations are server's, so a router pod may run where
dbtrail-0 does. topologySpreadConstraints are not copied to the router pods:
they spread, and these have to be together. (dict "root" $ "spread" bool) */}}
{{- define "dbtrail.portPlacement" -}}
{{- $v := .root.Values.server }}
{{- $affinity := deepCopy ($v.affinity | default dict) }}
{{- $pod := get $affinity "podAffinity" | default dict }}
{{- $terms := get $pod "requiredDuringSchedulingIgnoredDuringExecution" | default list }}
{{- $term := dict "topologyKey" "kubernetes.io/hostname" "labelSelector" (dict "matchLabels" (include "dbtrail.selector" .root | fromYaml) "matchExpressions" (list (dict "key" "app.kubernetes.io/component" "operator" "In" "values" (list "server" "router")))) }}
{{- $_ := set $pod "requiredDuringSchedulingIgnoredDuringExecution" (append $terms $term) }}
{{- $_ := set $affinity "podAffinity" $pod }}
{{- $place := dict "nodeSelector" $v.nodeSelector "tolerations" $v.tolerations "affinity" $affinity }}
{{- if .spread }}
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
