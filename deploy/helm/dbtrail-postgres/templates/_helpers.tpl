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
    {{- if .pod }}
    - {name: router-token, mountPath: /run/router-token, readOnly: true}
    {{- end }}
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

{{/* The Secret with the token of the routers' status: port.statusTokenSecret,
else the chart's own. Never the Secret with the index password. */}}
{{- define "dbtrail.routerTokenSecret" -}}
{{ .Values.port.statusTokenSecret | default (printf "%s-router-token" .Release.Name) }}
{{- end }}

{{/* The routers' status token as a volume: the one key, read by the owner's
group only. */}}
{{- define "dbtrail.routerTokenVolume" -}}
- name: router-token
  secret:
    secretName: {{ include "dbtrail.routerTokenSecret" . }}
    defaultMode: 0440
    items:
      - {key: router_status_token, path: router_status_token}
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
