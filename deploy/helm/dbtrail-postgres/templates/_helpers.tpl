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
