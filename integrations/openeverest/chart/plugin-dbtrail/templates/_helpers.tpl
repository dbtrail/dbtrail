{{- define "plugin-dbtrail.fullname" -}}
{{- printf "%s" .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "plugin-dbtrail.labels" -}}
app.kubernetes.io/name: plugin-dbtrail
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
