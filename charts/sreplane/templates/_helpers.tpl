{{- define "sreplane.name" -}}
{{- if eq .Release.Name .Chart.Name -}}
{{- .Release.Name | trunc 50 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 50 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "sreplane.rbacName" -}}
{{- printf "%s-%s" .Release.Namespace (include "sreplane.name" .) | trunc 55 | trimSuffix "-" -}}
{{- end -}}

{{- define "sreplane.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "sreplane.labels" -}}
{{ include "sreplane.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | quote }}
{{- end -}}
