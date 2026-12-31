{{- define "rotor-loadtest.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | replace "." "-" | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | replace "." "-" | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "rotor-loadtest.labels" -}}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{/* "queue:period,..." of the queues consumed by .consumer */}}
{{- define "rotor-loadtest.subscriptions" -}}
{{- $parts := list -}}
{{- $consumer := .consumer -}}
{{- range .root.Values.queues -}}
{{- if eq .consumer $consumer -}}
{{- $parts = append $parts (printf "%s:%s" .name .period) -}}
{{- end -}}
{{- end -}}
{{- join "," $parts -}}
{{- end -}}

{{/* tasks * scale, rounded, at least 1 */}}
{{- define "rotor-loadtest.scaledTasks" -}}
{{- $t := mulf .tasks .root.Values.scale -}}
{{- if lt $t 1.0 -}}1{{- else -}}{{ printf "%.0f" $t }}{{- end -}}
{{- end -}}
