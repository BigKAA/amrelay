{{/*
Named templates shared by the amrelay chart templates.
*/}}

{{/* The chart-wide base name (nameOverride, truncated to 63 chars). */}}
{{- define "amrelay.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* The full resource name (release + chart name, or fullnameOverride). */}}
{{- define "amrelay.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name (include "amrelay.name" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{/* The chart label value (name-version). */}}
{{- define "amrelay.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* The standard labels every resource carries. */}}
{{- define "amrelay.labels" -}}
helm.sh/chart: {{ include "amrelay.chart" . }}
{{ include "amrelay.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/* The labels the selector and every pod carry. */}}
{{- define "amrelay.selectorLabels" -}}
app.kubernetes.io/name: {{ include "amrelay.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/* The ServiceAccount the pods run as. */}}
{{- define "amrelay.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "amrelay.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
The effective coordination type as the chart can see it:
- with config.existingConfigMap the configuration is external and the chart
  returns "" (unknown) - the auto RBAC mode therefore renders nothing;
- otherwise the type comes from config.inline.coordination.type
  ("" when unset, which amrelay treats as none).
*/}}
{{- define "amrelay.coordinationType" -}}
{{- if .Values.config.existingConfigMap -}}
{{- else if kindIs "map" .Values.config.inline -}}
{{- $coord := index .Values.config.inline "coordination" -}}
{{- if kindIs "map" $coord -}}
{{- default "" (index $coord "type") -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
Whether the Lease Role rules must be rendered:
- rbac.leaseCoordination: on  -> always;
- rbac.leaseCoordination: auto -> when the effective inline coordination type is k8s;
- rbac.leaseCoordination: off -> never.
Note: YAML 1.1 parses bare on/off as booleans, so bool true/false are
normalized to "on"/"off" first.
*/}}
{{- define "amrelay.leasesRBAC" -}}
{{- $mode := .Values.rbac.leaseCoordination -}}
{{- if kindIs "bool" $mode -}}
{{- if $mode -}}
{{- $mode = "on" -}}
{{- else -}}
{{- $mode = "off" -}}
{{- end -}}
{{- end -}}
{{- if eq $mode "on" -}}
{{- true -}}
{{- else if and (eq $mode "auto") (eq (include "amrelay.coordinationType" .) "k8s") -}}
{{- true -}}
{{- end -}}
{{- end }}

{{/*
The target names the Lease rules are scoped to, as a YAML list:
rbac.leaseTargetNames wins; otherwise the names of config.inline.targets,
but ONLY while the inline configuration is the one in effect (with an
external ConfigMap the pod ignores config.inline, so its names must not
leak into the Role).
*/}}
{{- define "amrelay.leaseTargetNames" -}}
{{- if .Values.rbac.leaseTargetNames -}}
{{- .Values.rbac.leaseTargetNames | toYaml -}}
{{- else if not .Values.config.existingConfigMap -}}
{{- if kindIs "map" .Values.config.inline -}}
{{- $targets := index .Values.config.inline "targets" -}}
{{- if kindIs "slice" $targets -}}
{{- $names := list -}}
{{- range $target := $targets -}}
{{- if kindIs "map" $target -}}
{{- $name := index $target "name" -}}
{{- if $name -}}
{{- $names = append $names $name -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $names | toYaml -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
The deterministic Lease names for the target names, as a YAML list:
amrelay-<first 16 hex characters of sha256(target)>.
*/}}
{{- define "amrelay.leaseResourceNames" -}}
{{- $names := list -}}
{{- range $target := (include "amrelay.leaseTargetNames" . | fromYamlArray) -}}
{{- $names = append $names (printf "amrelay-%s" (substr 0 16 (sha256sum $target))) -}}
{{- end -}}
{{- $names | toYaml -}}
{{- end }}
