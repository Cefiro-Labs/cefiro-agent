{{/* Shared helpers. Every template takes the CONSUMING chart's root context. */}}

{{- define "cefiro-storage-common.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "cefiro-storage-common.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "cefiro-storage-common.selectorLabels" -}}
app.kubernetes.io/name: {{ include "cefiro-storage-common.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "cefiro-storage-common.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "cefiro-storage-common.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "cefiro-storage-common.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "cefiro-storage-common.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* Tag-only selection; an empty legacy tag means latest. */}}
{{- define "cefiro-storage-common.image" -}}
{{- printf "%s:%s" .Values.image.repository (default "latest" .Values.image.tag) -}}
{{- end -}}

{{/* A mutable latest must be re-resolved on every start unless images are preloaded (Never). */}}
{{- define "cefiro-storage-common.imagePullPolicy" -}}
{{- if and (eq (default "latest" .Values.image.tag) "latest") (ne .Values.image.pullPolicy "Never") -}}
Always
{{- else -}}
{{- .Values.image.pullPolicy -}}
{{- end -}}
{{- end -}}

{{/* Node-failure HA guards shared by the replicated charts (API, UI). */}}
{{- define "cefiro-storage-common.validateHighAvailability" -}}
{{- if .Values.highAvailability.enabled -}}
{{- if lt (int .Values.replicaCount) 3 }}{{ fail "HA requires at least three replicas on distinct nodes" }}{{ end -}}
{{- if .Values.affinity }}{{ fail "HA supplies required node anti-affinity; use nodeSelector/tolerations instead of affinity" }}{{ end -}}
{{- if or (not .Values.podDisruptionBudget.enabled) (ne (int .Values.podDisruptionBudget.minAvailable) (sub (int .Values.replicaCount) 1)) }}{{ fail "HA requires PDB minAvailable = replicaCount - 1" }}{{ end -}}
{{- if or (ne (int .Values.rollingUpdate.maxSurge) 0) (ne (int .Values.rollingUpdate.maxUnavailable) 1) }}{{ fail "HA node separation requires rollingUpdate maxSurge=0 and maxUnavailable=1" }}{{ end -}}
{{- if lt (int .Values.minReadySeconds) 10 }}{{ fail "HA requires minReadySeconds >= 10" }}{{ end -}}
{{- end -}}
{{- end -}}

{{/*
Pod-spec scheduling for replicated charts: in HA a best-effort zone spread and a
required per-node anti-affinity; otherwise the user's affinity. Extra
topologySpreadConstraints are appended in both modes. Indented for pod spec.
*/}}
{{- define "cefiro-storage-common.highAvailabilityScheduling" -}}
{{- if or .Values.highAvailability.enabled .Values.topologySpreadConstraints }}
topologySpreadConstraints:
  {{- if .Values.highAvailability.enabled }}
  - maxSkew: 1
    topologyKey: topology.kubernetes.io/zone
    whenUnsatisfiable: ScheduleAnyway
    labelSelector:
      matchLabels:
        {{- include "cefiro-storage-common.selectorLabels" . | nindent 8 }}
  {{- end }}
  {{- with .Values.topologySpreadConstraints }}
  {{- toYaml . | nindent 2 }}
  {{- end }}
{{- end }}
{{- if .Values.highAvailability.enabled }}
affinity:
  podAntiAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      - topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
            {{- include "cefiro-storage-common.selectorLabels" . | nindent 12 }}
{{- else }}
{{- with .Values.affinity }}
affinity:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}
{{- end -}}
