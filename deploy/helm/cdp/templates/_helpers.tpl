{{- define "cdp.name" -}}
{{- .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "cdp.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "cdp.labels" -}}
app.kubernetes.io/name: {{ include "cdp.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{- define "cdp.selector" -}}
app.kubernetes.io/name: {{ include "cdp.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "cdp.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "cdp.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "cdp.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{/* Environment shared by every platform container. */}}
{{- define "cdp.env" -}}
{{- $secret := required "controlDatabase.existingSecret is required" .Values.controlDatabase.existingSecret -}}
- name: CDP_CONTROL_URL
  valueFrom:
    secretKeyRef: { name: {{ $secret }}, key: {{ .Values.controlDatabase.urlKey }} }
- name: CDP_CONTROL_SCHEMA
  value: {{ .Values.controlDatabase.schema | quote }}
- name: CDP_STATE_URL
  valueFrom:
    secretKeyRef: { name: {{ $secret }}, key: {{ .Values.controlDatabase.stateUrlKey | default .Values.controlDatabase.urlKey }} }
{{- if .Values.controlDatabase.caSecret }}
- name: CDP_PG_CA_FILE
  value: /etc/cdp/database-ca/{{ .Values.controlDatabase.caKey }}
{{- end }}
- name: CDP_EVIDENCE_DIR
  value: /work/evidence
{{- with .Values.fileRoots.source }}
- name: CDP_SOURCE_FILE_ROOT
  value: {{ . | quote }}
{{- end }}
{{- with .Values.fileRoots.audience }}
- name: CDP_AUDIENCE_FILE_ROOT
  value: {{ . | quote }}
{{- end }}
- name: CDP_LOG_FORMAT
  value: {{ .Values.log.format | quote }}
{{- with .Values.log.level }}
- name: CDP_LOG
  value: {{ . | quote }}
{{- end }}
{{- with .Values.openlineage.url }}
- name: CDP_OPENLINEAGE_URL
  value: {{ . | quote }}
{{- end }}
{{- with .Values.openlineage.namespace }}
- name: CDP_OPENLINEAGE_NAMESPACE
  value: {{ . | quote }}
{{- end }}
{{- with .Values.otel.endpoint }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ . | quote }}
- name: OTEL_SERVICE_NAME
  value: {{ $.Values.otel.serviceName | quote }}
{{- end }}
- name: HOSTNAME
  valueFrom:
    fieldRef: { fieldPath: metadata.name }
{{- with .Values.env }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{- define "cdp.volumes" -}}
- name: work
  emptyDir: {}
- name: tmp
  emptyDir: {}
{{- if .Values.controlDatabase.caSecret }}
- name: database-ca
  secret:
    secretName: {{ .Values.controlDatabase.caSecret }}
{{- end }}
{{- end -}}

{{- define "cdp.volumeMounts" -}}
- name: work
  mountPath: /work
- name: tmp
  mountPath: /tmp
{{- if .Values.controlDatabase.caSecret }}
- name: database-ca
  mountPath: /etc/cdp/database-ca
  readOnly: true
{{- end }}
{{- end -}}

{{/* Pod settings shared by every deployment. */}}
{{- define "cdp.podSpec" -}}
serviceAccountName: {{ include "cdp.serviceAccountName" . }}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
{{ toYaml . }}
{{- end }}
securityContext:
{{ toYaml .Values.podSecurityContext | indent 2 }}
{{- with .Values.nodeSelector }}
nodeSelector:
{{ toYaml . | indent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations:
{{ toYaml . | indent 2 }}
{{- end }}
{{- with .Values.affinity }}
affinity:
{{ toYaml . | indent 2 }}
{{- end }}
{{- end -}}
