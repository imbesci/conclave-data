{{- define "conclave-data.env" -}}
- name: AWS_REGION
  value: {{ .Values.aws.region | quote }}
- name: CONCLAVE_STORE_IAM
  value: {{ ternary "1" "0" .Values.stores.iamAuth | quote }}
- name: STORE1_URL
  value: "postgresql://{{ .Values.stores.readerUser }}@{{ .Values.stores.host }}:{{ .Values.stores.port }}/{{ .Values.stores.store1Db }}"
- name: DOCS_URL
  value: "postgresql://{{ .Values.stores.readerUser }}@{{ .Values.stores.host }}:{{ .Values.stores.port }}/{{ .Values.stores.docsDb }}"
- name: ACTIONS_URL
  value: "postgresql://{{ .Values.stores.actionsUser }}@{{ .Values.stores.host }}:{{ .Values.stores.port }}/{{ .Values.stores.actionsDb }}"
- name: CONCLAVE_SESSION_URL
  value: {{ .Values.core.sessionUrl | quote }}
- name: CONCLAVE_POLICY_URL
  value: {{ .Values.core.policyUrl | quote }}
- name: CONCLAVE_BROKER_JWKS_URL
  value: {{ .Values.core.brokerJwksUrl | quote }}
- name: CONCLAVE_BROKER_ISSUER
  value: {{ .Values.core.brokerIssuer | quote }}
- name: CONCLAVE_MCP_AUDIENCE_BASE
  value: {{ .Values.core.mcpAudienceBase | quote }}
- name: CONCLAVE_SERVICE_AUTH
  value: k8s
- name: CONCLAVE_PROJECTED_TOKEN
  value: /var/run/secrets/conclave/token
- name: CONCLAVE_ARTIFACT_BASE
  value: {{ .Values.artifacts.base | quote }}
- name: CONCLAVE_EMBEDDER
  value: {{ .Values.embedder | quote }}
- name: CRM_URL
  value: {{ ternary "http://conclave-crm-mock" .Values.crm.url .Values.crmMock.enabled | quote }}
- name: CRM_API_KEY
  valueFrom: { secretKeyRef: { name: {{ .Values.crm.apiKeySecret }}, key: api-key } }
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ .Values.otel.endpoint | quote }}
- name: PORT
  value: "8080"
{{- end -}}

{{- define "conclave-data.pod" -}}
serviceAccountName: conclave-data
securityContext: { runAsNonRoot: true, runAsUser: 10001, seccompProfile: { type: RuntimeDefault } }
volumes:
  - name: tmp
    emptyDir: {}
  - name: conclave-token
    projected:
      sources:
        - serviceAccountToken: { audience: conclave-internal, expirationSeconds: 3600, path: token }
{{- end -}}

{{- define "conclave-data.container" -}}
image: "{{ .Values.image.repository }}:{{ .Values.image.tag }}"
imagePullPolicy: {{ .Values.image.pullPolicy }}
securityContext: { allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: { drop: [ALL] } }
volumeMounts:
  - { name: conclave-token, mountPath: /var/run/secrets/conclave, readOnly: true }
  - { name: tmp, mountPath: /tmp }
{{- end -}}
