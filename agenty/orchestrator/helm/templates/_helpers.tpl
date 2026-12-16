{{- define "agenty-coordinator.claudeKey" -}}
{{- ternary "CLAUDE_CODE_OAUTH_TOKEN" "ANTHROPIC_API_KEY" (hasPrefix "sk-ant-oat" (trim .Values.worker.claudeAPIKey)) -}}
{{- end -}}

{{- define "agenty-coordinator.postgresSecret" -}}
{{- .config.postgres.existingSecret | default (printf "%s-postgres" .name) -}}
{{- end -}}

{{- define "agenty-coordinator.service" -}}
apiVersion: v1
kind: Service
metadata:
  annotations:
    prometheus.io/scrape: "true"
    prometheus.io/path: /metrics
  name: {{ . }}
spec:
  selector:
    app.kubernetes.io/instance: {{ . }}
  ports:
    - name: http
      port: 80
      targetPort: http
{{- end -}}
