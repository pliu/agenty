{{- define "agenty-coordinator.claudeKey" -}}
{{- ternary "CLAUDE_CODE_OAUTH_TOKEN" "ANTHROPIC_API_KEY" (hasPrefix "sk-ant-oat" (trim .Values.worker.claudeAPIKey)) -}}
{{- end -}}
