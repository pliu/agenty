#!/bin/sh
# Exercise the same releases locally and in CI without using cluster credentials.
set -eu
cd "$(dirname "$0")/.."

check_chart() {
    helm lint --strict "$@"
    helm template fixture "$@" > /dev/null
}

check_chart kind/dex
check_chart agenty/orchestrator/helm \
    --set-string auth.issuer=https://login.example.org/realms/engineering \
    --set-string auth.existingSecret=agenty-oidc
check_chart agenty/orchestrator/helm \
    --set-string auth.issuer=http://127.0.0.1:8080/agenty-idp \
    --set-string auth.localDexURL=http://dex.dex.svc:5556/agenty-idp \
    --set-string auth.existingSecret=dex-client-agenty \
    --set-string worker.claudeAPIKey=fixture
