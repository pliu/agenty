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

# An overlay can add profiles without replacing the chart default.
set -- fixture agenty/orchestrator/helm --include-crds \
    --set-string auth.issuer=https://login.example.org \
    --set-string auth.existingSecret=agenty-oidc \
    --set-string profiles.second.displayName=Second
rendered=$(helm template "$@" \
    --set-string history.storage.existingClaim=history-data \
    --set-string history.postgres.existingSecret=history-auth \
    --set-string 'profiles.second.allowedGroups[0]=team-a')
test "$(printf '%s\n' "$rendered" | grep -c '^kind: AgentProfile$')" -eq 2
printf '%s\n' "$rendered" | grep -q '^kind: CustomResourceDefinition$'
test "$(printf '%s\n' "$rendered" | grep -c '^kind: StatefulSet$')" -eq 2
test "$(printf '%s\n' "$rendered" | grep -c 'name: wait-for-history$')" -eq 1
for field in 'claimName: fixture-state' 'claimName: history-data' 'name: history-auth' 'value: fixture-history-postgres'; do
    printf '%s\n' "$rendered" | grep -qF "$field"
done
if helm template "$@" >/dev/null 2>&1; then
    echo "Expected Helm to reject a profile without allowedGroups" >&2
    exit 1
fi
