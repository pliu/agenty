WORKER_TAG ?= dev
WORKER_IMAGE = localhost:$(REGISTRY_PORT)/agenty-worker:$(WORKER_TAG)
COORDINATOR_TAG ?= dev
COORDINATOR_IMAGE = localhost:$(REGISTRY_PORT)/agenty-coordinator:$(COORDINATOR_TAG)
COORDINATOR_NAMESPACE ?= agenty
CLAUDE_CREDENTIAL_FILE ?= $(CURDIR)/agenty/worker/claude-credential

.PHONY: worker_push coordinator_push coordinator_install coordinator_install_minimal coordinator_upgrade coordinator_release check_profile

worker_push: kind_registry
	sh agenty/publish.sh "$(WORKER_IMAGE)" agenty/worker --pull --no-cache

check_profile:
	sh kind/check-mount.sh "$(CLUSTER_NAME)-worker"

coordinator_push: check_profile
	sh agenty/publish.sh "$(COORDINATOR_IMAGE)" agenty/orchestrator

coordinator_install: kind_create worker_push
	$(MAKE) coordinator_release

coordinator_install_minimal: envoy_apply worker_push
	$(MAKE) coordinator_release

# Keep the deployed worker on coordinator-only upgrades, even if a newer
# worker has been published but its release failed.
coordinator_upgrade: coordinator_push
	@set -eu; \
	worker="$$($(KUBECTL) -n "$(COORDINATOR_NAMESPACE)" get deployment agenty-coordinator-controller --ignore-not-found -o 'jsonpath={.spec.template.spec.containers[0].env[?(@.name=="WORKER_IMAGE")].value}')"; \
	case "$$worker" in *@sha256:*|*:build-*) ;; localhost:*/agenty-worker:*) worker="$$(sh agenty/resolve-image.sh "$$worker")" ;; *) worker= ;; esac; \
	$(MAKE) helm_release WORKER_REF="$$worker"

coordinator_release: coordinator_push
	$(MAKE) helm_release

.PHONY: helm_release
helm_release: check_profile
	@set -eu; \
	worker="$(WORKER_REF)"; \
	if [ -z "$$worker" ]; then worker="$$(cat "agenty/.images/$(WORKER_IMAGE)")"; fi; \
	image="$$(cat "agenty/.images/$(COORDINATOR_IMAGE)")"; \
	address="$$(docker port "$(CLUSTER_NAME)-worker" 30000/tcp)"; \
	set -- --set-string "auth.publicURL=http://$$address"; \
	if [ -n "$(AGENTY_VALUES)" ]; then set -- -f "$(AGENTY_VALUES)"; fi; \
	if [ -s "$(CLAUDE_CREDENTIAL_FILE)" ]; then set -- "$$@" --set-file "worker.claudeAPIKey=$(CLAUDE_CREDENTIAL_FILE)"; fi; \
	if [ -z "$$CODEX_HOST_DIR" ] || [ ! -f "$$CODEX_HOST_DIR/auth.json" ]; then \
		if [ ! -s "$(CLAUDE_CREDENTIAL_FILE)" ]; then echo 'Warning: no provider credentials found. The session picker will be empty.' >&2; fi; \
		set -- "$$@" --set worker.codexEnabled=false; \
	fi; \
	helm upgrade --install agenty-coordinator agenty/orchestrator/helm \
		--kubeconfig "$(KIND_KUBECONFIG)" --namespace "$(COORDINATOR_NAMESPACE)" --create-namespace \
		--set-string "image=$$image" --set-string "worker.image=$$worker" \
		"$$@" --wait --timeout 3m
	$(KUBECTL) wait --namespace "$(COORDINATOR_NAMESPACE)" --timeout=1m \
		--for='jsonpath={.status.parents[0].conditions[?(@.type=="Accepted")].status}=True' \
		httproute/agenty-coordinator
	@address="$$(docker port "$(CLUSTER_NAME)-worker" 30000/tcp)" && \
		printf 'Agenty UI: http://%s/agenty/\n' "$$address"
