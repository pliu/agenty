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

coordinator_install_minimal: dex_apply worker_push
	$(MAKE) coordinator_release

# Keep the deployed worker on coordinator-only upgrades, even if a newer
# worker has been published but its release failed.
coordinator_upgrade: coordinator_push
	@set -eu; \
	worker="$$($(KUBECTL) -n "$(COORDINATOR_NAMESPACE)" get deployment agenty-coordinator-controller --ignore-not-found -o 'jsonpath={.spec.template.spec.containers[0].env[?(@.name=="WORKER_IMAGE")].value}')"; \
	case "$$worker" in \
		"") echo 'No installed worker image found. Run make coordinator_install first.' >&2; exit 1 ;; \
		localhost:*/agenty-worker:dev) worker="$$(sh agenty/resolve-image.sh "$$worker")" ;; \
	esac; \
	$(MAKE) helm_release WORKER_REF="$$worker"

coordinator_release: coordinator_push
	$(MAKE) helm_release

# Secret references are namespace-local. Copy only Agenty's client credential.
.PHONY: coordinator_dex_client
coordinator_dex_client: check_profile
	@set -eu; \
	key="$$( $(KUBECTL) -n "$(DEX_NAMESPACE)" get secret dex-client-agenty --ignore-not-found -o jsonpath='{.data.client-secret}' )"; \
	if [ -z "$$key" ]; then echo 'Missing Dex client. Run make dex_apply first.' >&2; exit 1; fi; \
	$(KUBECTL) create namespace "$(COORDINATOR_NAMESPACE)" --dry-run=client -o yaml | $(KUBECTL) apply -f -; \
	printf '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"dex-client-agenty"},"data":{"client-secret":"%s"}}\n' "$$key" | \
		$(KUBECTL) -n "$(COORDINATOR_NAMESPACE)" apply --server-side -f -

.PHONY: generate_crds coordinator_crds helm_release
generate_crds:
	cd agenty/orchestrator && go generate ./api/...

# Helm only installs CRDs on the first install. Apply them before upgrades too.
coordinator_crds: check_profile
	$(KUBECTL) apply --server-side -f agenty/orchestrator/helm/crds
	$(KUBECTL) wait --for=condition=Established --timeout=1m crd/agentprofiles.agenty.local

helm_release: coordinator_crds $(if $(strip $(AGENTY_VALUES)),,coordinator_dex_client)
	@set -eu; \
	worker="$(WORKER_REF)"; \
	if [ -z "$$worker" ]; then worker="$$(cat "agenty/.images/$(WORKER_IMAGE)")"; fi; \
	image="$$(cat "agenty/.images/$(COORDINATOR_IMAGE)")"; \
	address="$$(docker port "$(CLUSTER_NAME)-worker" 30000/tcp)"; \
	if [ -n "$(AGENTY_VALUES)" ]; then \
		set -- -f "$(AGENTY_VALUES)"; \
	else \
		set -- --set-string "auth.publicURL=http://$$address" \
			--set-string "auth.issuer=http://$$address/agenty-idp" \
			--set-string "auth.localDexURL=http://dex.$(DEX_NAMESPACE).svc:5556/agenty-idp" \
			--set-string auth.existingSecret=dex-client-agenty; \
	fi; \
	if [ -n "$(AGENTY_PROFILE_VALUES)" ]; then set -- "$$@" -f "$(AGENTY_PROFILE_VALUES)"; fi; \
	if [ -s "$(CLAUDE_CREDENTIAL_FILE)" ]; then set -- "$$@" --set-file "worker.claudeAPIKey=$(CLAUDE_CREDENTIAL_FILE)"; fi; \
	if [ -z "$$CODEX_HOST_DIR" ] || [ ! -f "$$CODEX_HOST_DIR/auth.json" ]; then \
		if [ ! -s "$(CLAUDE_CREDENTIAL_FILE)" ]; then echo 'Warning: no provider credentials found. The session picker will be empty.' >&2; fi; \
		set -- "$$@" --set worker.codexEnabled=false; \
	fi; \
	helm upgrade --install --skip-crds agenty-coordinator agenty/orchestrator/helm \
		--kubeconfig "$(KIND_KUBECONFIG)" --namespace "$(COORDINATOR_NAMESPACE)" --create-namespace \
		--set-string "image=$$image" --set-string "worker.image=$$worker" \
		"$$@" --wait --timeout 3m
	@set -eu; \
	ns="$(COORDINATOR_NAMESPACE)"; \
	gateway="$$($(KUBECTL) -n "$$ns" get deployment agenty-coordinator -o 'go-template={{index .metadata.annotations "agenty.local/gateway-enabled"}}')"; \
	if [ "$$gateway" = true ]; then \
		$(KUBECTL) wait -n "$$ns" --timeout=1m \
			--for='jsonpath={.status.parents[0].conditions[?(@.type=="Accepted")].status}=True' httproute/agenty-coordinator; \
	else \
		echo 'No Agenty HTTPRoute installed. Configure access separately.'; \
	fi; \
	origin="$$($(KUBECTL) -n "$$ns" get deployment agenty-coordinator -o 'jsonpath={.spec.template.spec.containers[0].env[?(@.name=="AGENTY_PUBLIC_URL")].value}')"; \
	printf 'Agenty UI: %s/agenty/\n' "$$origin"
