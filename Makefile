.DEFAULT_GOAL := kind_create

CLUSTER_NAME ?= agenty
HTTP_PORT ?= 8080
REGISTRY_PORT ?= 5001
HOST_DIR ?=
ENVOY_GATEWAY_VERSION ?= v1.10.0

KIND_KUBECONFIG := $(CURDIR)/kind/.kubeconfig-$(CLUSTER_NAME)
KUBECTL = kubectl --kubeconfig "$(KIND_KUBECONFIG)"
ENVOY_NAMESPACE := envoy-gateway-system
PYTHON_SERVER_APP := apps/python-server
PYTHON_SERVER_REPOSITORY = localhost:$(REGISTRY_PORT)/python-server
IMAGE_TAG ?= dev

export HTTP_PORT HOST_DIR

# Append the optional mount to the worker at the end of the kind config.
define render_kind_config
case "$$HTTP_PORT" in ''|0*|*[!0-9]*) echo 'HTTP_PORT must be an integer from 1 to 65535' >&2; exit 1;; esac; \
if [ "$${#HTTP_PORT}" -gt 5 ] || [ "$$HTTP_PORT" -gt 65535 ]; then \
	echo 'HTTP_PORT must be an integer from 1 to 65535' >&2; exit 1; \
fi; \
if [ -n "$$HOST_DIR" ]; then \
	case "$$HOST_DIR" in /*) ;; *) echo 'HOST_DIR must be an absolute path' >&2; exit 1;; esac; \
	if [ ! -d "$$HOST_DIR" ]; then echo "Directory does not exist: $$HOST_DIR" >&2; exit 1; fi; \
fi; \
sed "s/@HTTP_PORT@/$$HTTP_PORT/" kind/config.yaml.in; \
if [ -n "$$HOST_DIR" ]; then \
	escaped_path=$$(printf '%s' "$$HOST_DIR" | sed "s/'/''/g"); \
	printf "    extraMounts:\n      - hostPath: '%s'\n        containerPath: /mnt/host\n" "$$escaped_path"; \
fi
endef

.PHONY: kind_create kind_cluster kind_config kind_registry envoy_apply kind_destroy images_push python_server_install

kind_create: envoy_apply images_push
	@address="$$(docker port "$(CLUSTER_NAME)-worker" 30000/tcp)" && \
		printf 'Envoy HTTP is available at http://%s once an HTTPRoute is attached.\n' "$$address"
	@printf 'Image registry: localhost:%s\n' "$(REGISTRY_PORT)"
	@printf 'Kubeconfig: %s\n' "$(KIND_KUBECONFIG)"

kind_config:
	@set -e; $(render_kind_config)

kind_cluster:
	@set -e; \
	render_config() { $(render_kind_config); }; \
	config="$$(render_config)"; \
	clusters="$$(kind get clusters)"; \
	if printf '%s\n' "$$clusters" | grep -Fxq -- "$(CLUSTER_NAME)"; then \
		kind export kubeconfig --name "$(CLUSTER_NAME)" --kubeconfig "$(KIND_KUBECONFIG)"; \
	else \
		printf '%s\n' "$$config" | kind create cluster --name "$(CLUSTER_NAME)" \
			--kubeconfig "$(KIND_KUBECONFIG)" --config=- --wait 5m; \
	fi

kind_registry: kind_cluster
	sh kind/registry.sh "$(CLUSTER_NAME)" "$(REGISTRY_PORT)" "$(KIND_KUBECONFIG)"

envoy_apply: kind_registry
	helm upgrade --install envoy-gateway oci://docker.io/envoyproxy/gateway-helm \
		--version "$(ENVOY_GATEWAY_VERSION)" --namespace "$(ENVOY_NAMESPACE)" \
		--kubeconfig "$(KIND_KUBECONFIG)" --create-namespace --wait --timeout 5m
	$(KUBECTL) wait --for=condition=Established --timeout=2m \
		crd/envoyproxies.gateway.envoyproxy.io crd/gatewayclasses.gateway.networking.k8s.io \
		crd/gateways.gateway.networking.k8s.io crd/httproutes.gateway.networking.k8s.io
	$(KUBECTL) apply -f kind/gateway.yaml
	$(KUBECTL) wait --namespace "$(ENVOY_NAMESPACE)" --for=condition=Programmed \
		--timeout=5m gateway/local

kind_destroy:
	kind delete cluster --name "$(CLUSTER_NAME)" --kubeconfig "$(KIND_KUBECONFIG)"

images_push: kind_registry
	@set -e; \
	for dockerfile in images/*/Dockerfile; do \
		[ -f "$$dockerfile" ] || continue; \
		directory="$${dockerfile%/Dockerfile}"; \
		image="localhost:$(REGISTRY_PORT)/$${directory##*/}:$(IMAGE_TAG)"; \
		printf 'Building and pushing %s\n' "$$image"; \
		docker build --pull --no-cache --tag "$$image" "$$directory"; \
		docker push "$$image"; \
	done

python_server_install: kind_create
	@set -e; \
	tag="dev-$$(date -u +%Y%m%d%H%M%S)-$$$$"; \
	image="$(PYTHON_SERVER_REPOSITORY):$$tag"; \
	docker build --tag "$$image" "$(PYTHON_SERVER_APP)"; \
	docker push "$$image"; \
	helm upgrade --install python-server "$(PYTHON_SERVER_APP)/chart" \
		--kubeconfig "$(KIND_KUBECONFIG)" --namespace default --wait --timeout 3m \
		--set-string image.repository="$(PYTHON_SERVER_REPOSITORY)" --set-string image.tag="$$tag"
	$(KUBECTL) wait --namespace default --timeout=1m \
		--for='jsonpath={.status.parents[0].conditions[?(@.type=="Accepted")].status}=True' \
		httproute/python-server
	@address="$$(docker port "$(CLUSTER_NAME)-worker" 30000/tcp)" && \
		printf 'Python server: http://%s/python-server\n' "$$address"
