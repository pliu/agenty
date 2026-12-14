# Local Kubernetes cluster

## Prerequisites

Install Docker Desktop, kind v0.27 or newer, kubectl, Helm, OpenSSL and curl 7.76 or newer. Start Docker Desktop and run the Make targets from the repository root. The [Agenty quick start](../agenty/README.md#quick-start) includes cluster creation.

## Create or reuse a cluster

```sh
make kind_create
kubectl get nodes
```

This provisions one control-plane node and one worker, starts a writable registry and [image caches](#public-image-caches), and installs Envoy Gateway, [Dex](#shared-login-with-dex), [monitoring](#monitoring-and-alert-routing) and [centralized logging](#container-logs). Rerun the target to finish setup or reapply the infrastructure.

The [Makefile](../Makefile) accepts these overrides. Use `make kind_config` to preview the rendered [node configuration](config.yaml.in) before creation.

| Variable | Default | Effect |
| --- | --- | --- |
| `CLUSTER_NAME` | `agenty` | Selects the cluster and its `kind/.kubeconfig-<name>` file. Pass the same name to subsequent targets. |
| `SET_DEFAULT_CONTEXT` | enabled | Set to `false` to leave the default kubeconfig untouched during startup. |
| `HTTP_PORT` | `8080` | Binds the Mac's loopback port to Envoy NodePort `30000` on the worker. |
| `REGISTRY_PORT` | `5001` | Sets the local registry port. Include it in image names. |
| `CODEX_HOST_DIR` | `~/.codex` | Use an absolute path. Mounts the entire host directory at `/mnt/codex` on the worker node. Make creates the directory if missing. Set `CODEX_HOST_DIR=` to disable the mount. |

The HTTP binding and host mount are fixed when kind creates the node. Make checks the actual Codex mount before reuse and upgrades, including when the requested profile is disabled. A mismatch stops the command to avoid using the wrong account. To change either, create another cluster with a free port or [recreate the original](#remove-a-cluster). This example creates a second cluster with an isolated profile.

```sh
make kind_create CLUSTER_NAME=playground HTTP_PORT=8081 CODEX_HOST_DIR="$HOME/.codex-kind"
```

Cluster startup exports the kind context to `~/.kube/config` and makes it current. Use `make kind_use_context` to switch back later. Unset `KUBECONFIG` if your shell points kubectl elsewhere. Make uses the cluster-specific kubeconfig for Helm and kubectl operations.

## Public image caches

`make kind_create` configures [pull-through caches](https://distribution.github.io/distribution/recipes/mirror/) before installing add-ons. Run `make kind_cache` to configure them on an existing cluster without redeploying anything. Keep using the original public image names in manifests and charts.

| Upstream | Cache container and Docker volume | Images used here |
| --- | --- | --- |
| `docker.io` | `agenty-cache-docker-io` | Envoy Gateway, Envoy, Vector, PostgreSQL |
| `ghcr.io` | `agenty-cache-ghcr-io` | Dex |
| `quay.io` | `agenty-cache-quay-io` | Prometheus, Alertmanager, config reloader, Elasticsearch exporter |
| `docker.elastic.co` | `agenty-cache-docker-elastic-co` | Elasticsearch, Kibana |
| `registry.k8s.io` | `agenty-cache-registry-k8s-io` | kube-state-metrics |

[Cache setup](image-cache.sh) starts one Registry container per upstream on Docker's `kind` network. No host ports are published. Both nodes use [containerd mirrors](https://github.com/containerd/containerd/blob/main/docs/hosts.md) to try the local cache first and retain the upstream as a fallback. Only use these anonymous HTTP mirrors on a trusted local network.

The first request downloads missing layers. Clusters share the caches across resets, with a 30-day cache lifetime. Pulling by tag can still contact the upstream to check for changes. Images already present on a node do not automatically populate the cache.

Docker Desktop supplies the kind node image. It bundles core Kubernetes components such as etcd, CoreDNS, kube-proxy and the scheduler. The mirrors apply to node image pulls after setup. Docker builds, host-side commands and Helm chart downloads use their own connections.

To see the caches and inspect a pull, run the following with the default cluster name.

```sh
docker ps --filter label=agenty.cache.upstream
docker logs --tail 10 agenty-cache-quay-io
docker exec agenty-worker curl -fsS http://agenty-cache-quay-io:5000/v2/_catalog
```

## Build and pull local images

The [registry setup](registry.sh) lets pods pull images pushed to `localhost:5001` from your Mac. Public registries continue to work.

From the directory with your Dockerfile, build and push using the registry address.

```sh
docker build -t localhost:5001/my-app:dev .
docker push localhost:5001/my-app:dev
```

Use the same image reference in your pod or Deployment's container spec.

```yaml
image: localhost:5001/my-app:dev
imagePullPolicy: Always
```

When you push a new build under `:dev`, recreate the pod or restart the Deployment so Kubernetes pulls the new build.

## Route HTTP to a Service

The [local Envoy Gateway](gateway.yaml) accepts HTTPRoutes from all namespaces. Apply an `HTTPRoute` like this in the namespace of your Service, replacing `my-app` and `80` with the Service name and port. Save this example as `my-route.yaml`. It routes requests under `/my-app` and preserves the prefix.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: my-app
spec:
  parentRefs:
    - name: local
      namespace: envoy-gateway-system
      sectionName: http
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /my-app
      backendRefs:
        - name: my-app
          port: 80
```

```sh
kubectl apply -f my-route.yaml
curl http://127.0.0.1:8080/my-app
```

## Shared login with Dex

`make kind_create` installs the [Dex chart](dex/) as a separate Helm release named `dex` in the `dex` namespace. `make dex_apply` installs or updates it on an existing cluster without deploying Agenty. The shared issuer retains the original `/agenty-idp` path so existing Agenty users keep their session ownership. See the [discovery document](http://127.0.0.1:8080/agenty-idp/.well-known/openid-configuration) for the default port.

Use these public test accounts only on a trusted local cluster. Enter the short username in Dex's email field.

| Username | Password | Groups |
| --- | --- | --- |
| `test1` | `password1` | `developers`, `team-a` |
| `test2` | `password2` | `developers`, `team-b` |

The [chart values](dex/values.yaml) define user IDs, bcrypt password hashes, group memberships and OAuth clients. To register another application, add an entry under `clients` with its client ID, display name and exact callback path. For example, add the following alongside `agenty` and rerun `make dex_apply`.

```yaml
clients:
  dashboard:
    name: Dashboard
    callbackPath: /dashboard/auth/callback
```

The chart generates a separate `dex-client-<id>` Secret per client and reuses it on upgrades. Give each application only its own `client-secret` key. The browser uses the gateway origin and the actual published port. A pod can reach the same provider at `http://dex.dex.svc:5556/agenty-idp`. Validate tokens against the public issuer. Dex keeps signing keys and authorization codes in memory, so a restart can interrupt an in-progress login.

## Monitoring and alert routing

Open [Prometheus](http://127.0.0.1:8080/prometheus/) or [Alertmanager](http://127.0.0.1:8080/alertmanager/) through Envoy. For a custom port, use the URLs printed by Make. Both dashboards and APIs are unauthenticated. Keep them local.

The monitoring stack runs in the `monitoring` namespace. Choose the target that matches your edit.

| Target | What it does |
| --- | --- |
| `make alertmanager_check` | Runs `amtool check-config` in Docker against [alertmanager.yml](monitoring/alertmanager.yml). Checks syntax and receiver references offline, without a cluster or notifications. |
| `make alertmanager_apply` | Validates the file and updates the existing cluster's `alertmanager-config` ConfigMap. The sidecar reloads it in place once Kubernetes projects the changed file. |
| `make monitoring_apply` | Reapplies Envoy and the monitoring stack, including [Helm values and alert rules](monitoring/values.yaml) and the Alertmanager configuration. |

Allow a minute or two for a routing change to appear on the [Alertmanager status page](http://127.0.0.1:8080/alertmanager/#/status). The default `local` receiver keeps alerts visible without sending external notifications. Keep secrets and private webhook URLs out of the tracked routing file and ConfigMap.

The included `AgentyCoordinatorUnavailable` rule covers an existing coordinator Deployment with no available replicas for two minutes. See [Agenty metrics](../agenty/docs/METRICS.md) for application queries and scrape configuration.

## Container logs

Open [Kibana Discover](http://127.0.0.1:8080/kibana/app/discover) to browse container logs. Select the `logs-kubernetes-kind` data view and adjust the time range. To filter by namespace and message, try this KQL query.

```kql
kubernetes.pod_namespace : "kube-system" and message : "error"
```

Envoy serves [Kibana](http://127.0.0.1:8080/kibana/) under `/kibana`. For a custom port, use the URL printed by Make. Elasticsearch is internal to the cluster. Kibana has no login and includes administrative tools, so keep it on a trusted local cluster.

Cluster creation installs [Elasticsearch](logging/elasticsearch/), [Kibana](logging/kibana/), [Vector](logging/vector.yaml) and the [Prometheus exporter](logging/exporter.yaml) in the `logging` namespace. Use `make logging_apply` to reapply Envoy and logging. Make generates a `kibana-encryption` Secret once per cluster for encrypted saved objects. The [setup script](logging/configure-kibana.sh) creates the data view on first use and preserves edits on subsequent runs.

Vector runs on every node, including the control plane. It reads container stdout and stderr from `/var/log/pods`, excludes its own pods and keeps checkpoints in `/var/lib/vector` on each node. Elasticsearch stores the `logs-kubernetes-kind` data stream on a 5 GiB claim. The [index template](logging/template.json) sets two-day retention. Cleanup runs after backing indices roll over, so older messages can remain visible.

To query the Elasticsearch API directly, run `kubectl -n logging port-forward svc/elasticsearch 9200:9200` and use `http://127.0.0.1:9200` while the command is running.

Prometheus discovers the exporter's annotated Service and scrapes its internal `/metrics` endpoint. Run these queries individually in [Prometheus](http://127.0.0.1:8080/prometheus/query).

| Query | What to check |
| --- | --- |
| `up{service="elasticsearch-exporter"}` | A value of 1 means the exporter is reachable. |
| `elasticsearch_cluster_health_status == 1` | The `color` label gives the current cluster health. |
| `sum(rate(elasticsearch_indices_indexing_index_total[5m]))` | Indexing operations per second across the cluster. |

## Remove a cluster

**`make kind_destroy` deletes the selected cluster and its local volumes**, including sessions, monitoring data, indexed logs and Vector checkpoints. The writable registry, public image caches and their Docker volumes survive. Clusters using the same registry port share local builds.
