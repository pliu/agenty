# Agenty

Run interactive and one-shot Claude Code or Codex sessions in a local Kubernetes cluster. The browser UI manages workers, approvals, and follow-up prompts. Each session has its own persistent workspace and transcript.

[Architecture](ARCHITECTURE.md) · [Scaling proposal](agenty/SCALING.md) · [Module guide and tests](agenty/MODULES.md) · [Coordinator API](agenty/orchestrator/README.md) · [Worker API](agenty/worker/README.md)

## Quick start

Install Docker Desktop, kind v0.27 or newer, kubectl and Helm. Start Docker Desktop. Follow the [credential setup](agenty/orchestrator/README.md#install-in-kind) before installing. The chart requires a Claude credential. Codex workers also need a file-based Codex login.

```sh
make coordinator_install
```

This creates or reuses the kind cluster, makes it the current kubectl context, configures Envoy, the registry and monitoring, builds and pushes both images, and installs the chart. Open [Agenty](http://127.0.0.1:8080/agenty/) at the default port. The UI and API are unauthenticated. Keep this deployment local.

Choose **Interactive** to keep a worker running for multiple turns. Choose **One-shot** to release it after each turn. The sidebar and session header show the [estimated cumulative USD cost](agenty/METRICS.md#session-cost) of reported turns, including for stopped sessions. Stop retains the session volume. Delete removes the session and its saved files.

## Run the cluster separately

Run `make kind_create` to create the `agenty` cluster, start a local image registry, and install Envoy Gateway, Prometheus and Alertmanager. The cluster has one control-plane node and one worker. The Mac's `127.0.0.1:8080` forwards to the worker's Envoy NodePort `30000`.

```sh
make kind_create
kubectl get nodes
```

Cluster startup adds the Kind context to `~/.kube/config` and makes it current. Run `make kind_use_context` to switch back to this cluster later. If your shell sets `KUBECONFIG`, unset it to use `~/.kube/config`.

`make kind_create` can be rerun to finish setup or reapply Envoy and monitoring. Set `CLUSTER_NAME` to choose a separate cluster and `HTTP_PORT` to change the Mac port. The port and host directory are set when kind creates the worker. To change them on an existing cluster, create a cluster with a different name or delete and recreate it. `make kind_destroy` deletes the cluster and its Kubernetes resources.

## Monitoring and alert routing

Prometheus, kube-state-metrics and Alertmanager run in the `monitoring` namespace. The commands below use the default `agenty` cluster. For a different cluster, pass `CLUSTER_NAME=<name>` to the apply targets. Make uses the cluster-specific kubeconfig, independently of the current kubectl context.

Edit [alertmanager.yml](kind/monitoring/alertmanager.yml) to change receivers, grouping and routing. The default `local` receiver keeps alerts visible in Alertmanager without sending notifications. Keep credentials and private webhook URLs out of this file. It is tracked in Git and published in a ConfigMap.

```sh
make alertmanager_check
make alertmanager_apply
```

The first command runs `amtool check-config` in Docker. It checks the YAML and routing configuration locally, including references to undefined receivers. It needs no cluster and sends no notifications. The second command repeats validation before updating the `alertmanager-config` ConfigMap. Kubernetes projects it into the pod and the reload sidecar applies the new routing in place. This can take a minute or two after Make returns. Saving a local edit alone has no effect.

Edit [values.yaml](kind/monitoring/values.yaml) for Prometheus settings and alert rules, then run `make monitoring_apply`. This also reapplies the routing file. The included `AgentyCoordinatorUnavailable` rule checks for an existing coordinator Deployment with no available replicas for two minutes.

Envoy serves [Prometheus](http://127.0.0.1:8080/prometheus/) and [Alertmanager](http://127.0.0.1:8080/alertmanager/) through two HTTPRoutes on the same local port as Agenty. If you chose a different `HTTP_PORT`, use the URLs printed by Make. The monitoring UIs and APIs are unauthenticated. The [Alertmanager status page](http://127.0.0.1:8080/alertmanager/#/status) shows the active configuration.

Monitoring data uses cluster-local volumes and is cleared by `make kind_destroy`.

### Agenty metrics

The coordinator Service advertises `/metrics` to Prometheus. Run `make coordinator_install` to build and deploy both components. Existing workers pick up reporting the next time they start. The metrics endpoint and worker reporting endpoint stay internal to the cluster.

Try these queries in [Prometheus](http://127.0.0.1:8080/prometheus/query) after a few turns. See the [metric reference](agenty/METRICS.md) for timing, token categories, and limits.

```promql
sum by (provider, mode, state) (agenty_sessions)
sum by (provider, model, mode, outcome) (agenty_turns_total)
sum by (provider, model, type) (agenty_tokens_total)
```

## Build and pull local images

`make kind_create` starts the registry on `localhost:5001` and configures each kind node to pull from it. Public images continue to pull from their usual registries.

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

When you push a new build under `:dev`, recreate the pod or restart the Deployment so Kubernetes pulls the new build. Set `REGISTRY_PORT` on `make kind_create` if you need another host port, and use that port in your image tags. Clusters using the same registry port share its images. The registry and its Docker volume persist across `make kind_destroy`, so the images are available when you recreate the cluster.

## Run an agent worker

Run `make worker_push` to publish `localhost:5001/agenty-worker:dev`. Set `AGENT_PROVIDER` to `claude` or `codex`. The worker streams events to the orchestrator and accepts messages, approval decisions, and interrupts over its internal HTTP API. See the [worker setup and API](agenty/worker/README.md).

Run `make coordinator_install` to build both images and install the coordinator and browser UI behind Envoy. See [coordinator setup](agenty/orchestrator/README.md) for credentials and cluster mounts.

## Route HTTP to a Service

Envoy Gateway uses the Kubernetes Gateway API. Apply an `HTTPRoute` like this in the namespace of your Service, replacing `my-app` and `80` with the Service name and port. This example routes all paths to that Service.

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
    - backendRefs:
        - name: my-app
          port: 80
```

```sh
kubectl --kubeconfig kind/.kubeconfig-agenty apply -f my-route.yaml
curl http://127.0.0.1:8080/
```

## Make a Codex profile available to kind

By default, `make kind_create` mounts `~/.codex` at `/mnt/codex` on the kind worker node. Set `CODEX_HOST_DIR` to use a different profile directory or set `CODEX_HOST_DIR=` to disable this mount. Kind cluster creation creates the directory if needed.

```sh
make kind_create CODEX_HOST_DIR="$HOME/.codex-kind"
```

Sign in with file-based credentials for the selected profile. The coordinator mounts only `auth.json` read-only in a setup container. It copies the current access credential into a private `CODEX_HOME`. Refresh the login on the Mac and start a new worker when it expires.

The mount is set when kind creates the node. To use a different profile directory on an existing cluster, use a new cluster name or recreate the cluster.
