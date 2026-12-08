# Local Kubernetes cluster

Install Docker Desktop, kind v0.27 or newer, kubectl, and Helm. Start Docker Desktop, then run `make kind_create` to create the `agenty` cluster, start a local image registry, and install Envoy Gateway. The cluster has one control-plane node and one worker. The Mac's `127.0.0.1:8080` forwards to the worker's Envoy NodePort `30000`.

```sh
make kind_create
kubectl get nodes
```

Cluster startup adds the Kind context to `~/.kube/config` and makes it current. Run `make kind_use_context` to switch back to this cluster later. If your shell sets `KUBECONFIG`, unset it to use `~/.kube/config`.

`make kind_create` can be rerun to finish setup or reapply Envoy. Set `CLUSTER_NAME` to choose a separate cluster and `HTTP_PORT` to change the Mac port. The port and host directory are set when kind creates the worker. To change them on an existing cluster, create a cluster with a different name or delete and recreate it. `make kind_destroy` deletes the cluster and its Kubernetes resources.

## Build and pull local images

`make kind_create` starts the registry on `localhost:5001` and configures each kind node to pull from it. Public images continue to pull from their usual registries.

From the directory with your Dockerfile, build and push using the registry address:

```sh
docker build -t localhost:5001/my-app:dev .
docker push localhost:5001/my-app:dev
```

Use the same image reference in your pod or Deployment's container spec:

```yaml
image: localhost:5001/my-app:dev
imagePullPolicy: Always
```

When you push a new build under `:dev`, recreate the pod or restart the Deployment so Kubernetes pulls the new build. Set `REGISTRY_PORT` on `make kind_create` if you need another host port, and use that port in your image tags. Clusters using the same registry port share its images. The registry and its Docker volume persist across `make kind_destroy`, so the images are available when you recreate the cluster.

## Run an interactive agent worker

Run `make worker_push` to publish `localhost:5001/agenty-worker:dev`. Set `AGENT_PROVIDER` to `claude` or `codex`. The worker streams events to the orchestrator and accepts messages, approval decisions, and interrupts over its internal HTTP API. See the [worker setup and API](agenty/worker/README.md).

## Deploy the example Python server

`make python_server_install` starts kind if needed, builds the image from `apps/python-server`, pushes it to the local registry, and installs or upgrades the Helm release. Each invocation uses a fresh image tag so Helm rolls out a new build. The chart creates a Deployment, a Service, and an `HTTPRoute` through Envoy.

```sh
make python_server_install
curl --fail http://127.0.0.1:8080/python-server
curl --fail http://127.0.0.1:8080/python-server/healthz
```

The Python app uses the standard library. It serves a JSON greeting at `/` and a health response at `/healthz`. Envoy strips the `/python-server` prefix before forwarding requests.

To uninstall just the example release:

```sh
helm uninstall python-server --kubeconfig kind/.kubeconfig-agenty --namespace default
```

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

## Mount a Mac directory into a pod

Pass an existing absolute path that Docker Desktop can access through its file-sharing settings. The example creates an empty directory under your home directory.

```sh
mkdir -p "$HOME/agenty-data"
make kind_create HOST_DIR="$HOME/agenty-data"
```

kind bind-mounts the Mac directory at `/mnt/host` on the worker. A pod uses a `hostPath` volume to mount that worker path and a `nodeSelector` to land on the worker. This pod mounts it read-only at `/data`. If you need write access, remove `readOnly: true` and ensure the container user has permission to write to the Mac directory.

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: read-mac-files
spec:
  nodeSelector:
    agenty.local/worker: "true"
  containers:
    - name: reader
      image: busybox:1.37
      command: ["sleep", "3600"]
      volumeMounts:
        - name: mac-files
          mountPath: /data
          readOnly: true
  volumes:
    - name: mac-files
      hostPath:
        path: /mnt/host
        type: Directory
```
