# Local Kubernetes cluster

Install Docker Desktop, kind v0.27 or newer, kubectl, and Helm. Start Docker Desktop, then run `make kind_create` to create the `agenty` cluster, start a local image registry, and install Envoy Gateway. The cluster has one control-plane node and one worker. The Mac's `127.0.0.1:8080` forwards to the worker's Envoy NodePort `30000`.

```sh
make kind_create
kubectl --kubeconfig kind/.kubeconfig-agenty get nodes
```

`make kind_create` can be rerun to finish setup or reapply Envoy. Set `CLUSTER_NAME` to choose a separate cluster and `HTTP_PORT` to change the Mac port. The port and host directory are set when kind creates the worker. To change them on an existing cluster, create a cluster with a different name or delete and recreate it. `make kind_destroy` deletes the cluster and its Kubernetes resources.

## Build and pull local images

`make kind_create` starts the registry on `localhost:5001`, configures each kind node to pull from it, and builds and pushes each image defined by `images/<name>/Dockerfile`. The build context is `images/<name>`, and the published image is `localhost:5001/<name>:dev`. Use a lowercase Docker repository name for `<name>`. `make images_push` rebuilds and pushes those images without reinstalling Envoy. Public images continue to pull from their usual registries.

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

## Try the Claude Code and Codex image

`images/agent-tools/Dockerfile` packages the latest Claude Code and Codex CLI published to npm, plus Git and ripgrep. The image runs as a non-root user from `/workspace`. Provide login credentials at runtime through a Kubernetes Secret.

```sh
make kind_create
kubectl --kubeconfig kind/.kubeconfig-agenty run agent-tools-check \
  --image=localhost:5001/agent-tools:dev --image-pull-policy=Always \
  --restart=Never --rm -i --command -- bash -c 'claude --version && codex --version'
```

Set `IMAGE_TAG` to publish the images under a different tag. Recreate pods using the `:dev` tag after a push so they pick up the new image.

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
