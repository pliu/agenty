#!/bin/sh
set -eu

cluster_name=$1
registry_port=$2
kubeconfig=$3

case "$registry_port" in
    ''|0*|*[!0-9]*) echo 'REGISTRY_PORT must be an integer from 1 to 65535' >&2; exit 1;;
esac
if [ "${#registry_port}" -gt 5 ] || [ "$registry_port" -gt 65535 ]; then
    echo 'REGISTRY_PORT must be an integer from 1 to 65535' >&2
    exit 1
fi

registry_name="agenty-registry-$registry_port"
registry_address="localhost:$registry_port"
registry_config="/etc/containerd/certs.d/$registry_address"

if docker container inspect "$registry_name" >/dev/null 2>&1; then
    if [ "$(docker container inspect -f '{{.State.Running}}' "$registry_name")" != true ]; then
        docker start "$registry_name"
    fi
else
    docker run -d --restart unless-stopped --name "$registry_name" \
        --publish "127.0.0.1:$registry_port:5000" \
        --volume "$registry_name:/var/lib/registry" docker.io/library/registry:3
fi

if [ "$(docker container inspect -f '{{json .NetworkSettings.Networks.kind}}' "$registry_name")" = null ]; then
    docker network connect kind "$registry_name"
fi

# Add a containerd alias for this registry address on each node.
nodes=$(kind get nodes --name "$cluster_name")
for node in $nodes; do
    docker exec "$node" mkdir -p "$registry_config"
    printf '[host."http://%s:5000"]\n' "$registry_name" |
        docker exec -i "$node" tee "$registry_config/hosts.toml" >/dev/null
done

kubectl --kubeconfig "$kubeconfig" apply -f - <<EOF
apiVersion: v1
kind: ConfigMap
metadata:
  name: local-registry-hosting
  namespace: kube-public
data:
  localRegistryHosting.v1: |
    host: "$registry_address"
    help: "https://kind.sigs.k8s.io/docs/user/local-registry/"
EOF
