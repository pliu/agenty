#!/bin/sh
# Start one persistent, anonymous pull-through registry per public upstream.
set -eu

nodes=$(kind get nodes --name "$1")
test -n "$nodes" || { echo "No kind nodes found for $1" >&2; exit 1; }

setup_cache() {
    registry=$1
    upstream="https://${2:-$registry}"
    name="agenty-cache-$(printf '%s' "$registry" | tr . -)"
    if docker container inspect "$name" >/dev/null 2>&1; then
        if [ "$(docker inspect -f '{{index .Config.Labels "agenty.cache.upstream"}}' "$name")" != "$upstream" ]; then
            echo "Container $name does not belong to the cache for $upstream" >&2
            exit 1
        fi
        if [ "$(docker inspect -f '{{.State.Running}}' "$name")" != true ]; then
            docker start "$name" >/dev/null
        fi
        if [ "$(docker inspect -f '{{json .NetworkSettings.Networks.kind}}' "$name")" = null ]; then
            docker network connect kind "$name"
        fi
    else
        docker run -d --restart unless-stopped --network kind --name "$name" \
            --label "agenty.cache.upstream=$upstream" \
            --volume "$name:/var/lib/registry" \
            --env "REGISTRY_PROXY_REMOTEURL=$upstream" \
            --env "REGISTRY_PROXY_TRUSTEDREALMS=${3:-[]}" \
            --env REGISTRY_PROXY_TTL=720h \
            --env REGISTRY_PROXY_CACHEWRITETIMEOUT=1h \
            --env REGISTRY_LOG_LEVEL=info \
            --log-opt max-size=10m --log-opt max-file=2 \
            docker.io/library/registry:3.1.4 >/dev/null
    fi

    attempts=0
    until docker exec "$name" wget -q -O /dev/null http://127.0.0.1:5000/v2/ 2>/dev/null; do
        attempts=$((attempts + 1))
        if [ "$attempts" -ge 30 ]; then
            echo "Cache $name did not start. Check docker logs $name" >&2
            exit 1
        fi
        sleep 1
    done

    # Keep the original upstream as containerd's fallback on a mirror failure.
    for node in $nodes; do
        docker exec -i "$node" sh -ec '
            dir=/etc/containerd/certs.d/$1
            mkdir -p "$dir"
            file=$dir/hosts.toml
            if [ -e "$file" ] && ! grep -Fqx "[host.\"http://$2:5000\"]" "$file"; then
                echo "Existing mirror configuration in $file on $(hostname)" >&2
                exit 1
            fi
            cat > "$file.tmp.$$"
            mv "$file.tmp.$$" "$file"
        ' sh "$registry" "$name" <<EOF
server = "$upstream"

[host."http://$name:5000"]
  capabilities = ["pull", "resolve"]
EOF
    done
    echo "$registry -> $name"
}

setup_cache docker.io registry-1.docker.io
setup_cache ghcr.io
setup_cache quay.io
# Elastic issues its anonymous pull tokens from a separate origin.
setup_cache docker.elastic.co docker.elastic.co '["https://docker-auth.elastic.co"]'
setup_cache registry.k8s.io
