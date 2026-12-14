#!/bin/sh
set -eu
# Resolve an existing development tag once when upgrading a legacy release.
image=$1
registry=${image%%/*}
repository=${image#*/}
headers=$(curl -fsSI -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json' \
    "http://$registry/v2/${repository%:*}/manifests/${repository##*:}")
digest=$(printf '%s\n' "$headers" | tr -d '\r' | awk 'tolower($1)=="docker-content-digest:" {print $2}')
case "$digest" in sha256:?*) ;; *) echo "Could not resolve $image" >&2; exit 1;; esac
printf '%s@%s\n' "${image%:*}" "$digest"
