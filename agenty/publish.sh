#!/bin/sh
set -eu

# Keep mutable development tags local. A release references a content-
# addressed build tag so publishing cannot change an installed release.
image=$1
context=$2
shift 2
docker build "$@" --tag "$image" "$context"
id=$(docker image inspect --format '{{.Id}}' "$image")
case "$id" in sha256:?*) ;; *) echo "Missing image ID" >&2; exit 1;; esac
ref="${image%:*}:build-${id#sha256:}"
docker tag "$id" "$ref"
docker push "$ref"
file="agenty/.images/$image"
mkdir -p "$(dirname "$file")"
printf '%s\n' "$ref" > "$file.tmp.$$"
mv "$file.tmp.$$" "$file"
