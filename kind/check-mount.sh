#!/bin/sh
set -eu

# Docker Desktop may report the Mac path with a Linux VM prefix.
actual=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/mnt/codex"}}{{.Source}}{{end}}{{end}}' "$1")
expected=${CODEX_HOST_DIR%/}
if [ "$CODEX_HOST_DIR" = / ]; then expected=/; fi
if [ "$actual" = "$expected" ] || { [ -n "$expected" ] && [ "$actual" = "/host_mnt$expected" ]; }; then
    exit 0
fi
printf 'Existing /mnt/codex source is "%s", requested "%s". Recreate kind or select a different CLUSTER_NAME.\n' \
    "${actual:-disabled}" "${expected:-disabled}" >&2
exit 1
