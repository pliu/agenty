#!/bin/sh
set -eu

kibana=$1
views="$kibana/api/data_views/data_view"

# Preserve any edits to the view on subsequent installs.
status=$(curl -sS --retry 10 --retry-connrefused --retry-delay 2 --max-time 40 \
    -o /dev/null -w '%{http_code}' "$views/logs-kubernetes-kind")
case "$status" in
    200) ;;
    404)
        curl --fail-with-body -sS --max-time 40 \
            -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
            -d '{"data_view":{"id":"logs-kubernetes-kind","title":"logs-kubernetes-kind","timeFieldName":"@timestamp","allowNoIndex":true}}' \
            "$views" > /dev/null
        ;;
    *)
        echo "Kibana data view lookup failed with HTTP $status" >&2
        exit 1
        ;;
esac
printf 'Kibana: %s/\nDiscover: %s/app/discover\n' "$kibana" "$kibana"
