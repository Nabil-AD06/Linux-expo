#!/bin/bash
: "${PROJECT_NAME:?PROJECT_NAME manquant}"
: "${AGENT_HOST:?AGENT_HOST manquant}"
: "${COLLECTOR_TOKEN:?COLLECTOR_TOKEN manquant}"

trap 'kill $(jobs -p) 2>/dev/null; exit 0' TERM INT

node_exporter --path.rootfs=/host --path.procfs=/host/proc \
  --path.sysfs=/host/sys --web.listen-address=127.0.0.1:9100 &

/opt/fluent-bit/bin/fluent-bit -c /fluent-bit/etc/fluent-bit.conf &

sleep 3
python -u /app/collector/collector.py &

# Si un processus s'arrete, le conteneur s'arrete et Docker le redemarre
wait -n
kill $(jobs -p) 2>/dev/null
exit 1