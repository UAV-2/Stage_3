#!/usr/bin/env bash
# Vista en directo, segundo a segundo, del grupo de enrutado del gateway: qué workers están
# listos y el estado de cada uno. Pensada para el vídeo y las pruebas de caídas. Ctrl+C para salir.
#   bash scripts/watch_pool.sh [gateway-url]
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ -f deploy/cluster.env ] && load_env_file deploy/cluster.env
GW=${1:-${GATEWAY_URL:-http://127.0.0.1:8080}}
while true; do
  json=$(curl -s --max-time 1 "$GW/gateway/pool" || true)
  ready=$(printf '%s' "$json" | grep -o '"routing_pool":\[[^]]*\]' | grep -o '"[^",]*"' | grep -vc routing_pool || true)
  states=$(printf '%s' "$json" | grep -o '"worker_id":"[^"]*","host":"[^"]*","url":"[^"]*","state":"[A-Z_]*"' \
           | sed -E 's/"worker_id":"([^"]*)","host":"([^"]*)".*"state":"([A-Z_]*)"/\2=\3/' | tr '\n' ' ')
  for pair in $(echo "${NODE_NAMES:-}" | tr ',' ' '); do  # NODE_NAMES="192.168.1.11=N1,..."
    states=$(printf '%s' "$states" | sed "s/${pair%%=*}=/${pair#*=}=/g")
  done
  printf '%s  listos: %s  |  %s\n' "$(date +%H:%M:%S)" "${ready:-0}" "${states:-gateway sin respuesta}"
  sleep 1
done
