#!/usr/bin/env bash
# Panel en directo del clúster, pensado para grabar el vídeo: estado de cada worker, su estado en
# el grupo de enrutado del gateway y las últimas líneas de la prueba que se esté ejecutando
# (el results/*.console.log más reciente, o el fichero que se indique). Ctrl+C para salir.
#   bash scripts/dashboard.sh [fichero-de-log]
# Los nodos salen de NODE_NAMES en deploy/cluster.env ("ip=nombre,ip=nombre,...").
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ -f deploy/cluster.env ] && load_env_file deploy/cluster.env
GW=${GATEWAY_URL:-http://127.0.0.1:8080}
GW_HOST=$(printf '%s' "$GW" | sed -E 's#^[a-z]+://##; s#[:/].*$##')
PORT=${WORKER_PORT:-8081}
NODES=${NODE_NAMES:-127.0.0.1=local}
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
G=$'\e[32m'; R=$'\e[1;31m'; Y=$'\e[33m'; B=$'\e[1m'; D=$'\e[2m'; N=$'\e[0m'
num() { grep -o "\"$2\":[0-9]*" "$1" | sed -n "${3:-1}p" | cut -d: -f2; }

while true; do
  for pair in $(echo "$NODES" | tr ',' ' '); do
    ip=${pair%%=*}
    (curl -s --max-time 1 "http://$ip:$PORT/status" > "$tmp/$ip" 2>/dev/null || : > "$tmp/$ip") &
  done
  (curl -s --max-time 1 "$GW/gateway/pool" > "$tmp/pool" 2>/dev/null || : > "$tmp/pool") &
  wait

  ready=$(grep -o '"routing_pool":\[[^]]*\]' "$tmp/pool" | grep -o '"[^",]*"' | grep -vc routing_pool)
  buf="${B} STAGE 3 · UAV-2 (ULPGC) · motor de búsqueda distribuido        $(date +%H:%M:%S)${N}"$'\n\n'
  buf+="${D} NODO  IP                ESTADO        DISENO  MIEMBROS  INGERIDOS  INDEXADOS  BUSCABLES  GATEWAY${N}"$'\n'
  for pair in $(echo "$NODES" | tr ',' ' '); do
    ip=${pair%%=*}; name=${pair#*=}; f="$tmp/$ip"
    gw=$(grep -o "\"host\":\"$ip\",\"url\":\"[^\"]*\",\"state\":\"[A-Z_]*\"" "$tmp/pool" | head -n 1 | sed 's/.*"state":"//; s/"$//')
    if [ -s "$f" ]; then
      design=$(grep -o '"design":"[AB]"' "$f" | head -n 1 | cut -d'"' -f4)
      printf -v row ' %-5s %-17s %s%-13s%s %-7s %-9s %-10s %-10s %-10s ' "$name" "$ip" "$G" "EN MARCHA" "$N" \
        "$design" "$(num "$f" cluster_members)" "$(num "$f" tasks_done 1)" "$(num "$f" tasks_done 2)" "$(num "$f" books_searchable)"
      case "$gw" in READY) row+="${G}READY${N}";; "") row+="${Y}(aún no)${N}";; *) row+="${Y}${gw}${N}";; esac
    elif [ "$ip" = "$GW_HOST" ]; then
      printf -v row ' %-5s %-17s %s%-13s%s %s' "$name" "$ip" "$B" "GATEWAY" "$N" "control, gateway y carga de pruebas"
    else
      printf -v row ' %-5s %-17s %s%-13s%s %s' "$name" "$ip" "$R" "*** CAIDO ***" "$N" "${gw:+gateway: $gw}"
    fi
    buf+="$row"$'\n'
  done
  if [ -s "$tmp/pool" ]; then
    buf+=$'\n'"${B} Gateway ($GW): ${ready:-0} workers listos para recibir búsquedas${N}"$'\n'
  else
    buf+=$'\n'"${R} Gateway ($GW): sin respuesta${N}"$'\n'
  fi

  log=${1:-$(ls -t results/*.console.log 2>/dev/null | head -n 1)}
  if [ -n "$log" ] && [ -f "$log" ]; then
    buf+=$'\n'"${D} ── $(basename "$log") (últimas líneas) ──${N}"$'\n'
    buf+="$(tail -n 15 "$log" | tr -d '\r' | cut -c1-124)"$'\n'
  fi
  printf '\e[H\e[2J%s' "$buf"
  sleep 1
done
