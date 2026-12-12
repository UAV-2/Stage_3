#!/usr/bin/env bash
# Vista en directo de ESTE nodo, una línea por segundo: si su worker está vivo, cuántos miembros
# ve en el clúster, cuántos libros ha ingerido e indexado y cuántos son buscables. Pensada para el
# vídeo y las pruebas de caídas. Ctrl+C para salir.
#   bash scripts/watch_node.sh [nombre-del-nodo] [puerto=8081]
set -uo pipefail
name=${1:-$(hostname | cut -d. -f1)}; port=${2:-8081}
num() { printf '%s' "$1" | grep -o "\"$2\":[0-9]*" | sed -n "${3:-1}p" | cut -d: -f2; }
while true; do
  s=$(curl -s --max-time 1 "${WORKER:-http://127.0.0.1:$port}/status" || true)
  if [ -n "$s" ]; then
    d=$(printf '%s' "$s" | grep -o '"design":"[AB]"' | head -n 1 | cut -d'"' -f4)
    printf '%s  %s  EN MARCHA  diseño %s | miembros %s | ingeridos %s | indexados %s | buscables %s\n' \
      "$(date +%H:%M:%S)" "$name" "$d" "$(num "$s" cluster_members)" "$(num "$s" tasks_done 1)" \
      "$(num "$s" tasks_done 2)" "$(num "$s" books_searchable)"
  else
    printf '%s  %s  *** WORKER CAIDO ***\n' "$(date +%H:%M:%S)" "$name"
  fi
  sleep 1
done
