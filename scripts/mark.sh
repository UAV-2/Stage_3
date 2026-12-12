#!/usr/bin/env bash
# Apunta un suceso con su hora exacta (para las líneas de tiempo del informe y del vídeo).
#   bash scripts/mark.sh <run-id> "apagado el nodo 192.168.1.12 (worker w2)"
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
run=${1:?run id}; text=${2:?texto}
mkdir -p "results/$run"
f="results/$run/faults.csv"
[ -f "$f" ] || echo "epoch_ms,run_id,event" > "$f"
echo "$(now_ms),$run,$(hostname): $text" >> "$f"
echo "apuntado en $f"
