#!/usr/bin/env bash
# Experimento completo de UN diseño, desde cualquier ordenador con el proyecto compilado.
#
#   scripts/experiment.sh <a|b> <run-id> [ids=1-100] [concurrencias=1,4,16,32]
#
# Antes: el clúster del diseño arrancado (scripts/node.sh en cada nodo), deploy/cluster.env con
# GATEWAY_URL y WORKER_URL, el corpus de referencia en cache/ (python3 scripts/fetch_books.py)
# y, en cada nodo, el monitor de recursos (scripts/monitor.py) apuntando a results/<run-id>/.
#
# Pasos (todo queda en results/<run-id>/ con el run id en cada fila):
#   1. foto del clúster (hosts, workers, roles, hilos, datos de cada nodo)
#   2. pipeline: vacía el clúster, ingiere los libros y mide ingesta e indexación
#   3. verify: respuestas de cada instancia, sha256 de los libros e índice frente a lo esperado
#   4. load: carga de búsquedas a cada concurrencia (DURATION s, WARMUP s de calentamiento)
#   5. freshness: tiempo desde que se publica un libro hasta que lo devuelve cada instancia
#   6. foto final y línea de tiempo del enrutado del gateway
# Variables: DURATION (30), WARMUP (5), FRESH_REPEAT (5), CORPUS (cache).
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ -f deploy/cluster.env ] && load_env_file deploy/cluster.env
d=${1:?diseño a o b}; run=${2:?run id}; ids=${3:-1-100}; conc=${4:-1,4,16,32}
GW=${GATEWAY_URL:?falta GATEWAY_URL}; WK=${WORKER_URL:?falta WORKER_URL}; CORPUS=${CORPUS:-cache}
OUT=results/$run
[ ! -f "$OUT/run.csv" ] || [ -n "${FORCE:-}" ] || die "$OUT ya existe: usa otro run id (o FORCE=1 para repetirlo)"
mkdir -p "$OUT"
D=$(upper "$d")
check_design "$GW" "$D"; check_design "$WK" "$D"
T="java -Dstdout.encoding=UTF-8 -jar tools/target/tools.jar"
EXP=results/expected_${ids//[^0-9]/_}.json
start=$(now_ms)
echo "== $run: diseño $D, libros $ids, concurrencias $conc"

$T snapshot --gateway "$GW" --worker "$WK" --out "$OUT/cluster_before.json"
$T pipeline --worker "$WK" --ids "$ids" --reset --run-id "$run" --out "$OUT"
[ -f "$EXP" ] || $T expected --corpus "$CORPUS" --ids "$ids" --out "$EXP"
$T verify --gateway "$GW" --worker "$WK" --expected "$EXP" --corpus "$CORPUS" --run-id "$run" --out "$OUT" \
  || echo "AVISO: la verificación ha encontrado diferencias (ver $OUT/verify_$run.json)"
$T load --gateway "$GW" --concurrency "$conc" --duration "${DURATION:-30}" --warmup "${WARMUP:-5}" --run-id "$run" --out "$OUT"
$T freshness --gateway "$GW" --worker "$WK" --repeat "${FRESH_REPEAT:-5}" --run-id "$run" --out "$OUT"
$T snapshot --gateway "$GW" --worker "$WK" --out "$OUT/cluster_after.json"
curl -s "$GW/gateway/routing?since=$start" > "$OUT/routing.json"
# inicio y fin del run: sirven para recortar los ficheros de recursos de cada ordenador
echo "run_id,design,ids,concurrency,duration_s,warmup_s,started_at,finished_at,gateway,worker" > "$OUT/run.csv"
echo "$run,$D,\"$ids\",\"$conc\",${DURATION:-30},${WARMUP:-5},$start,$(now_ms),$GW,$WK" >> "$OUT/run.csv"
echo "== Resultados en $OUT"
