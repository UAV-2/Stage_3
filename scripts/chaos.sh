#!/usr/bin/env bash
# Experimento de caídas con carga, desde el ordenador de control.
#
#   bash scripts/chaos.sh <a|b> <run-id> [segundos=120] [ids-base=1-60] [ids-nuevos=61-100]
#
#   1. vacía el clúster e ingiere los libros base (estado de partida igual en cada ejecución);
#   2. lanza carga continua de búsquedas (CLIENTS=8) y, a la vez, la ingesta de libros nuevos;
#   3. a los FAULT_AT s (30) provoca el fallo:
#        - CRASH_NODES="192.168.1.13,192.168.1.14": tumba de golpe el worker de esos ordenadores
#          (POST /admin/crash: el proceso muere sin despedirse, como con kill -9);
#        - o CRASH_CMD: cualquier comando (por ejemplo por ssh) que provoque el fallo;
#        - si no hay ninguno, avisa para que alguien lo haga a mano en el nodo elegido;
#   4. a los RESTORE_AT s (75) lo restaura con RESTORE_CMD o avisa para hacerlo a mano
#      (bash scripts/node.sh start-worker <a|b> en el ordenador caído);
#   5. al acabar comprueba la integridad (verify) y guarda la línea de tiempo del gateway.
#
# La hora de cada acción se apunta en results/<run-id>/faults.csv. Las búsquedas segundo a
# segundo están en search_timeline.csv y cada petición, con su instancia, en search_requests.csv.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ -f deploy/cluster.env ] && load_env_file deploy/cluster.env
d=${1:?diseño a o b}; run=${2:?run id}; secs=${3:-120}; base=${4:-1-60}; new=${5:-61-100}
GW=${GATEWAY_URL:?falta GATEWAY_URL}; WK=${WORKER_URL:?falta WORKER_URL}; CORPUS=${CORPUS:-cache}
FAULT_AT=${FAULT_AT:-30}; RESTORE_AT=${RESTORE_AT:-75}
D=$(upper "$d")
OUT=results/$run
[ ! -f "$OUT/faults.csv" ] || [ -n "${FORCE:-}" ] || die "$OUT ya existe: usa otro run id (o FORCE=1 para repetirlo)"
mkdir -p "$OUT"
T="java -Dstdout.encoding=UTF-8 -jar tools/target/tools.jar"
mark() { [ -f "$OUT/faults.csv" ] || echo "epoch_ms,run_id,event" > "$OUT/faults.csv"; echo "$(now_ms),$run,$1" >> "$OUT/faults.csv"; echo ">> $1"; }
shout() { printf '\a\n========================================\n  %s\n========================================\n\a' "$1"; }

check_design "$GW" "$D"; check_design "$WK" "$D"
wk_hp=${WK#*//}; wk_hp=${wk_hp%%/*}
for n in $(echo "${CRASH_NODES:-}" | tr ',' ' '); do
  case $n in *:*) ;; *) n=$n:8081 ;; esac
  [ "$n" != "$wk_hp" ] || die "CRASH_NODES incluye el worker de WORKER_URL ($WK): elige otro"
done
ready=$(curl -s "$GW/gateway/pool" | grep -o '"routing_pool":\[[^]]*\]' | grep -o '"[^",]*"' | grep -vc routing_pool || true)
[ "$ready" -ge 2 ] || die "hacen falta al menos 2 instancias de búsqueda listas (hay $ready)"
echo "== $run: diseño $D, $ready instancias listas, fallo a los ${FAULT_AT}s, restauración a los ${RESTORE_AT}s"

$T pipeline --worker "$WK" --ids "$base" --reset --run-id "$run-base" --out "$OUT"
$T snapshot --gateway "$GW" --worker "$WK" --out "$OUT/cluster_before.json"
start=$(now_ms); mark "start load=${CLIENTS:-8} clients ${secs}s, ingest $new"
$T load --gateway "$GW" --concurrency "${CLIENTS:-8}" --duration "$secs" --warmup 0 --raw --run-id "$run" --out "$OUT" > "$OUT/load.log" 2>&1 &
LOAD=$!
$T pipeline --worker "$WK" --ids "$new" --run-id "$run-during" --out "$OUT" --timeout-s $((secs * 3)) > "$OUT/pipeline_during.log" 2>&1 &
PIPE=$!

sleep "$FAULT_AT"
if [ -n "${CRASH_NODES:-}" ]; then
  mark "fault: crash $CRASH_NODES"
  for n in $(echo "$CRASH_NODES" | tr ',' ' '); do
    case $n in *:*) ;; *) n=$n:8081 ;; esac
    curl -s --max-time 3 -X POST "http://$n/admin/crash?confirm=yes" > /dev/null || mark "crash $n: no responde"
  done
  shout "CAÍDA: $CRASH_NODES. NO toques nada hasta que se pida restaurar."
elif [ -n "${CRASH_CMD:-}" ]; then mark "fault: $CRASH_CMD"; bash -c "$CRASH_CMD" || mark "fault command failed"
else mark "fault: a mano"; shout "TUMBA AHORA el nodo elegido: bash scripts/node.sh crash worker"; fi
sleep $((RESTORE_AT - FAULT_AT))
if [ -n "${RESTORE_CMD:-}" ]; then mark "restore: $RESTORE_CMD"; bash -c "$RESTORE_CMD" || mark "restore command failed"
else mark "restore: a mano"; shout "RESTAURA AHORA en ${CRASH_NODES:-el nodo caído}: bash scripts/node.sh start-worker $d"; fi

wait $LOAD || true; mark "load finished"
wait $PIPE || mark "ingestion during the fault did not finish in time"
mark "ingestion finished"
tail -n 2 "$OUT/load.log"
EXP=results/expected_${base//[^0-9]/_}_${new//[^0-9]/_}.json
[ -f "$EXP" ] || $T expected --corpus "$CORPUS" --ids "$base,$new" --out "$EXP"
$T verify --gateway "$GW" --worker "$WK" --expected "$EXP" --corpus "$CORPUS" --run-id "$run" --out "$OUT" \
  || echo "AVISO: la verificación ha encontrado diferencias (ver $OUT/verify_$run.json)"
$T snapshot --gateway "$GW" --worker "$WK" --out "$OUT/cluster_after.json"
curl -s "$GW/gateway/routing?since=$start" > "$OUT/routing.json"
echo "== Resultados en $OUT (faults.csv, search_timeline.csv, routing.json, tasks_$run-during.csv, verify_$run.json)"
