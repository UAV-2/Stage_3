#!/usr/bin/env bash
# Clúster de PRUEBA en un solo ordenador: N workers y un gateway como procesos separados.
# Sirve para desarrollar y ensayar los experimentos; NO demuestra despliegue en varias
# máquinas (para eso, scripts/node.sh en cada ordenador del laboratorio).
#
#   scripts/local_cluster.sh start <a|b> [n=3] [corpus=cache]   workers en 8081.., Hazelcast en 5701..
#   scripts/local_cluster.sh stop
#   scripts/local_cluster.sh crash <i>                          tumba el worker i (kill -9)
#   scripts/local_cluster.sh restart <a|b> <i> [n=3] [corpus]   lo vuelve a arrancar
# LOCAL_DELAY_MS=1000 imita el ritmo de descarga de Gutenberg (por defecto 0).
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD
. scripts/lib.sh
L=$ROOT/data/local; mkdir -p "$L" logs

start_worker() { # diseño, i, n, corpus
  local d=$1 i=$2 n=$3 corpus=$4 members=""
  for j in $(seq 1 "$n"); do members="$members,127.0.0.1:$((5700 + j))"; done
  WORKER_ID=w$i HOST=127.0.0.1 PORT=$((8080 + i)) HZ_PORT=$((5700 + i)) HZ_MEMBERS=${members#,} HZ_INTERFACE=127.0.0.1 \
    DESIGN=$(upper "$d") DATA_DIR="$L/$d-w$i" SOURCE="local:$corpus" SOURCE_DELAY_MS=${LOCAL_DELAY_MS:-0} \
    nohup java -Xmx1g -Dstdout.encoding=UTF-8 -jar worker/target/worker.jar > "logs/local-$d-w$i.log" 2>&1 &
}


pid_of() { curl -s --max-time 2 "http://127.0.0.1:$1/status" | sed -nE 's/.*"pid":([0-9]+).*/\1/p'; }
kill_port() { # puerto, señal
  local pid; pid=$(pid_of "$1" || true); [ -n "$pid" ] || return 0
  if command -v taskkill >/dev/null 2>&1 && [ "$(uname -o 2>/dev/null)" = "Msys" ]; then taskkill //F //PID "$pid" > /dev/null
  else kill "-$2" "$pid"; fi
  echo "parado :$1 (pid $pid)"
}

cmd=${1:-}; shift || true
case "$cmd" in
  start)
    d=${1:?diseño a o b}; n=${2:-3}; corpus=$(abs_path "${3:-cache}")
    for i in $(seq 1 "$n"); do start_worker "$d" "$i" "$n" "$corpus"; done
    members=""; for j in $(seq 1 "$n"); do members="$members,127.0.0.1:$((5700 + j))"; done
    PORT=8080 DESIGN=$(upper "$d") HZ_MEMBERS=${members#,} LOG_DIR="$ROOT/logs" GATEWAY_ID=gw-local \
      nohup java -Xmx512m -Dstdout.encoding=UTF-8 -jar gateway/target/gateway.jar > "logs/local-$d-gateway.log" 2>&1 &
    for p in $(seq 8081 $((8080 + n))) 8080; do
      curl -s --retry 60 --retry-delay 1 --retry-connrefused -o /dev/null "http://127.0.0.1:$p/status" && echo "  :$p en marcha"
    done
    echo "Clúster local del diseño $(upper "$d") con $n workers; gateway en http://127.0.0.1:8080" ;;
  stop)
    for p in 8080 8081 8082 8083 8084 8085 8086; do kill_port "$p" TERM; done ;;
  crash)
    kill_port $((8080 + ${1:?número de worker})) KILL ;;
  restart)
    d=${1:?diseño}; i=${2:?número de worker}; n=${3:-3}; corpus=$(abs_path "${4:-cache}")
    start_worker "$d" "$i" "$n" "$corpus"
    curl -s --retry 60 --retry-delay 1 --retry-connrefused -o /dev/null "http://127.0.0.1:$((8080 + i))/status" && echo "w$i en marcha" ;;
  *) sed -n '2,10p' "$0"; exit 2 ;;
esac
