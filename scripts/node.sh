#!/usr/bin/env bash
# Procesos del Stage 3 en ESTE ordenador. Se ejecuta en cada nodo (Linux, macOS o Git Bash).
#
#   bash scripts/node.sh check                         IP de este nodo, Java y si se llega a los demás
#   bash scripts/node.sh start-worker  <a|b> [roles]   arranca un worker (roles: ingest,index,search)
#   bash scripts/node.sh start-gateway <a|b>           arranca el gateway
#   bash scripts/node.sh stop  [worker|gateway|all]    parada ordenada
#   bash scripts/node.sh crash [worker|gateway]        caída brusca (kill -9), para las pruebas de fallos
#   bash scripts/node.sh net-down | net-up             desconecta / reconecta este nodo (Linux, sudo)
#   bash scripts/node.sh status                        estado de los procesos de este nodo
#
# Lee deploy/cluster.env (IP de los nodos, origen de los libros) y deploy/design-<a|b>.env.
# Variables opcionales: HOST_IP (IP de este nodo; si no, la suya que esté en HZ_MEMBERS),
# PORT (8081), HZ_PORT (5701), GW_PORT (8080), WORKER_ID, DATA_DIR.
# Cada acción se apunta con su hora en logs/node-events.csv, para las líneas de tiempo.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD
. scripts/lib.sh
mkdir -p logs run

[ -f deploy/cluster.env ] || die "falta deploy/cluster.env: copia deploy/cluster.env.example y pon las IP de los ordenadores"
load_env_file deploy/cluster.env

event() { # acción y detalle -> logs/node-events.csv
  [ -f logs/node-events.csv ] || echo "epoch_ms,host,host_ip,action,detail" > logs/node-events.csv
  echo "$(now_ms),$(hostname),${IP:-},$1,$2" >> logs/node-events.csv
}

load_design() {
  local d=$1
  [ "$d" = a ] || [ "$d" = b ] || die "el diseño debe ser a o b"
  load_env_file "deploy/design-$d.env"
  # local:carpeta relativa -> ruta absoluta en este ordenador (la carpeta va dentro del proyecto)
  case "${SOURCE:-}" in
    local:/*|local:[A-Za-z]:*) ;;
    local:*) [ -d "${SOURCE#local:}" ] || die "no existe la carpeta de libros ${SOURCE#local:}"
             SOURCE="local:$(abs_path "${SOURCE#local:}")" ;;
  esac
}

jvm_pid() { # pid real de la JVM que escucha en el puerto (sirve también en Git Bash)
  curl -s --max-time 2 "http://127.0.0.1:$1/status" | sed -nE 's/.*"pid":([0-9]+).*/\1/p'
}

kill_pid() { # señal (TERM|KILL) y pid
  if command -v taskkill >/dev/null 2>&1 && [ "$(uname -o 2>/dev/null)" = "Msys" ]; then
    taskkill //F //PID "$2" > /dev/null
  else
    kill "-$1" "$2"
  fi
}

wait_up() { # puerto y nombre
  if curl -s --retry 60 --retry-delay 1 --retry-connrefused -o /dev/null "http://127.0.0.1:$1/status"; then
    jvm_pid "$1" > "run/$2.jvmpid"
    echo "  $2 en marcha (pid $(cat "run/$2.jvmpid"), logs/$2.log)"
  else
    die "$2 no ha arrancado: mira logs/$2.log"
  fi
}

probe() { # ip puerto -> abierto / nadie escucha / sin respuesta (cortafuegos o apagado)
  local rc=0
  # 4 s: en Windows un puerto cerrado tarda unos 2 s en contestar (reintenta la conexión)
  curl -s -o /dev/null --max-time 4 "http://$1:$2/" 2>/dev/null || rc=$?
  case $rc in
    7) echo "nadie escucha" ;;
    28) echo "SIN RESPUESTA (¿cortafuegos o apagado?)" ;;
    *) echo "abierto" ;;
  esac
}

cmd=${1:-}; shift || true
case "$cmd" in
  check)
    IP=$(host_ip)
    echo "Este ordenador: $(hostname), IP $IP ($(uname -s))"
    echo "IP locales: $(local_ips | tr '\n' ' ')"
    case ",$HZ_MEMBERS," in *",$IP,"*|*",$IP:"*) ;; *) echo "AVISO: $IP no está en HZ_MEMBERS de deploy/cluster.env" ;; esac
    if command -v java >/dev/null 2>&1; then echo "Java: $(java -version 2>&1 | head -n 1)"; else echo "ERROR: no encuentro java"; fi
    if [ -f worker/target/worker.jar ]; then echo "worker.jar: sí"; else echo "ERROR: falta worker/target/worker.jar"; fi
    src=${SOURCE:-gutenberg}
    if [ "${src#local:}" != "$src" ]; then
      echo "Libros en ${src#local:}: $(ls "${src#local:}" 2>/dev/null | wc -l | tr -d ' ') ficheros"
    else
      echo "Libros: se descargan de $src"
    fi
    for m in $(echo "$HZ_MEMBERS" | tr ',' ' '); do
      h=${m%%:*}; [ "$h" = "$IP" ] && continue
      echo "  $h  hazelcast 5701: $(probe "$h" 5701) | worker 8081: $(probe "$h" 8081)"
    done ;;
  start-worker)
    d=${1:-}; roles=${2:-ingest,index,search}; load_design "$d"
    IP=$(host_ip); PORT=${PORT:-8081}; HZ_PORT=${HZ_PORT:-5701}
    name="worker-$d-$PORT"
    [ -z "$(jvm_pid "$PORT")" ] || die "ya hay un proceso en el puerto $PORT (bash scripts/node.sh stop)"
    export HOST=$IP PORT HZ_PORT HZ_INTERFACE=$IP HZ_PUBLIC_ADDRESS="$IP:$HZ_PORT" ROLES=$roles SOURCE
    # nombre corto + último número de la IP: dos Mac que se llamen igual no chocan
    export WORKER_ID=${WORKER_ID:-$(hostname | cut -d. -f1 | tr -cd "A-Za-z0-9-" | cut -c1-20)-${IP##*.}-$PORT}
    export DATA_DIR=${DATA_DIR:-$ROOT/data/$d-$PORT}
    [ -f worker/target/worker.jar ] || die "falta worker/target/worker.jar (compila con: mvn -q clean package -DskipTests)"
    echo "Worker $WORKER_ID (diseño $DESIGN) en $IP:$PORT, Hazelcast $IP:$HZ_PORT, roles $roles, nodos $HZ_MEMBERS"
    echo "===== $(date) start-worker $WORKER_ID =====" >> "logs/$name.log"   # se añade: no se pierde el log de una caída
    nohup java "-Xmx${WORKER_HEAP:-2g}" -Dstdout.encoding=UTF-8 -jar worker/target/worker.jar >> "logs/$name.log" 2>&1 &
    echo $! > "run/$name.pid"
    event start-worker "$WORKER_ID design=$DESIGN roles=$roles"
    wait_up "$PORT" "$name" ;;
  start-gateway)
    d=${1:-}; load_design "$d"
    IP=$(host_ip); GW_PORT=${GW_PORT:-8080}; name="gateway-$d-$GW_PORT"
    [ -z "$(jvm_pid "$GW_PORT")" ] || die "ya hay un proceso en el puerto $GW_PORT (bash scripts/node.sh stop)"
    export PORT=$GW_PORT GATEWAY_ID=${GATEWAY_ID:-gw-$(hostname | cut -d. -f1)} LOG_DIR=$ROOT/logs
    [ -f gateway/target/gateway.jar ] || die "falta gateway/target/gateway.jar (compila con: mvn -q clean package -DskipTests)"
    echo "Gateway $GATEWAY_ID (diseño $DESIGN) en $IP:$GW_PORT, clúster $CLUSTER_NAME en $HZ_MEMBERS"
    echo "===== $(date) start-gateway $GATEWAY_ID =====" >> "logs/$name.log"
    nohup java "-Xmx${GATEWAY_HEAP:-512m}" -Dstdout.encoding=UTF-8 -jar gateway/target/gateway.jar >> "logs/$name.log" 2>&1 &
    echo $! > "run/$name.pid"
    event start-gateway "$GATEWAY_ID design=$DESIGN"
    wait_up "$GW_PORT" "$name" ;;
  stop|crash)
    what=${1:-all}; sig=TERM; [ "$cmd" = crash ] && sig=KILL
    IP=$(host_ip 2>/dev/null || true)
    found=0
    for f in run/*.jvmpid; do
      [ -e "$f" ] || continue
      name=$(basename "$f" .jvmpid)
      case "$what" in all) ;; worker) [[ $name == worker-* ]] || continue ;; gateway) [[ $name == gateway-* ]] || continue ;; esac
      pid=$(cat "$f"); found=1
      if [ -n "$pid" ] && kill_pid "$sig" "$pid" 2>/dev/null; then echo "$cmd: $name (pid $pid)"; else echo "$name ya estaba parado"; fi
      event "$cmd" "$name pid=$pid"
      rm -f "$f" "run/$name.pid"
    done
    [ $found = 1 ] || echo "No hay procesos que parar en este nodo" ;;
  net-down)
    IP=$(host_ip)
    command -v iptables >/dev/null || die "net-down solo funciona en Linux con iptables; en Windows o Mac, apaga el wifi del portátil"
    for p in 5701:5710 8081:8090; do
      sudo iptables -I INPUT -p tcp --dport "$p" -j DROP
      sudo iptables -I OUTPUT -p tcp --dport "$p" -j DROP
    done
    event net-down "puertos 5701-5710 y 8081-8090 bloqueados"
    echo "Nodo desconectado del clúster (bash scripts/node.sh net-up para volver)" ;;
  net-up)
    IP=$(host_ip)
    command -v iptables >/dev/null || die "net-up solo funciona en Linux con iptables"
    for p in 5701:5710 8081:8090; do
      sudo iptables -D INPUT -p tcp --dport "$p" -j DROP 2>/dev/null || true
      sudo iptables -D OUTPUT -p tcp --dport "$p" -j DROP 2>/dev/null || true
    done
    event net-up "reglas retiradas"
    echo "Nodo reconectado" ;;
  status)
    for f in run/*.jvmpid; do
      [ -e "$f" ] || { echo "No hay procesos en este nodo"; break; }
      name=$(basename "$f" .jvmpid); port=${name##*-}
      printf "%-22s pid %-7s " "$name" "$(cat "$f")"
      curl -s --max-time 2 "http://127.0.0.1:$port/status" | head -c 300 || echo "(no responde)"
      echo
    done ;;
  *)
    sed -n '2,16p' "$0"; exit 2 ;;
esac
