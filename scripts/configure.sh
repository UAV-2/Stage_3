#!/usr/bin/env bash
# Crea deploy/cluster.env a partir de las IP de los ordenadores. La primera es el ordenador de
# control (gateway y herramientas); la segunda, el worker que no se tumba nunca (WORKER_URL).
#
#   bash scripts/configure.sh <ip-control> <ip-N1> <ip-N2> [<ip-N3> <ip-N4> ...]
#
# Se ejecuta con las MISMAS IP, en el mismo orden, en todos los ordenadores.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ $# -ge 3 ] || die "uso: bash scripts/configure.sh <ip-control> <ip-N1> <ip-N2> [<ip-N3> ...]"
for ip in "$@"; do
  echo "$ip" | grep -Eq '^([0-9]{1,3}\.){3}[0-9]{1,3}$' || die "'$ip' no es una IP (ejemplo: 192.168.1.47)"
done
members=$(IFS=,; echo "$*")
sed -e "s|^HZ_MEMBERS=.*|HZ_MEMBERS=$members|" \
    -e "s|^GATEWAY_URL=.*|GATEWAY_URL=http://$1:8080|" \
    -e "s|^WORKER_URL=.*|WORKER_URL=http://$2:8081|" \
    deploy/cluster.env.example > deploy/cluster.env
echo "Creado deploy/cluster.env:"
grep -E '^(HZ_MEMBERS|GATEWAY_URL|WORKER_URL|SOURCE)=' deploy/cluster.env | sed 's/^/  /'
echo "Comprueba este ordenador con: bash scripts/node.sh check"
