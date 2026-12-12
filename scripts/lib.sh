# Funciones comunes de los scripts. Funcionan en Linux, macOS (bash 3.2) y Git Bash de Windows.
# Se cargan con:  . "$(dirname "$0")/lib.sh"

die() { echo "ERROR: $*" >&2; exit 1; }

# Hora actual en milisegundos (el date de macOS no entiende %N).
now_ms() {
  local t; t=$(date +%s%3N 2>/dev/null || true)
  case "$t" in
    ''|*N*) perl -MTime::HiRes=time -e 'printf("%d\n", time() * 1000)' 2>/dev/null \
              || python3 -c 'import time; print(int(time.time() * 1000))' 2>/dev/null \
              || echo "$(date +%s)000" ;;
    *) echo "$t" ;;
  esac
}

# Mayúsculas sin ${x^^} (no existe en el bash 3.2 de macOS).
upper() { printf '%s' "$1" | tr '[:lower:]' '[:upper:]'; }

# Carga un fichero .env exportando sus variables. Quita los \r por si se editó con el Bloc de notas.
load_env_file() {
  [ -f "$1" ] || die "falta $1"
  set -a
  eval "$(tr -d '\r' < "$1")"
  set +a
}

# Ruta absoluta de una carpeta; en Git Bash, con formato de Windows (C:/...) para que la entienda Java.
abs_path() { (cd "$1" && (pwd -W 2>/dev/null || pwd)); }

# Comprueba que el servicio de la URL está en marcha y con el diseño esperado (A o B).
check_design() {
  local got; got=$(curl -s --max-time 3 "$1/status" | sed -nE 's/.*"design":"([AB])".*/\1/p' || true)
  [ -n "$got" ] || die "$1 no responde: ¿está arrancado?"
  [ "$got" = "$2" ] || die "$1 está con el diseño $got y has pedido el $2"
}

# IPv4 de este ordenador (una por línea), según el sistema.
local_ips() {
  case "$(uname -s)" in
    Darwin) ifconfig 2>/dev/null | awk '/inet / {print $2}' ;;
    MINGW*|MSYS*|CYGWIN*) ipconfig 2>/dev/null | tr -d '\r' | grep -a 'IPv4' | grep -aEo '([0-9]{1,3}\.){3}[0-9]{1,3}' ;;
    *) hostname -I 2>/dev/null | tr ' ' '\n' ;;
  esac | grep -v '^127\.' | grep -v '^$' || true
}

# IP de la ruta por defecto (la del wifi o el cable que sale al router).
default_ip() {
  case "$(uname -s)" in
    Darwin)
      local ifc; ifc=$(route -n get default 2>/dev/null | awk '/interface:/ {print $2}')
      ipconfig getifaddr "${ifc:-en0}" 2>/dev/null || true ;;
    MINGW*|MSYS*|CYGWIN*)
      powershell.exe -NoProfile -Command "(Get-NetIPConfiguration | Where-Object { \$_.IPv4DefaultGateway -ne \$null -and \$_.NetAdapter.Status -eq 'Up' } | Select-Object -First 1).IPv4Address.IPAddress" 2>/dev/null | tr -d '\r' | head -n 1 ;;
    *) hostname -I 2>/dev/null | awk '{print $1}' ;;
  esac
}

# IP con la que los demás nodos llegan a este: HOST_IP si está puesta; si no, la IP local que
# aparece en HZ_MEMBERS (así no se coge la de una VPN o una tarjeta virtual); si no, la de la
# ruta por defecto.
host_ip() {
  if [ -n "${HOST_IP:-}" ]; then echo "$HOST_IP"; return; fi
  local ip m
  for ip in $(local_ips); do
    for m in $(echo "${HZ_MEMBERS:-}" | tr ',' ' '); do
      [ "${m%%:*}" = "$ip" ] && { echo "$ip"; return; }
    done
  done
  ip=$(default_ip)
  [ -n "$ip" ] || die "no sé la IP de este ordenador: ejecuta 'export HOST_IP=<su ip>' y repite"
  echo "$ip"
}
