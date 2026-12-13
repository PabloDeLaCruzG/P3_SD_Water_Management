#!/usr/bin/env bash
# lab.sh - Lanzador rapido de contenedores Docker en macOS / Linux
# Uso rapido:
#   ./scripts/lab.sh config <IP_CENTRAL> <IP_KAFKA> [OPENWEATHER_KEY]
#   ./scripts/lab.sh pull
#   ./scripts/lab.sh monitor 1 Alicante
#   ./scripts/lab.sh engine 1
#   ./scripts/lab.sh fo 1
#   ./scripts/lab.sh w

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="$SCRIPT_DIR/.env.lab"

PLATFORM_ARGS=()
if [[ "$(uname -m)" == "arm64" || "$(uname -m)" == "aarch64" ]]; then
  PLATFORM_ARGS=(--platform linux/amd64)
fi

load_env() {
  if [[ -f "$ENV_FILE" ]]; then
    while IFS='=' read -r k v; do
      [[ -z "$k" || "$k" == \#* ]] && continue
      if [[ -z "${!k:-}" ]]; then
        export "$k=$v"
      fi
    done < "$ENV_FILE"
  fi
}

require_var() {
  local name="$1"
  if [[ -z "${!name:-}" ]]; then
    echo "[ERROR] Falta $name. Ejecuta primero:"
    echo "  ./scripts/lab.sh config <IP_CENTRAL> <IP_KAFKA> [OPENWEATHER_API_KEY]"
    exit 1
  fi
}

show_help() {
  cat << 'EOF'
Uso de scripts/lab.sh (Docker en macOS / Linux):
  ./scripts/lab.sh config <IP_CENTRAL> <IP_KAFKA> [OPENWEATHER_KEY]  Guarda las IPs en scripts/.env.lab
  ./scripts/lab.sh pull                                              Actualiza imagenes ws, fo y w de Docker Hub
  ./scripts/lab.sh monitor <N> <Ciudad>                              Lanza monitor<N> (WS-0<N>, puerto 6000+N-1)
  ./scripts/lab.sh engine <N>                                        Lanza engine<N> conectado a monitor<N>
  ./scripts/lab.sh fo <N> [args extra de WM_FO]                      Lanza operario fo<N> (FO-0<N>)
  ./scripts/lab.sh w [args extra de WM_W]                            Lanza oficina meteorologica WM_W
EOF
}

ACTION="${1:-help}"
shift || true

if [[ "$ACTION" == "config" ]]; then
  if [[ $# -lt 2 ]]; then
    echo "Uso: ./scripts/lab.sh config <IP_CENTRAL> <IP_KAFKA> [OPENWEATHER_API_KEY]"
    exit 1
  fi
  {
    echo "IP_CENTRAL=$1"
    echo "IP_KAFKA=$2"
    [[ $# -ge 3 ]] && echo "OPENWEATHER_API_KEY=$3"
  } > "$ENV_FILE"
  chmod 600 "$ENV_FILE"
  echo "[OK] Configuracion guardada en $ENV_FILE"
  exit 0
fi

load_env

case "$ACTION" in
  pull)
    for tag in ws fo w; do
      echo ">> docker pull ${PLATFORM_ARGS[*]:-} pablodlc/practica-aws:$tag"
      docker pull "${PLATFORM_ARGS[@]}" "pablodlc/practica-aws:$tag"
    done
    ;;

  monitor)
    if [[ $# -lt 2 ]]; then
      echo "Uso: ./scripts/lab.sh monitor <N> <Ciudad>"
      exit 1
    fi
    n="$1"; city="$2"; shift 2
    require_var IP_CENTRAL
    port=$((6000 + n - 1))
    ws_id=$(printf "WS-%02d" "$n")
    cert_host="$REPO_ROOT/certs/server.crt"
    tokens_host="$REPO_ROOT/tokens"
    if [[ ! -f "$cert_host" ]]; then
      echo "[ERROR] No se encuentra $cert_host. Copia server.crt de Central-WM a certs/server.crt"
      exit 1
    fi
    mkdir -p "$tokens_host"
    docker network create wm 2>/dev/null || true
    exec docker run -it --rm "${PLATFORM_ARGS[@]}" --name "monitor$n" --network wm \
      -v "$cert_host:/certs/server.crt:ro" \
      -v "$tokens_host:/tokens" \
      pablodlc/practica-aws:ws \
      python WM_WS_M.py "$port" 5050 "$IP_CENTRAL" "$ws_id" "$city" \
      --registry "https://${IP_CENTRAL}:5001" --cert /certs/server.crt --token-dir /tokens "$@"
    ;;

  engine)
    if [[ $# -lt 1 ]]; then
      echo "Uso: ./scripts/lab.sh engine <N>"
      exit 1
    fi
    n="$1"; shift
    require_var IP_KAFKA
    port=$((6000 + n - 1))
    docker network create wm 2>/dev/null || true
    exec docker run -it --rm "${PLATFORM_ARGS[@]}" --name "engine$n" --network wm \
      pablodlc/practica-aws:ws \
      python WM_WS_E.py "${IP_KAFKA}:9092" "monitor${n}:${port}" "$@"
    ;;

  fo)
    n="${1:-1}"
    [[ $# -ge 1 ]] && shift
    require_var IP_KAFKA
    fo_id=$(printf "FO-%02d" "$n")
    exec docker run -it --rm "${PLATFORM_ARGS[@]}" --name "fo$n" \
      pablodlc/practica-aws:fo \
      python WM_FO.py "${IP_KAFKA}:9092" "$fo_id" "$@"
    ;;

  w)
    require_var IP_CENTRAL
    require_var OPENWEATHER_API_KEY
    exec docker run -it --rm "${PLATFORM_ARGS[@]}" --name wm_w \
      -e "OPENWEATHER_API_KEY=$OPENWEATHER_API_KEY" \
      pablodlc/practica-aws:w \
      python WM_W.py "http://${IP_CENTRAL}:5000" "$@"
    ;;

  *)
    show_help
    ;;
esac
