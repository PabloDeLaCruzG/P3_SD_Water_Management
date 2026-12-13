# Water Management — Release 2 (API REST y Seguridad)

Sistemas Distribuidos · Curso 2026/2027 · Universidad de Alicante (Grupo 06)  
Autores: ver [Nombres.txt](Nombres.txt)

## Arquitectura y despliegue

- **Cloud (AWS EC2 — 2 instancias `t3.micro`):**
  - `Broker-Kafka`: contenedor `broker` (Apache Kafka en modo KRaft, puerto `9092`, heap JVM limitado a 256 MB para `t3.micro`).
  - `Central-WM`: 4 contenedores independientes en la red privada `wm_net` compartiendo el volumen `wm_data:/data` (`wm_central.db` en modo SQLite WAL) y `./p3_certs:/certs:ro`:
    - `wm_central`: sockets TLS 1.3 (`:5050`), panel interno (`:8080`) y receptor HTTP interno (`:5051`, **no publicado al exterior**).
    - `wm_registry`: API REST sobre HTTPS (`:5001`, Flask + Gunicorn `--preload`).
    - `api_central`: API REST HTTP (`:5000`, Flask + Gunicorn `--preload`).
    - `front`: panel web público Flask + Jinja2 sin JS (`:8000`, auto-refresco cada 5 s consumiendo `http://api_central:5000`).
- **PC LAB 1 (Docker, sin IDE):** `WM_FO` (operarios de campo) y `WM_W` (oficina meteorológica contra OpenWeather).
- **PC LAB 2 (Docker, sin IDE):** `WM_WS_M` (Monitor) y `WM_WS_E` (Engine) conectados por red Docker local `wm`, montando únicamente el certificado público `server.crt`.

### Imágenes Docker Hub (`pablodlc/practica-aws`)

Generadas automáticamente en cada `push` a `main` mediante GitHub Actions (`.github/workflows/deploy.yml`):

| Etiqueta | Módulo |
| --- | --- |
| `latest` | `WM_Central` (sockets TLS, Kafka AES-256-GCM, panel `:8080`, API interna `:5051`) |
| `registry` | `WM_Registry` (API REST HTTPS `:5001`) |
| `api` | `API_Central` (API REST HTTP `:5000`) |
| `front` | `Front` (panel web público `:8000`) |
| `ws` | `WM_WS_M` (Monitor) y `WM_WS_E` (Engine) |
| `fo` | `WM_FO` (Operario de campo) |
| `w` | `WM_W` (Oficina meteorológica OpenWeather) |

---

## 1. Despliegue Cloud en AWS EC2

### Security Groups requeridos
- **`Broker-Kafka`:** TCP `22`, `9092`.
- **`Central-WM`:** TCP `22`, `5050`, `5001`, `5000`, `8000`, `8080` (**puerto `5051` cerrado**).

### Instancia 1 — `Broker-Kafka`
Sustituye `<IP_KAFKA>` por la IPv4 pública de la instancia:

```bash
sudo docker rm -f broker 2>/dev/null || true

sudo docker run -d --name broker --hostname broker -p 9092:9092 \
  -e KAFKA_HEAP_OPTS="-Xmx256m -Xms256m" \
  -e KAFKA_BROKER_ID=1 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@broker:29093 \
  -e KAFKA_LISTENERS=PLAINTEXT://broker:29092,CONTROLLER://broker:29093,PLAINTEXT_HOST://0.0.0.0:9092 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://broker:29092,PLAINTEXT_HOST://<IP_KAFKA>:9092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,CONTROLLER:PLAINTEXT \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
  -e KAFKA_NUM_PARTITIONS=1 \
  -e CLUSTER_ID="gTBb85_WRXu6oQgq-brTQw" \
  apache/kafka:latest
```

### Instancia 2 — `Central-WM`
Sustituye `<IP_CENTRAL>` y `<IP_KAFKA>` por las IPv4 públicas actuales:

```bash
# 1) Limpiar contenedores previos, crear red/volumen y actualizar imagenes
sudo docker rm -f wm_central wm_registry api_central front 2>/dev/null || true
sudo docker network create wm_net 2>/dev/null || true
sudo docker volume create wm_data >/dev/null
for tag in latest registry api front; do
  sudo docker pull pablodlc/practica-aws:$tag
done

# 2) Generar certificado X.509v3 con la IP publica de Central-WM en el SAN
sudo docker run --rm -v ~/p3_certs:/certs pablodlc/practica-aws:registry \
  python /certs/gen_cert.py --ip <IP_CENTRAL> --out-dir /certs

# 3) Levantar los 4 contenedores del nucleo
sudo docker run -d --name wm_central --network wm_net --restart unless-stopped \
  -p 5050:5050 -p 8080:8080 \
  -e KAFKA_BROKER=<IP_KAFKA>:9092 \
  -e DB_FILE=/data/wm_central.db \
  -e PANEL_PORT=8080 -e INTERNAL_PORT=5051 \
  -e TLS_CERT_FILE=/certs/server.crt -e TLS_KEY_FILE=/certs/server.key \
  -v wm_data:/data -v ~/p3_certs:/certs:ro \
  pablodlc/practica-aws:latest

sudo docker run -d --name wm_registry --network wm_net --restart unless-stopped \
  -p 5001:5001 \
  -e DB_FILE=/data/wm_central.db \
  -e CENTRAL_INTERNAL_URL=http://wm_central:5051 \
  -e TLS_CERT_FILE=/certs/server.crt -e TLS_KEY_FILE=/certs/server.key \
  -e PORT=5001 -e TOKEN_TTL_S=86400 \
  -v wm_data:/data -v ~/p3_certs:/certs:ro \
  pablodlc/practica-aws:registry

sudo docker run -d --name api_central --network wm_net --restart unless-stopped \
  -p 5000:5000 \
  -e DB_FILE=/data/wm_central.db \
  -e PORT=5000 \
  -e CENTRAL_NOTIFY_URL=http://wm_central:5051/internal/alerta-clima \
  -v wm_data:/data \
  pablodlc/practica-aws:api

sudo docker run -d --name front --network wm_net --restart unless-stopped \
  -p 8000:8000 \
  -e API_CENTRAL_URL=http://api_central:5000 \
  -e PORT=8000 \
  pablodlc/practica-aws:front
```

**URLs públicas tras arrancar Cloud:**
- **Front (multi-navegador):** `http://<IP_CENTRAL>:8000`
- **Panel interno de `WM_Central` (incluye *Restaurar claves*):** `http://<IP_CENTRAL>:8080`
- **`WM_Registry` (HTTPS):** `https://<IP_CENTRAL>:5001`
- **`API_Central`:** `http://<IP_CENTRAL>:5000`

Copia únicamente el certificado público `~/p3_certs/server.crt` al PC LAB 2 (`server.key` nunca sale de `Central-WM`).

---

## 2. Despliegue en el Laboratorio (Docker, sin IDE)

Antes de lanzar clientes en un PC usado anteriormente, actualiza las imágenes:
```bash
docker pull pablodlc/practica-aws:ws
docker pull pablodlc/practica-aws:fo
docker pull pablodlc/practica-aws:w
```
*(En equipos Apple Silicon `arm64`, añade `--platform linux/amd64` a `docker pull` y `docker run`.)*

### PC LAB 1 — `WM_FO` (Operarios) y `WM_W` (Oficina Meteorológica)

```bash
# Operario de campo FO-01 (admite --fichero <ruta> o --web 8081 --host 0.0.0.0)
docker run -it --rm --name fo1 pablodlc/practica-aws:fo \
  python WM_FO.py <IP_KAFKA>:9092 FO-01

# Oficina meteorologica WM_W (OpenWeather cada 4 s + cambio de ciudades en caliente)
docker run -it --rm --name wm_w -e OPENWEATHER_API_KEY=<TU_API_KEY> \
  pablodlc/practica-aws:w python WM_W.py http://<IP_CENTRAL>:5000
```

### PC LAB 2 — `WM_WS_M` (Monitor) y `WM_WS_E` (Engine)

Coloca `server.crt` en `./certs/server.crt` y crea la red local:

**Linux / macOS (Bash/Zsh):**
```bash
docker network create wm
mkdir -p ./tokens

# Terminal 1: Monitor WS-01
docker run -it --rm --name monitor1 --network wm \
  -v "$(pwd)/certs/server.crt:/certs/server.crt:ro" \
  -v "$(pwd)/tokens:/tokens" \
  pablodlc/practica-aws:ws \
  python WM_WS_M.py 6000 5050 <IP_CENTRAL> WS-01 Alicante \
  --registry https://<IP_CENTRAL>:5001 --cert /certs/server.crt --token-dir /tokens

# Terminal 2: Engine WS-01
docker run -it --rm --name engine1 --network wm \
  pablodlc/practica-aws:ws \
  python WM_WS_E.py <IP_KAFKA>:9092 monitor1:6000
```

**Windows (PowerShell en PCs de laboratorio):**
```powershell
docker network create wm
New-Item -ItemType Directory -Force -Path .\tokens | Out-Null

# Terminal 1: Monitor WS-01
docker run -it --rm --name monitor1 --network wm `
  -v "${PWD}\certs\server.crt:/certs/server.crt:ro" `
  -v "${PWD}\tokens:/tokens" `
  pablodlc/practica-aws:ws `
  python WM_WS_M.py 6000 5050 <IP_CENTRAL> WS-01 Alicante `
  --registry https://<IP_CENTRAL>:5001 --cert /certs/server.crt --token-dir /tokens

# Terminal 2: Engine WS-01
docker run -it --rm --name engine1 --network wm `
  pablodlc/practica-aws:ws `
  python WM_WS_E.py <IP_KAFKA>:9092 monitor1:6000
```

Para estaciones adicionales (`WS-02`, `WS-03`, ...), repite ambos comandos cambiando `--name` (`monitor2`/`engine2`), el puerto local (`6001`, `6002`, ...), el `WS_ID` y la ubicación.

### Atajo rápido con scripts de laboratorio (`scripts/lab.ps1` / `scripts/lab.sh`)

Para agilizar el lanzamiento de múltiples estaciones, operarios y `WM_W` en los PCs del laboratorio (Windows PowerShell) sin teclear todas las flags cada vez, el repositorio incluye `scripts/lab.ps1` (y su equivalente `scripts/lab.sh` para macOS/Linux). Por debajo ejecutan los mismos comandos `docker run` mostrados arriba:

```powershell
# Permitir scripts solo en la sesion actual de PowerShell (si Windows lo pide)
Set-ExecutionPolicy -Scope Process Bypass

# 1) Guardar una sola vez las IPs actuales de AWS (y API key en PC LAB 1)
.\scripts\lab.ps1 config <IP_CENTRAL> <IP_KAFKA> <OPENWEATHER_API_KEY>
.\scripts\lab.ps1 pull

# 2) PC LAB 1: Operario FO-01 y Oficina Meteorologica WM_W
.\scripts\lab.ps1 fo 1
.\scripts\lab.ps1 w

# 3) PC LAB 2: Estacion WS-01 (y WS-02, WS-03... cambiando solo el numero)
.\scripts\lab.ps1 monitor 1 Alicante
.\scripts\lab.ps1 engine 1
```

---

## 3. Despliegue rápido en local (desarrollo)

Para pruebas en una sola máquina con `compose.yml`:
```bash
python3 certs/gen_cert.py --ip 127.0.0.1
docker compose up -d --build
```
En macOS, `API_Central` se mapea por defecto a `http://localhost:5002` (`API_PORT`) para no chocar con AirPlay (`5000`); el Front queda en `http://localhost:8000` y `WM_Registry` en `https://127.0.0.1:5001`.

---

## Notas operativas

- **IPs dinámicas de AWS:** al detener y volver a iniciar las instancias EC2 cambian sus IPv4 públicas; es necesario recrear el contenedor `broker` con la nueva `IP_KAFKA` en `KAFKA_ADVERTISED_LISTENERS`, regenerar `server.crt` con `--ip <IP_CENTRAL>` y copiar el nuevo `server.crt` a PC LAB 2.
- **Sincronización de relojes:** los mensajes Kafka caducan a los 30 s (`MAX_AGE_S`); las máquinas deben tener la hora sincronizada.
- **Uso de memoria en `Broker-Kafka`:** evitar ejecutar herramientas JVM adicionales (como `kafka-console-consumer.sh`) dentro de la `t3.micro` mientras el broker está activo para no provocar `OOMKilled`.
- **Contratos de API y decisiones:** ver [endpoints.md](endpoints.md) y [decisiones.txt](decisiones.txt).
