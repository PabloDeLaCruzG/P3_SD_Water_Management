# API_Central.py - API REST de la Central
#
# Expone el estado del sistema (estaciones, operarios, riegos) y recibe los avisos de clima de WM_W.
# Comparte la base de datos SQLite con WM_Central (misma ruta en DB_FILE).
#
#   GET    /api/health                      comprobacion de que el servicio esta vivo
#   GET    /api/ws                          todas las estaciones, con su alerta climatica si la tienen
#   GET    /api/ws/<ws_id>                  una estacion
#   PUT    /api/ws/<ws_id>/alerta-clima     WM_W: hay helada/lluvia en la ciudad de esta estacion
#   DELETE /api/ws/<ws_id>/alerta-clima     WM_W: la alerta ya no aplica
#   GET    /api/alertas                     alertas climaticas activas
#   GET    /api/operarios                   operarios (FO) vistos, deducidos de los riegos
#   GET    /api/riegos?estado=&ws_id=&limit=   riegos
#   PUT    /api/ws/<ws_id>/clima            WM_W: ultimo clima consultado de la estacion (informativo, para el Front)
#   POST   /api/clima-error                 WM_W: avisa de fallo o recuperacion de OpenWeather (para Central y Front)
#   GET    /api/logs?actor=&accion=&prefijo=&limit=   eventos de auditoria (audit_logs), mas recientes primero
#
# Variables de entorno:
#   DB_FILE              ruta de la BD (por defecto wm_central.db, igual que la Central)
#   PORT                 puerto de escucha (por defecto 5000)
#   CENTRAL_NOTIFY_URL   opcional: URL a la que avisar a la Central cuando cambia una alerta

import datetime
import os
import sqlite3
import time

import requests
from flask import Flask, g, jsonify, request

DB_FILE = os.environ.get("DB_FILE", "wm_central.db")
CENTRAL_NOTIFY_URL = os.environ.get("CENTRAL_NOTIFY_URL")
MOTIVOS_VALIDOS = {"HELADA", "LLUVIA"}

app = Flask(__name__)


##################################################################
## BASE DE DATOS

def get_db():
    # Una conexion por peticion. SQLite no admite compartir una conexion entre hilos
    # WAL ya queda activo en el fichero .db tras init_db(); aqui solo fijamos busy_timeout
    if "db" not in g:
        g.db = sqlite3.connect(DB_FILE, timeout=5.0)
        g.db.row_factory = sqlite3.Row
        g.db.execute("PRAGMA busy_timeout=5000;")
    return g.db


@app.teardown_appcontext
def close_db(_exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def init_db():
    # Activa WAL una sola vez y crea su tabla (reintenta brevemente si otro contenedor arranca a la vez)
    last_error = None
    for _ in range(5):
        conn = sqlite3.connect(DB_FILE, timeout=5.0)
        try:
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS alertas_clima (
                    ws_id TEXT PRIMARY KEY,
                    ciudad TEXT NOT NULL,
                    motivo TEXT NOT NULL,
                    temp REAL NOT NULL,
                    ts INTEGER NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS clima_actual (
                    ws_id TEXT PRIMARY KEY,
                    ciudad TEXT NOT NULL,
                    temp REAL NOT NULL,
                    condicion TEXT,
                    motivo TEXT,
                    ts INTEGER NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS audit_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    source_ip TEXT NOT NULL,
                    action TEXT NOT NULL,
                    details TEXT NOT NULL
                )
            """)
            conn.commit()
            return
        except sqlite3.OperationalError as exc:
            last_error = exc
            time.sleep(0.2)
        finally:
            conn.close()
    raise last_error


@app.errorhandler(sqlite3.OperationalError)
def db_error(e):
    # Normalmente: la Central todavia no ha creado sus tablas, o la BD esta bloqueada
    return jsonify(error="base de datos no disponible", detalle=str(e)), 503


##################################################################
## AVISO A LA CENTRAL

def notify_central(ws_id, active, data):
    # Aviso opcional (best effort) a la Central. El estado ya esta guardado en la BD,
    # asi que si el aviso falla la Central todavia puede enterarse leyendo alertas_clima
    if not CENTRAL_NOTIFY_URL:
        return False
    try:
        r = requests.post(CENTRAL_NOTIFY_URL, timeout=2,
                          json={"ws_id": ws_id, "activa": active, **data})
        return r.status_code < 300
    except requests.RequestException:
        return False


def utc_iso_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def notify_central_weather_error(active, details):
    # Avisa tambien a WM_Central para que muestre el error/recuperacion de OpenWeather por consola
    if not CENTRAL_NOTIFY_URL:
        return False
    base = CENTRAL_NOTIFY_URL.rsplit("/internal/", 1)[0]
    url = f"{base}/internal/clima-error"
    try:
        r = requests.post(url, timeout=2, json={"activo": active, "detalle": details})
        return r.status_code < 300
    except requests.RequestException:
        return False


##################################################################
## ENDPOINTS

@app.get("/api/health")
def health():
    return jsonify(ok=True, ts=int(time.time()))


# token_hash y aes_key son secretos: la API solo dice si existen, nunca los devuelve
STATION_SQL = """
    SELECT s.id, s.ubicacion, s.status, s.block_reason, s.registered_at, s.token_expires_at,
           (s.token_hash IS NOT NULL) AS tiene_token,
           (s.aes_key IS NOT NULL) AS tiene_clave,
           a.ciudad AS alerta_ciudad, a.motivo AS alerta_motivo, a.temp AS alerta_temp, a.ts AS alerta_ts,
           c.ciudad AS clima_ciudad, c.temp AS clima_temp, c.condicion AS clima_condicion, c.ts AS clima_ts,
           t.caudal_lpm, t.volumen_l, t.ts AS tel_ts
    FROM stations s
    LEFT JOIN alertas_clima a ON a.ws_id = s.id
    LEFT JOIN clima_actual c ON c.ws_id = s.id
    LEFT JOIN telemetry_latest t ON t.ws_id = s.id
"""


@app.get("/api/ws")
def list_ws():
    rows = get_db().execute(STATION_SQL + " ORDER BY s.id").fetchall()
    return jsonify(estaciones=[_station_json(r) for r in rows])


@app.get("/api/ws/<ws_id>")
def get_ws(ws_id):
    row = get_db().execute(STATION_SQL + " WHERE s.id = ?", (ws_id,)).fetchone()
    if row is None:
        return jsonify(error="estacion no encontrada"), 404
    return jsonify(_station_json(row))


def _station_json(r):
    alerta = None
    if r["alerta_motivo"]:
        alerta = {"ciudad": r["alerta_ciudad"], "motivo": r["alerta_motivo"],
                  "temp": r["alerta_temp"], "ts": r["alerta_ts"]}
    clima = None
    if r["clima_temp"] is not None:
        clima = {"ciudad": r["clima_ciudad"], "temp": r["clima_temp"],
                 "condicion": r["clima_condicion"], "ts": r["clima_ts"]}
    telemetria = None
    if r["caudal_lpm"] is not None:
        telemetria = {"caudal_lpm": r["caudal_lpm"], "volumen_l": r["volumen_l"], "ts": r["tel_ts"]}
    return {"id": r["id"], "ubicacion": r["ubicacion"], "estado": r["status"],
            "registrada": bool(r["tiene_token"]), "registrada_ts": r["registered_at"],
            "token_caduca_ts": r["token_expires_at"], "tiene_clave": bool(r["tiene_clave"]),
            "motivo_bloqueo": r["block_reason"], "telemetria": telemetria,
            "clima": clima, "alerta_clima": alerta}


@app.put("/api/ws/<ws_id>/alerta-clima")
def put_alerta(ws_id):
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify(error="se esperaba un JSON"), 400

    ciudad, motivo, temp = body.get("ciudad"), body.get("motivo"), body.get("temp")
    if not isinstance(ciudad, str) or not ciudad.strip():
        return jsonify(error="'ciudad' obligatoria"), 400
    if motivo not in MOTIVOS_VALIDOS:
        return jsonify(error=f"'motivo' debe ser uno de {sorted(MOTIVOS_VALIDOS)}"), 400
    if isinstance(temp, bool) or not isinstance(temp, (int, float)):
        return jsonify(error="'temp' debe ser numerica"), 400

    db = get_db()
    existed = db.execute("SELECT 1 FROM alertas_clima WHERE ws_id = ?", (ws_id,)).fetchone() is not None
    ts = int(time.time())
    db.execute("""
        INSERT INTO alertas_clima (ws_id, ciudad, motivo, temp, ts) VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(ws_id) DO UPDATE SET ciudad=excluded.ciudad, motivo=excluded.motivo,
                                         temp=excluded.temp, ts=excluded.ts
    """, (ws_id, ciudad.strip(), motivo, float(temp), ts))
    db.commit()

    # Se acepta aunque la WS aun no este registrada: la alerta queda guardada y aplicara cuando lo este
    registered = db.execute("SELECT 1 FROM stations WHERE id = ?", (ws_id,)).fetchone() is not None
    notified = notify_central(ws_id, True, {"ciudad": ciudad.strip(), "motivo": motivo, "temp": float(temp)})
    return jsonify(ok=True, ws_id=ws_id, ws_registrada=registered, central_notificada=notified), (200 if existed else 201)


@app.delete("/api/ws/<ws_id>/alerta-clima")
def delete_alerta(ws_id):
    # Idempotente: borrar una alerta que no existe tambien es 200, para que WM_W no reintente indefinidamente
    db = get_db()
    cur = db.execute("DELETE FROM alertas_clima WHERE ws_id = ?", (ws_id,))
    db.commit()
    cancelled = cur.rowcount > 0
    notified = notify_central(ws_id, False, {}) if cancelled else False
    return jsonify(ok=True, ws_id=ws_id, cancelada=cancelled, central_notificada=notified)


@app.put("/api/ws/<ws_id>/clima")
def put_clima(ws_id):
    # Clima actual de la estacion (WM_W lo envia tras cada consulta real a OpenWeather). Es solo informativo:
    # las alertas que bloquean la estacion van por /alerta-clima
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify(error="se esperaba un JSON"), 400
    ciudad, temp, condicion = body.get("ciudad"), body.get("temp"), body.get("condicion")
    motivo, ts = body.get("motivo"), body.get("ts")
    if not isinstance(ciudad, str) or not ciudad.strip():
        return jsonify(error="'ciudad' obligatoria"), 400
    if isinstance(temp, bool) or not isinstance(temp, (int, float)):
        return jsonify(error="'temp' debe ser numerica"), 400
    if motivo is not None and motivo not in MOTIVOS_VALIDOS:
        return jsonify(error=f"'motivo' debe ser null o uno de {sorted(MOTIVOS_VALIDOS)}"), 400
    if not isinstance(condicion, str):
        condicion = None
    if isinstance(ts, bool) or not isinstance(ts, (int, float)):
        ts = time.time()

    db = get_db()
    db.execute("""
        INSERT INTO clima_actual (ws_id, ciudad, temp, condicion, motivo, ts) VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(ws_id) DO UPDATE SET ciudad=excluded.ciudad, temp=excluded.temp,
                                         condicion=excluded.condicion, motivo=excluded.motivo, ts=excluded.ts
    """, (ws_id, ciudad.strip(), float(temp), (condicion or "")[:80] or None, motivo, int(ts)))
    db.commit()
    return jsonify(ok=True, ws_id=ws_id)


@app.post("/api/clima-error")
def post_clima_error():
    # Registra en auditoria (y avisa a Central) cuando WM_W pierde o recupera el acceso a OpenWeather
    body = request.get_json(silent=True)
    if not isinstance(body, dict) or not isinstance(body.get("activo"), bool):
        return jsonify(error="se espera JSON con 'activo' booleano"), 400

    active = body["activo"]
    city = body.get("ciudad") or ""
    extra = body.get("detalle") or ""
    source_ip = request.remote_addr or "WM_W"

    if active:
        action = "WEATHER_ERROR"
        details = "Imposible acceder al clima. Conexión con OpenWeather no disponible."
        if city or extra:
            info = ": ".join(p for p in (city, extra) if p)
            details += f" ({info})"
    else:
        action = "WEATHER_RECOVERED"
        details = "Conexion con OpenWeather restaurada."

    db = get_db()
    db.execute(
        "INSERT INTO audit_logs (ts, actor, source_ip, action, details) VALUES (?, ?, ?, ?, ?)",
        (utc_iso_now(), "WM_W", source_ip, action, details),
    )
    db.commit()
    notified = notify_central_weather_error(active, details)
    return jsonify(ok=True, action=action, central_notificada=notified)


@app.get("/api/alertas")
def list_alertas():
    rows = get_db().execute(
        "SELECT ws_id, ciudad, motivo, temp, ts FROM alertas_clima ORDER BY ts DESC").fetchall()
    return jsonify(alertas=[dict(r) for r in rows])


@app.get("/api/logs")
def list_logs():
    # Filtros: actor y accion exactos, y prefijo (p. ej. WEATHER devuelve WEATHER_ALERT, WEATHER_CLEAR...)
    where, params = [], []
    if request.args.get("actor"):
        where.append("actor = ?")
        params.append(request.args["actor"])
    if request.args.get("accion"):
        where.append("action = ?")
        params.append(request.args["accion"].upper())
    if request.args.get("prefijo"):
        prefix = request.args["prefijo"].upper()
        where.append("substr(action, 1, ?) = ?")
        params.extend([len(prefix), prefix])
    try:
        limit = max(1, min(int(request.args.get("limit", 50)), 500))
    except ValueError:
        return jsonify(error="'limit' debe ser un entero"), 400

    sql = "SELECT id, ts, actor, source_ip, action, details FROM audit_logs"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY id DESC LIMIT ?"
    rows = get_db().execute(sql, (*params, limit)).fetchall()
    return jsonify(logs=[dict(r) for r in rows])


@app.get("/api/operarios")
def list_operarios():
    # No hay tabla de operarios: se deducen de los riegos pedidos con solicitante "FO:<id>"
    rows = get_db().execute("""
        SELECT substr(solicitante, 4) AS id,
               COUNT(*) AS riegos_totales,
               SUM(estado = 'EN_CURSO') AS riegos_en_curso,
               MAX(creado_ts) AS ultima_actividad
        FROM riegos WHERE solicitante LIKE 'FO:%'
        GROUP BY solicitante ORDER BY id
    """).fetchall()
    return jsonify(operarios=[dict(r) for r in rows])


@app.get("/api/riegos")
def list_riegos():
    where, params = [], []
    if request.args.get("estado"):
        where.append("estado = ?")
        params.append(request.args["estado"].upper())
    if request.args.get("ws_id"):
        where.append("ws_id = ?")
        params.append(request.args["ws_id"])
    try:
        limit = max(1, min(int(request.args.get("limit", 50)), 500))
    except ValueError:
        return jsonify(error="'limit' debe ser un entero"), 400

    sql = "SELECT id_solicitud, ws_id, solicitante, duracion_s, estado, creado_ts FROM riegos"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY creado_ts DESC LIMIT ?"
    rows = get_db().execute(sql, (*params, limit)).fetchall()
    return jsonify(riegos=[dict(r) for r in rows])


init_db()    # se ejecuta tambien al importar el modulo, para que funcione bajo gunicorn

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))