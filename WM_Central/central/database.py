# database.py, SQLite
#
# Tablas:
#   stations(id, ubicacion, status) -> estado de cada estacion (WS)
#   processed_messages(id_msg, ts) -> mensajes Kafka ya tratados (anti-duplicados)
#   riegos(id_solicitud, ws_id, solicitante, duracion_s, estado, creado_ts) -> cada peticion de riego aceptada y su estado 
#   telemetry_latest(ws_id, id_solicitud, caudal_lpm, volumen_l, ts) -> ultima medida de cada estacion que esta regando

import datetime
import sqlite3
import time

from WM_Central.central import config


def get_db_connection():
    # Conexion por hilo con busy_timeout para esperar si otro contenedor esta escribiendo
    # WAL se activa una sola vez en init_db() porque es persistente en el fichero .db
    conn = sqlite3.connect(config.DB_FILE, timeout=5.0)
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def init_db():
    # Activa modo WAL una sola vez y crea las tablas comunes si no existen
    # Reintenta un momento por si varios contenedores arrancan a la vez en Docker
    last_error = None
    for _ in range(5):
        conn = get_db_connection()
        try:
            conn.execute("PRAGMA journal_mode=WAL;")

            # TABLA STATIONS
            conn.execute("""
                CREATE TABLE IF NOT EXISTS stations (
                    id TEXT PRIMARY KEY,
                    ubicacion TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'DESCONECTADA',
                    token_hash TEXT,
                    aes_key TEXT,
                    block_reason TEXT,
                    registered_at INTEGER,
                    token_expires_at INTEGER
                )
            """)

            # Si ya existia una BD de P2, añade las columnas nuevas sin perder datos
            existing_cols = {
                row[1] for row in conn.execute("PRAGMA table_info(stations)").fetchall()
            }
            migrations = {
                "token_hash": "ALTER TABLE stations ADD COLUMN token_hash TEXT",
                "aes_key": "ALTER TABLE stations ADD COLUMN aes_key TEXT",
                "block_reason": "ALTER TABLE stations ADD COLUMN block_reason TEXT",
                "registered_at": "ALTER TABLE stations ADD COLUMN registered_at INTEGER",
                "token_expires_at": "ALTER TABLE stations ADD COLUMN token_expires_at INTEGER",
            }
            for col_name, alter_sql in migrations.items():
                if col_name not in existing_cols:
                    conn.execute(alter_sql)

            # TABLA ALERTAS CLIMATICAS (compartida con API_Central y WM_Registry)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS alertas_clima (
                    ws_id TEXT PRIMARY KEY,
                    ciudad TEXT NOT NULL,
                    motivo TEXT NOT NULL,
                    temp REAL NOT NULL,
                    ts INTEGER NOT NULL
                )
            """)

            # TABLA AUDITORIA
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

            # Evita ejecutar dos veces un mensaje que Kafka entregue repetido
            conn.execute("""
                CREATE TABLE IF NOT EXISTS processed_messages (
                    id_msg TEXT PRIMARY KEY,
                    ts INTEGER NOT NULL
                )
            """)

            # Los estados pueden ser PENDIENTE, EN_CURSO, FINALIZADO, ABORTADO
            conn.execute("""
                CREATE TABLE IF NOT EXISTS riegos (
                    id_solicitud TEXT PRIMARY KEY,
                    ws_id TEXT NOT NULL,
                    solicitante TEXT NOT NULL,
                    duracion_s INTEGER NOT NULL,
                    estado TEXT NOT NULL,
                    creado_ts INTEGER NOT NULL
                )
            """)

            # Ultima medida recibida de cada estacion que esta regando
            # Es una tabla aparte para no tener que modificar "riegos" en BDs que ya existan
            conn.execute("""
                CREATE TABLE IF NOT EXISTS telemetry_latest (
                    ws_id TEXT PRIMARY KEY,
                    id_solicitud TEXT NOT NULL,
                    caudal_lpm REAL NOT NULL,
                    volumen_l REAL NOT NULL,
                    ts INTEGER NOT NULL
                )
            """)

            # Pasada la ventana de MAX_AGE_S un duplicado ya se descartaria por ts
            # por eso guardar ids de hace mas de una hora no aporta nada
            conn.execute(
                "DELETE FROM processed_messages WHERE ts < ?",
                (int(time.time()) - 3600,)
            )
            conn.commit()
            return
        except sqlite3.OperationalError as exc:
            last_error = exc
            time.sleep(0.2)
        finally:
            conn.close()

    raise last_error


def reset_stations_on_startup():
    # Al arrancar, Central no conoce el estado real de ninguna WS hasta que esta
    # vuelva a conectar, asi que se fuerza DESCONECTADA para todas las que haya en BD
    conn = get_db_connection()
    # Un bloqueo de Central sobrevive al reinicio
    conn.execute("UPDATE stations SET status = 'DESCONECTADA' WHERE status != 'FUERA_DE_SERVICIO'")

    # Un riego que estuviera pendiente cuando cayo Central ya no se puede dar por bueno
    # Si no se cierra, bloquearia la estacion
    conn.execute(
        "UPDATE riegos SET estado = 'ABORTADO' WHERE estado IN ('PENDIENTE', 'EN_CURSO')"
    )
    # Y sus ultimas medidas ya no valen
    conn.execute("DELETE FROM telemetry_latest")
    conn.commit()

    rows = conn.execute("SELECT id, ubicacion, status FROM stations").fetchall()
    conn.close()

    # Lista lo que hay en BD
    if rows:
        print("Estaciones conocidas en BD (estado real pendiente de reconexion):")
        for station_id, location, status in rows:
            print(f"  - {station_id} | {location} | {status}")
    else:
        print("No hay estaciones registradas todavia en BD")


# si Central se cae a mitad, ese mensaje no se repite, el operario puede volver a pedir el riego
def already_processed(db, id_msg):
    cur = db.execute(
        "INSERT OR IGNORE INTO processed_messages (id_msg, ts) VALUES (?, ?)",
        (id_msg, int(time.time()))
    )
    db.commit()
    return cur.rowcount == 0


# Fecha y hora actual en UTC formato ISO para la tabla de auditoria
def utc_iso_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# Inserta un evento estructurado en audit_logs usando la conexion abierta (el commit lo hace quien llama)
def write_audit_log(db, actor, source_ip, action, details):
    db.execute(
        """
        INSERT INTO audit_logs (ts, actor, source_ip, action, details)
        VALUES (?, ?, ?, ?, ?)
        """,
        (utc_iso_now(), actor, source_ip, action, details)
    )