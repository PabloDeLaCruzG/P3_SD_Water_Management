# Acceso SQLite compartido (modo WAL + busy_timeout) y auditoria

import datetime
import sqlite3
import time

from WM_Registry.registry import config


# Abre una conexion SQLite nueva para cada peticion
def get_db_connection():
    # busy_timeout es por conexion y no bloquea el fichero; evita errores si varios contenedores escriben a la vez
    conn = sqlite3.connect(config.DB_FILE, timeout=5.0)
    # Permite acceder a las columnas por nombre (row["id"]) en vez de por numero
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


# Activa modo WAL una sola vez y crea/migra las tablas comunes de P3 al arrancar
def init_db():
    # Reintenta un momento por si WM_Central y WM_Registry arrancan en el mismo instante en Docker
    last_error = None
    for _ in range(5):
        conn = get_db_connection()
        try:
            # WAL se guarda en la cabecera del .db, por eso solo se lanza aqui y no en cada peticion
            conn.execute("PRAGMA journal_mode=WAL;")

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
                row["name"] for row in conn.execute("PRAGMA table_info(stations)").fetchall()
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

            # Alertas meteorologicas por estacion (la rellena API_Central con datos de WM_W)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS alertas_clima (
                    ws_id TEXT PRIMARY KEY,
                    ciudad TEXT NOT NULL,
                    motivo TEXT NOT NULL,
                    temp REAL NOT NULL,
                    ts INTEGER NOT NULL
                )
            """)

            # Log estructurado compartido entre WM_Registry, WM_Central y API_Central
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


# Devuelve la fecha y hora actual en UTC formato ISO para auditoria
def utc_iso_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# Inserta un evento en audit_logs usando la conexion abierta (el commit lo hace quien llama)
def write_audit_log(conn, actor, source_ip, action, details):
    # Nunca guardar tokens en claro ni claves AES en details
    conn.execute(
        """
        INSERT INTO audit_logs (ts, actor, source_ip, action, details)
        VALUES (?, ?, ?, ?, ?)
        """,
        (utc_iso_now(), actor, source_ip, action, details),
    )