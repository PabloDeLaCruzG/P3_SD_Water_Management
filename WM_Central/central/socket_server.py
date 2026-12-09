# socket_server.py - Servidor de sockets TLS que atiende a los Monitores (WM_WS_M)
#
# Cada mensaje va precedido de una cabecera fija de HEADER bytes con su longitud.
# El contenido es "TIPO#campo#campo". Tipos: AUTH, SALUD, AVERIA.
# Cada Monitor mantiene una conexion TLS persistente atendida en su propio hilo.

import base64
import hashlib
import hmac
import os
import socket
import ssl
import threading
import time
import traceback

from WM_Central.central import config
from WM_Central.central import database
from WM_Central.central import irrigation
from WM_Central.central import kafka_utils

# ws_id -> socket TLS de su Monitor. Indica la conexion vigente de cada estacion.
# Lo tocan varios hilos, por eso siempre va protegido con active_ws_lock.
active_ws = {}
active_ws_lock = threading.Lock()


##################################################################
## CONTEXTO TLS DEL SERVIDOR

# Crea el contexto TLS del servidor cargando server.crt y server.key
def build_tls_context(cert_file=None, key_file=None):
    cert = cert_file or config.TLS_CERT_FILE
    key = key_file or config.TLS_KEY_FILE
    if not os.path.exists(cert) or not os.path.exists(key):
        raise FileNotFoundError(
            f"Faltan certificados TLS ({cert} / {key}). Ejecuta certs/gen_cert.py antes de arrancar WM_Central."
        )
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(certfile=cert, keyfile=key)
    return ctx


##################################################################
## MANEJO DE CADA TIPO DE TRAMA

# Calcula SHA-256 de un token para compararlo con token_hash de SQLite
def _hash_token(token):
    return hashlib.sha256(token.encode(config.FORMAT)).hexdigest()


# Trama: AUTH#id#token (recibida sobre el socket TLS)
# Si las credenciales son validas y no han caducado, genera una clave AES-256 unica y responde STATUS#OK#<aes_key_b64>
def handle_auth(conn, addr, args, db):
    client_ip = addr[0] if addr else "unknown"
    if len(args) != 3:
        conn.sendall("STATUS#ERROR#Formato esperado: AUTH#id#token".encode(config.FORMAT))
        return None

    _, station_id, token = args
    station_id = station_id.strip()
    token = token.strip()
    if not station_id or not token:
        conn.sendall("STATUS#ERROR#ID y token son obligatorios".encode(config.FORMAT))
        return None

    row = db.execute(
        "SELECT id, ubicacion, status, token_hash, block_reason, token_expires_at FROM stations WHERE id = ?",
        (station_id,),
    ).fetchone()
    if row is None:
        database.write_audit_log(db, station_id, client_ip, "AUTH_FAIL", "Estacion no registrada en WM_Registry")
        db.commit()
        print(f"[AUTH] Denegada {station_id} desde {client_ip}: no registrada en WM_Registry")
        conn.sendall("STATUS#ERROR#Estacion no registrada en WM_Registry".encode(config.FORMAT))
        return None

    _, location, current_status, stored_hash, block_reason, expires_at = row

    # Verificacion en tiempo constante del hash SHA-256 del token
    if not stored_hash or not hmac.compare_digest(_hash_token(token), stored_hash):
        database.write_audit_log(db, station_id, client_ip, "AUTH_FAIL", "Token invalido al autenticar en WM_Central")
        db.commit()
        print(f"[AUTH] Denegada {station_id} desde {client_ip}: token invalido")
        conn.sendall("STATUS#ERROR#Credenciales invalidas".encode(config.FORMAT))
        return None

    # Comprobacion de caducidad del token
    if expires_at is not None and int(time.time()) > expires_at:
        database.write_audit_log(db, station_id, client_ip, "AUTH_FAIL", "Token caducado al autenticar en WM_Central")
        db.commit()
        print(f"[AUTH] Denegada {station_id} desde {client_ip}: token caducado")
        conn.sendall("STATUS#ERROR#Token caducado".encode(config.FORMAT))
        return None

    # Genera una clave simetrica AES-256 unica de 32 bytes (256 bits) para esta estacion
    aes_key_b64 = base64.b64encode(os.urandom(32)).decode("ascii")

    # Decide el estado tras autenticar: respeta alerta climatica y bloqueo manual, pero recupera CLAVE_REVOCADA
    has_weather_alert = db.execute(
        "SELECT 1 FROM alertas_clima WHERE ws_id = ?",
        (station_id,),
    ).fetchone() is not None

    if has_weather_alert:
        new_status, new_reason = "FUERA_DE_SERVICIO", "CLIMA"
    elif current_status == "FUERA_DE_SERVICIO" and block_reason == "MANUAL":
        new_status, new_reason = "FUERA_DE_SERVICIO", "MANUAL"
    else:
        new_status, new_reason = "ACTIVADA", None

    db.execute(
        "UPDATE stations SET aes_key = ?, status = ?, block_reason = ? WHERE id = ?",
        (aes_key_b64, new_status, new_reason, station_id),
    )
    database.write_audit_log(
        db,
        station_id,
        client_ip,
        "AUTH_OK",
        f"Autenticacion TLS correcta en '{location}'; nueva clave AES-256 asignada (estado={new_status})",
    )
    db.commit()

    # Si venia de CLAVE_REVOCADA y vuelve a ACTIVADA, avisa al Engine para quitar el bloqueo
    if current_status == "FUERA_DE_SERVICIO" and new_status == "ACTIVADA" and kafka_utils.producer is not None:
        kafka_utils.publish_json(f"wm.ws.{station_id}", "ACTIVAR", {})

    print(f"[AUTH] {station_id} ({location}) autenticada desde {client_ip} -> {new_status} (clave AES-256 emitida)")
    conn.sendall(f"STATUS#OK#{aes_key_b64}".encode(config.FORMAT))
    return station_id


# Trama: SALUD#id#estado
def handle_health(conn, args, authed_ws_id):
    if authed_ws_id is None:
        conn.sendall("STATUS#ERROR#No autenticado".encode(config.FORMAT))
        return
    if len(args) != 3:
        conn.sendall("STATUS#ERROR#Se esperan 3 argumentos".encode(config.FORMAT))
        return

    _, station_id, status = args
    print(f"[SALUD] {station_id} -> {status}")
    conn.sendall("STATUS#OK#Salud recibida".encode(config.FORMAT))


# Trama: AVERIA#id#DETECTADA|RESUELTA
def handle_fault(conn, addr, args, db, authed_ws_id):
    client_ip = addr[0] if addr else "unknown"
    if authed_ws_id is None:
        conn.sendall("STATUS#ERROR#No autenticado".encode(config.FORMAT))
        return
    if len(args) != 3:
        conn.sendall("STATUS#ERROR#Se esperan 3 argumentos".encode(config.FORMAT))
        return

    _, station_id, event = args
    if station_id != authed_ws_id:
        conn.sendall("STATUS#ERROR#ID no coincide con la sesion autenticada".encode(config.FORMAT))
        return

    if event not in ("DETECTADA", "RESUELTA"):
        conn.sendall(f"STATUS#ERROR#Evento de averia desconocido: {event}".encode(config.FORMAT))
        return

    row = db.execute("SELECT status FROM stations WHERE id = ?", (station_id,)).fetchone()
    if row is None:
        print(f"[AVERIA] ID desconocido: {station_id}")
        conn.sendall(f"STATUS#ERROR#Estacion {station_id} no registrada".encode(config.FORMAT))
        return

    # El evento decide el nuevo estado salvo que Central la tenga bloqueada
    if row[0] == "FUERA_DE_SERVICIO":
        print(f"[AVERIA] {station_id} {event}: sigue FUERA_DE_SERVICIO (bloqueada por Central)")
    else:
        new_status = "FUGA" if event == "DETECTADA" else "ACTIVADA"
        db.execute("UPDATE stations SET status = ? WHERE id = ?", (new_status, station_id))
        print(f"[AVERIA] {station_id} -> {new_status}")

    audit_action = "LEAK_DETECTED" if event == "DETECTADA" else "LEAK_RESOLVED"
    database.write_audit_log(db, station_id, client_ip, audit_action, f"Evento de averia: {event}")
    db.commit()

    conn.sendall(f"STATUS#OK#Averia {event.lower()} registrada".encode(config.FORMAT))

    # Con una averia no se puede seguir regando asi que se cierran los riegos de la estacion
    if event == "DETECTADA":
        irrigation.abort_station_irrigations(db, station_id, "AVERIA")


##################################################################
## DESCONEXION

# Se llama cuando se cierra el socket de una estacion autenticada: pasa a DESCONECTADA y aborta riegos
def on_ws_disconnect(ws_id, conn, db, client_ip="unknown"):
    # Si el Monitor ya se reconecto por otro socket (o fue revocado/dado de baja), esta conexion ya no es la vigente
    with active_ws_lock:
        if active_ws.get(ws_id) is not conn:
            return
        del active_ws[ws_id]
        db.execute(
            "UPDATE stations SET status = 'DESCONECTADA' WHERE id = ? AND status != 'FUERA_DE_SERVICIO'",
            (ws_id,),
        )
        pending = db.execute(
            "SELECT id_solicitud, ws_id, solicitante FROM riegos WHERE ws_id = ? AND estado = 'PENDIENTE'",
            (ws_id,),
        ).fetchall()
        running = db.execute(
            "SELECT id_solicitud, ws_id, solicitante, creado_ts FROM riegos WHERE ws_id = ? AND estado = 'EN_CURSO'",
            (ws_id,),
        ).fetchall()
        database.write_audit_log(
            db,
            ws_id,
            client_ip,
            "WS_DISCONNECTED",
            f"Conexion TLS cerrada con {ws_id}; pasa a DESCONECTADA",
        )
        db.commit()

    print(f"[WS] {ws_id} desconectada")

    irrigation.abort_pending_irrigations(db, pending, "La estacion se desconecto")
    irrigation.abort_running_irrigations(db, running, "DESCONEXION")


##################################################################
## HILO DE CADA CLIENTE

# Lee exactamente n bytes del socket TLS, devuelve None si el otro extremo cierra la conexion
def recv_exact(conn, n):
    data = b""
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


# Atiende a un Monitor durante toda su conexion TLS en un hilo dedicado
def handle_client(raw_conn, addr, tls_context):
    client_ip = addr[0] if addr else "unknown"
    print(f"NEW TLS connection from {addr}")
    ws_id = None
    db = database.get_db_connection()
    conn = None

    try:
        # Handshake TLS con el Monitor usando server.crt y server.key
        conn = tls_context.wrap_socket(raw_conn, server_side=True)
    except (ssl.SSLError, OSError) as exc:
        print(f"[TLS] Handshake fallido desde {addr}: {exc}")
        database.write_audit_log(db, "UNKNOWN", client_ip, "TLS_HANDSHAKE_ERROR", f"Fallo TLS: {exc}")
        db.commit()
        db.close()
        raw_conn.close()
        return

    try:
        while True:
            header = recv_exact(conn, config.HEADER)
            if header is None:
                break

            msg_length = int(header.decode(config.FORMAT))
            body = recv_exact(conn, msg_length)
            if body is None:
                break
            msg = body.decode(config.FORMAT)

            args = msg.split("#")
            frame_type = args[0]

            # Nunca imprimimos el token completo en consola
            if frame_type == "AUTH":
                print(f"Received AUTH from {addr}: WS={args[1] if len(args) > 1 else '?'}")
                with active_ws_lock:
                    authed = handle_auth(conn, addr, args, db)
                    if authed:
                        # Si habia una conexion anterior de la misma WS, la sustituimos
                        old_conn = active_ws.get(authed)
                        active_ws[authed] = conn
                        ws_id = authed
                        if old_conn is not None and old_conn is not conn:
                            try:
                                old_conn.close()
                            except OSError:
                                pass
            elif frame_type == "REGISTRO":
                conn.sendall("STATUS#ERROR#Usa AUTH#id#token tras registrarte en WM_Registry".encode(config.FORMAT))
            elif frame_type == "SALUD":
                handle_health(conn, args, ws_id)
            elif frame_type == "AVERIA":
                handle_fault(conn, addr, args, db, ws_id)
            else:
                conn.sendall(f"STATUS#ERROR#Tipo de trama desconocido: {frame_type}".encode(config.FORMAT))

    except ConnectionResetError:
        print(f"Connection with {addr} reset abruptly")
    except (ssl.SSLError, OSError, ValueError) as exc:
        print(f"Connection with {addr} closed/failed: {exc}")
    finally:
        print(f"Closing connection {addr}")
        if ws_id:
            try:
                on_ws_disconnect(ws_id, conn, db, client_ip=client_ip)
            except Exception:
                traceback.print_exc()
        db.close()
        try:
            conn.close()
        except OSError:
            pass


##################################################################
## ARRANQUE DEL SERVIDOR

# Crea el socket TCP de escucha, devuelve (server, addr)
def create_server(port):
    host = "0.0.0.0"
    addr = (host, port)
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(addr)
    return server, addr


# Bucle principal: acepta conexiones y lanza un hilo TLS por cada Monitor
def run_server(server, addr, tls_context=None):
    ctx = tls_context or build_tls_context()
    server.listen()
    print(f"[TLS] {addr[0]}:{addr[1]} escuchando conexiones seguras de Monitores")

    while True:
        raw_conn, client_addr = server.accept()
        thread = threading.Thread(target=handle_client, args=(raw_conn, client_addr, ctx), daemon=True)
        thread.start()
        print("Active threads:", threading.active_count())
