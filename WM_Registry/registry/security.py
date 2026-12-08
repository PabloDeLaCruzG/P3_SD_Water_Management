# security.py - Hash SHA-256 de tokens, validacion de entrada y autenticacion Bearer

import hashlib
import hmac
import time
import time
import time

from flask import jsonify, request

from WM_Registry.registry import config, database


# Calcula el hash SHA-256 del token para no guardarlo ni compararlo en claro
def hash_token(token):
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


# Saca el token de la cabecera HTTP "Authorization: Bearer <token>"
def extract_bearer_token():
    auth_header = request.headers.get("Authorization", "")
    # split(" ", 1) parte solo por el primer espacio
    parts = auth_header.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    token = parts[1].strip()
    return token if token else None


# Devuelve la IP origen de la peticion HTTP
def get_client_ip():
    # remote_addr evita confiar en cabeceras X-Forwarded-For falsificables sin proxy delante
    return request.remote_addr or "unknown"


# Comprueba que el ID de estacion es valido (sin espacios ni '#')
def validate_ws_id(value):
    if not isinstance(value, str):
        return None
    clean = value.strip()
    if not config.WS_ID_PATTERN.match(clean):
        return None
    return clean


# Comprueba que la ubicacion es texto no vacio y sin '#'
def validate_location(value):
    if not isinstance(value, str):
        return None
    clean = value.strip()
    if not clean or len(clean) > 100 or "#" in clean:
        return None
    return clean


# Verifica que la WS existe, que el Bearer token coincide con su SHA-256 y que no ha caducado
# allow_expired=True se usa en DELETE para que una WS con token caducado pueda darse de baja y re-registrarse
def authenticate_station(conn, ws_id, allow_expired=False):
    row = conn.execute(
        "SELECT id, ubicacion, status, token_hash, token_expires_at FROM stations WHERE id = ?",
        (ws_id,),
    ).fetchone()
    if row is None:
        return None, (jsonify({"error": f"Estacion {ws_id} no registrada"}), 404)

    token = extract_bearer_token()
    stored_hash = row["token_hash"]
    # Si falta el token o es una fila vieja sin hash, se rechaza y se registra en auditoria
    if not token or not stored_hash:
        database.write_audit_log(
            conn,
            ws_id,
            get_client_ip(),
            "AUTH_FAIL",
            "Peticion a WM_Registry sin token Bearer valido",
        )
        conn.commit()
        return None, (jsonify({"error": "Token Bearer ausente o invalido"}), 401)

    # compare_digest tarda siempre lo mismo para evitar ataques de temporizacion
    if not hmac.compare_digest(hash_token(token), stored_hash):
        database.write_audit_log(
            conn,
            ws_id,
            get_client_ip(),
            "AUTH_FAIL",
            "Token incorrecto en peticion a WM_Registry",
        )
        conn.commit()
        return None, (jsonify({"error": "Token invalido"}), 401)

    # Comprueba la caducidad del token si no estamos en una baja
    expires_at = row["token_expires_at"]
    if not allow_expired and expires_at is not None and int(time.time()) > expires_at:
        database.write_audit_log(
            conn,
            ws_id,
            get_client_ip(),
            "AUTH_FAIL",
            "Token caducado en peticion a WM_Registry",
        )
        conn.commit()
        return None, (jsonify({"error": "Token caducado; date de baja y vuelve a registrarte"}), 401)

    return row, None