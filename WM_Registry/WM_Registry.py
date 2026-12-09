# WM_Registry.py - API REST (Flask + Gunicorn sobre HTTPS) para alta, baja y verificacion de WS

import argparse
import secrets
import sqlite3
import time

import requests
from flask import Flask, jsonify, request

from WM_Registry.registry import config, database, security

app = Flask(__name__)


# Avisa a WM_Central por red interna de Docker para que cierre el socket si la WS estaba conectada
def notify_central_unregister(ws_id):
    url = f"{config.CENTRAL_INTERNAL_URL.rstrip('/')}/internal/ws/{ws_id}/unregister"
    try:
        resp = requests.post(url, timeout=config.CENTRAL_NOTIFY_TIMEOUT_S)
        return resp.ok
    except requests.RequestException as exc:
        # Si Central aun no tiene este endpoint o esta caida, no rompemos la baja en SQLite
        app.logger.warning(f"No se pudo notificar baja de {ws_id} a WM_Central ({url}): {exc}")
        return False


# GET /health - Comprueba que el servicio y la BD responden
@app.route("/health", methods=["GET"])
def health():
    try:
        conn = database.get_db_connection()
        conn.execute("SELECT 1").fetchone()
        conn.close()
        return jsonify({"status": "ok", "service": "WM_Registry"}), 200
    except sqlite3.Error as exc:
        return jsonify({"status": "error", "error": str(exc)}), 500


# POST /stations - Da de alta una WS nueva, guarda solo el hash y devuelve el token una unica vez
@app.route("/stations", methods=["POST"])
def register_station():
    # silent=True devuelve None si el JSON viene mal formado en vez de lanzar error 500
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Cuerpo JSON invalido"}), 400

    ws_id = security.validate_ws_id(data.get("id"))
    if ws_id is None:
        return jsonify({
            "error": "Campo 'id' obligatorio (1-32 caracteres: letras, numeros, '-' o '_')"
        }), 400

    location = security.validate_location(data.get("ubicacion"))
    if location is None:
        return jsonify({
            "error": "Campo 'ubicacion' obligatorio (1-100 caracteres, sin '#')"
        }), 400

    # Token aleatorio criptografico de 256 bits (nunca usar random para credenciales)
    token = secrets.token_urlsafe(32)
    token_digest = security.hash_token(token)
    now_ts = int(time.time())
    expires_at = now_ts + config.TOKEN_TTL_S
    client_ip = security.get_client_ip()

    conn = database.get_db_connection()
    try:
        conn.execute(
            """
            INSERT INTO stations (id, ubicacion, status, token_hash, aes_key, block_reason, registered_at, token_expires_at)
            VALUES (?, ?, 'DESCONECTADA', ?, NULL, NULL, ?, ?)
            """,
            (ws_id, location, token_digest, now_ts, expires_at),
        )
        database.write_audit_log(
            conn,
            ws_id,
            client_ip,
            "WS_REGISTER",
            f"Alta completada en ubicacion '{location}' (TTL={config.TOKEN_TTL_S}s)",
        )
        conn.commit()
    except sqlite3.IntegrityError:
        # Si el ID ya existe, la PRIMARY KEY salta aqui y devolvemos 409 sin pisar su token
        database.write_audit_log(
            conn,
            ws_id,
            client_ip,
            "WS_REGISTER_CONFLICT",
            "Intento de alta con ID ya registrado",
        )
        conn.commit()
        return jsonify({"error": f"La estacion {ws_id} ya esta registrada"}), 409
    except sqlite3.Error as exc:
        return jsonify({"error": f"Error interno de base de datos: {exc}"}), 500
    finally:
        conn.close()

    return jsonify({
        "id": ws_id,
        "ubicacion": location,
        "token": token,
        "expires_at": expires_at,
    }), 201


# GET /stations/<ws_id> - Consulta datos basicos de una WS sin exponer token ni hash
@app.route("/stations/<ws_id>", methods=["GET"])
def get_station(ws_id):
    conn = database.get_db_connection()
    try:
        row = conn.execute(
            "SELECT id, ubicacion, status, registered_at, token_expires_at FROM stations WHERE id = ?",
            (ws_id,),
        ).fetchone()
    finally:
        conn.close()

    if row is None:
        return jsonify({"error": f"Estacion {ws_id} no registrada"}), 404

    return jsonify({
        "id": row["id"],
        "ubicacion": row["ubicacion"],
        "status": row["status"],
        "registered": True,
        "registered_at": row["registered_at"],
        "token_expires_at": row["token_expires_at"],
    }), 200


# PUT /stations/<ws_id> - Cambia la ubicacion de una WS autenticada con su Bearer token
@app.route("/stations/<ws_id>", methods=["PUT"])
def update_station(ws_id):
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Cuerpo JSON invalido"}), 400

    location = security.validate_location(data.get("ubicacion"))
    if location is None:
        return jsonify({
            "error": "Campo 'ubicacion' obligatorio (1-100 caracteres, sin '#')"
        }), 400

    conn = database.get_db_connection()
    try:
        row, error_resp = security.authenticate_station(conn, ws_id)
        if error_resp is not None:
            return error_resp

        old_location = row["ubicacion"]
        conn.execute(
            "UPDATE stations SET ubicacion = ? WHERE id = ?",
            (location, ws_id),
        )
        database.write_audit_log(
            conn,
            ws_id,
            security.get_client_ip(),
            "WS_UPDATE",
            f"Ubicacion actualizada de '{old_location}' a '{location}'",
        )
        conn.commit()
    except sqlite3.Error as exc:
        return jsonify({"error": f"Error interno de base de datos: {exc}"}), 500
    finally:
        conn.close()

    return jsonify({"id": ws_id, "ubicacion": location}), 200


# DELETE /stations/<ws_id> - Da de baja la WS (permite token caducado si su hash coincide) y avisa a Central
@app.route("/stations/<ws_id>", methods=["DELETE"])
def delete_station(ws_id):
    conn = database.get_db_connection()
    try:
        _, error_resp = security.authenticate_station(conn, ws_id, allow_expired=True)
        if error_resp is not None:
            return error_resp

        conn.execute("DELETE FROM stations WHERE id = ?", (ws_id,))
        conn.execute("DELETE FROM alertas_clima WHERE ws_id = ?", (ws_id,))
        try:
            # Limpia tambien el clima informativo si API_Central ya creo clima_actual
            conn.execute("DELETE FROM clima_actual WHERE ws_id = ?", (ws_id,))
        except sqlite3.OperationalError:
            pass
        database.write_audit_log(
            conn,
            ws_id,
            security.get_client_ip(),
            "WS_UNREGISTER",
            "Baja de estacion completada",
        )
        conn.commit()
    except sqlite3.Error as exc:
        return jsonify({"error": f"Error interno de base de datos: {exc}"}), 500
    finally:
        conn.close()

    central_notified = notify_central_unregister(ws_id)
    return jsonify({
        "status": "unregistered",
        "id": ws_id,
        "central_notified": central_notified,
    }), 200


# POST /stations/<ws_id>/verify - Comprueba si el Bearer token de la WS es valido
@app.route("/stations/<ws_id>/verify", methods=["POST"])
def verify_station(ws_id):
    conn = database.get_db_connection()
    try:
        _, error_resp = security.authenticate_station(conn, ws_id)
        if error_resp is not None:
            return error_resp

        database.write_audit_log(
            conn,
            ws_id,
            security.get_client_ip(),
            "AUTH_OK",
            "Verificacion de credencial exitosa en WM_Registry",
        )
        conn.commit()
    finally:
        conn.close()

    return jsonify({"valid": True, "id": ws_id}), 200


# Inicializa WAL y tablas al cargar la app (con --preload en Gunicorn corre una sola vez en el maestro)
database.init_db()


# Solo para pruebas directas sin Gunicorn; en produccion se arranca con gunicorn --preload
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="WM_Registry - Modo ejecucion directa (desarrollo)")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=5001)
    parser.add_argument("--cert", default="certs/server.crt")
    parser.add_argument("--key", default="certs/server.key")
    args = parser.parse_args()
    app.run(host=args.host, port=args.port, ssl_context=(args.cert, args.key))