# control.py - Ordenes de Central a las estaciones (BLOQUEAR / ACTIVAR / CLIMA / BAJA)
#
# Las usan el menu de Central y el servidor interno (avisos de WM_Registry y API_Central).
# Cada funcion devuelve (ok, mensaje).
#
# Reglas de block_reason cuando status = 'FUERA_DE_SERVICIO':
#   - 'MANUAL': orden del operador de Central; solo la quita ACTIVAR (no una cancelacion de clima)
#   - 'CLIMA': alerta de helada/lluvia desde WM_W; si la WS estaba regando, termina el riego antes de pasar a FUERA_DE_SERVICIO
#   - 'CLAVE_REVOCADA': claves restauradas por Central; solo vuelve tras re-autenticarse
#   - ACTIVAR deja la estacion en ACTIVADA si su Monitor esta conectado, y en DESCONECTADA si no lo esta

from WM_Central.central import database
from WM_Central.central import irrigation
from WM_Central.central import kafka_utils
from WM_Central.central import socket_server


# Lista (id, ubicacion, status) de todas las estaciones, util para el menu ("a una o a todas") y el panel
def list_stations(db):
    return db.execute("SELECT id, ubicacion, status FROM stations ORDER BY id").fetchall()


# True si el Monitor de esa estacion tiene ahora mismo una conexion abierta con Central
def is_connected(ws_id):
    with socket_server.active_ws_lock:
        return ws_id in socket_server.active_ws


# Publica un comando al Engine por Kafka solo si el productor ya esta inicializado
def _publish_engine_command(ws_id, command):
    if kafka_utils.producer is not None:
        kafka_utils.publish_json(f"wm.ws.{ws_id}", command, {})


# Bloquea una estacion (manual por defecto o por revocacion), aborta sus riegos y manda BLOQUEAR al Engine
def block_station(db, ws_id, reason="MANUAL", source_ip="CENTRAL"):
    row = db.execute("SELECT status FROM stations WHERE id = ?", (ws_id,)).fetchone()
    if row is None:
        return False, f"Estacion {ws_id} no registrada"
    if row[0] == "FUERA_DE_SERVICIO":
        # Si ya estaba bloqueada por clima y ahora llega un bloqueo manual/revocacion, actualizamos el motivo
        db.execute("UPDATE stations SET block_reason = ? WHERE id = ?", (reason, ws_id))
        db.commit()
        return False, f"{ws_id} ya esta fuera de servicio"

    # Primero el estado, para que al cerrar los riegos la estacion no vuelva a ACTIVADA
    db.execute(
        "UPDATE stations SET status = 'FUERA_DE_SERVICIO', block_reason = ? WHERE id = ?",
        (reason, ws_id),
    )
    database.write_audit_log(
        db,
        ws_id,
        source_ip,
        "STATUS_CHANGE",
        f"Bloqueo ({reason}): {row[0]} -> FUERA_DE_SERVICIO",
    )
    db.commit()

    # Cierra los riegos abiertos, avisa a sus solicitantes y manda DETENER_RIEGO por cada uno
    irrigation.abort_station_irrigations(db, ws_id, "BLOQUEO", "La estacion ha sido bloqueada por Central")

    # Orden de estado al Engine (que ademas finaliza cualquier riego que le quedara)
    _publish_engine_command(ws_id, "BLOQUEAR")
    print(f"[CENTRAL] {ws_id} -> FUERA_DE_SERVICIO ({reason}, previo: {row[0]})")
    return True, f"{ws_id} bloqueada (FUERA_DE_SERVICIO)"


# Activa una estacion bloqueada y limpia su block_reason
def activate_station(db, ws_id, source_ip="CENTRAL"):
    row = db.execute("SELECT status FROM stations WHERE id = ?", (ws_id,)).fetchone()
    if row is None:
        return False, f"Estacion {ws_id} no registrada"
    if row[0] != "FUERA_DE_SERVICIO":
        return False, f"{ws_id} no esta fuera de servicio (estado: {row[0]})"

    new_status = "ACTIVADA" if is_connected(ws_id) else "DESCONECTADA"
    db.execute(
        "UPDATE stations SET status = ?, block_reason = NULL WHERE id = ? AND status = 'FUERA_DE_SERVICIO'",
        (new_status, ws_id),
    )
    database.write_audit_log(
        db,
        ws_id,
        source_ip,
        "STATUS_CHANGE",
        f"Activacion manual: FUERA_DE_SERVICIO -> {new_status}",
    )
    db.commit()

    _publish_engine_command(ws_id, "ACTIVAR")
    print(f"[CENTRAL] {ws_id} -> {new_status} (activada por Central)")
    return True, f"{ws_id} activada ({new_status})"


# Aplica una alerta climatica recibida desde API_Central (origen WM_W)
# Si la WS esta regando, deja acabar el riego actual y al cerrarse pasara a FUERA_DE_SERVICIO
def apply_weather_alert(db, ws_id, ciudad="", motivo="CLIMA", temp=None, source_ip="API_Central"):
    row = db.execute(
        "SELECT status, block_reason FROM stations WHERE id = ?",
        (ws_id,),
    ).fetchone()
    desc_temp = f" ({temp:.1f} C)" if isinstance(temp, (int, float)) else ""
    detail = f"Alerta {motivo} en {ciudad or 'ciudad desconocida'}{desc_temp}"

    if row is None:
        database.write_audit_log(db, ws_id, source_ip, "WEATHER_ALERT", f"{detail} (WS aun no registrada)")
        db.commit()
        print(f"[CLIMA] {ws_id}: {detail} (WS aun no registrada)")
        return True, f"Alerta registrada para {ws_id} (aun no dada de alta)"

    status, block_reason = row

    if status == "FUERA_DE_SERVICIO":
        # No pisamos un bloqueo MANUAL ni CLAVE_REVOCADA
        if not block_reason:
            db.execute("UPDATE stations SET block_reason = 'CLIMA' WHERE id = ?", (ws_id,))
        database.write_audit_log(db, ws_id, source_ip, "WEATHER_ALERT", f"{detail} (ya estaba bloqueada: {block_reason or 'CLIMA'})")
        db.commit()
        return True, f"{ws_id} ya estaba FUERA_DE_SERVICIO"

    if status == "REGANDO":
        # Requisito del enunciado: el riego en curso termina normal y luego pasa a FUERA_DE_SERVICIO
        database.write_audit_log(
            db,
            ws_id,
            source_ip,
            "WEATHER_ALERT",
            f"{detail}; riego en curso finalizara antes de pasar a FUERA_DE_SERVICIO",
        )
        db.commit()
        print(f"[CLIMA] {ws_id}: {detail} -> esperando fin de riego en curso para bloquear")
        return True, f"{ws_id} esta regando; pasara a FUERA_DE_SERVICIO al finalizar"

    # Si estaba ACTIVADA, DESCONECTADA o FUGA pasa directamente a FUERA_DE_SERVICIO por clima
    db.execute(
        "UPDATE stations SET status = 'FUERA_DE_SERVICIO', block_reason = 'CLIMA' WHERE id = ?",
        (ws_id,),
    )
    database.write_audit_log(db, ws_id, source_ip, "WEATHER_ALERT", f"{detail}; {status} -> FUERA_DE_SERVICIO")
    db.commit()

    # Deniega riegos PENDIENTE que todavia no habian empezado
    pending = db.execute(
        "SELECT id_solicitud, ws_id, solicitante FROM riegos WHERE ws_id = ? AND estado = 'PENDIENTE'",
        (ws_id,),
    ).fetchall()
    irrigation.abort_pending_irrigations(db, pending, f"Alerta climatica ({motivo})", stop_reason="BLOQUEO")

    _publish_engine_command(ws_id, "BLOQUEAR")
    print(f"[CLIMA] {ws_id}: {detail} -> FUERA_DE_SERVICIO")
    return True, f"{ws_id} pasada a FUERA_DE_SERVICIO por clima ({motivo})"


# Cancela una alerta climatica y restaura la WS solo si estaba bloqueada por motivo 'CLIMA'
def clear_weather_alert(db, ws_id, source_ip="API_Central"):
    row = db.execute(
        "SELECT status, block_reason FROM stations WHERE id = ?",
        (ws_id,),
    ).fetchone()
    if row is None:
        database.write_audit_log(db, ws_id, source_ip, "WEATHER_CLEAR", "Alerta cancelada (WS no registrada)")
        db.commit()
        return True, f"Alerta cancelada ({ws_id} no registrada)"

    status, block_reason = row

    if status == "FUERA_DE_SERVICIO" and block_reason == "CLIMA":
        new_status = "ACTIVADA" if is_connected(ws_id) else "DESCONECTADA"
        db.execute(
            "UPDATE stations SET status = ?, block_reason = NULL WHERE id = ? AND status = 'FUERA_DE_SERVICIO'",
            (new_status, ws_id),
        )
        database.write_audit_log(
            db,
            ws_id,
            source_ip,
            "WEATHER_CLEAR",
            f"Clima favorable; restaurada FUERA_DE_SERVICIO -> {new_status}",
        )
        db.commit()
        _publish_engine_command(ws_id, "ACTIVAR")
        print(f"[CLIMA] {ws_id}: alerta cancelada -> {new_status}")
        return True, f"{ws_id} restaurada ({new_status})"

    if status == "FUERA_DE_SERVICIO":
        # Protege bloqueos manuales o revocaciones de clave frente a cancelaciones de clima
        database.write_audit_log(
            db,
            ws_id,
            source_ip,
            "WEATHER_CLEAR",
            f"Alerta cancelada, pero sigue FUERA_DE_SERVICIO por {block_reason or 'MANUAL'}",
        )
        db.commit()
        print(f"[CLIMA] {ws_id}: alerta cancelada pero sigue bloqueada por {block_reason or 'MANUAL'}")
        return True, f"Alerta cancelada; {ws_id} sigue bloqueada por {block_reason or 'MANUAL'}"

    database.write_audit_log(db, ws_id, source_ip, "WEATHER_CLEAR", f"Alerta cancelada (estado actual: {status})")
    db.commit()
    print(f"[CLIMA] {ws_id}: alerta cancelada (estado actual: {status})")
    return True, f"Alerta cancelada en {ws_id} (estado: {status})"


# Aplica en caliente la baja de una WS avisada por WM_Registry: cierra su socket y aborta riegos
def force_unregister_station(db, ws_id, source_ip="WM_Registry"):
    # Quita el socket de active_ws antes de cerrarlo para que on_ws_disconnect no duplique el cierre
    with socket_server.active_ws_lock:
        conn = socket_server.active_ws.pop(ws_id, None)

    socket_closed = False
    if conn is not None:
        try:
            conn.close()
            socket_closed = True
        except OSError:
            pass

    irrigation.abort_station_irrigations(db, ws_id, "BAJA", "La estacion ha sido dada de baja en WM_Registry")
    db.execute("DELETE FROM telemetry_latest WHERE ws_id = ?", (ws_id,))
    database.write_audit_log(
        db,
        ws_id,
        source_ip,
        "WS_DISCONNECT_UNREGISTER",
        f"Baja aplicada en Central (socket_cerrado={socket_closed})",
    )
    db.commit()

    _publish_engine_command(ws_id, "BLOQUEAR")
    print(f"[CENTRAL] Baja en caliente de {ws_id} aplicada (socket_cerrado={socket_closed})")
    return True, f"Baja aplicada en Central para {ws_id}"


# Restaura (revoca) la clave simetrica de una WS: borra aes_key, pasa a FUERA_DE_SERVICIO y corta su socket TLS
# La estacion tendra que volver a autenticarse desde el menu de WM_WS_M para recibir nueva clave
def revoke_keys(db, ws_id, source_ip="CENTRAL"):
    row = db.execute("SELECT status FROM stations WHERE id = ?", (ws_id,)).fetchone()
    if row is None:
        return False, f"Estacion {ws_id} no registrada"

    # Primero deja el estado FUERA_DE_SERVICIO (CLAVE_REVOCADA) y avisa al Engine mientras aun existe la clave vieja
    db.execute(
        "UPDATE stations SET status = 'FUERA_DE_SERVICIO', block_reason = 'CLAVE_REVOCADA' WHERE id = ?",
        (ws_id,),
    )
    database.write_audit_log(
        db,
        ws_id,
        source_ip,
        "KEY_REVOKED",
        f"Claves restauradas/revocadas por Central (previo: {row[0]}) -> FUERA_DE_SERVICIO",
    )
    db.commit()

    # Cierra riegos abiertos y bloquea al Engine usando la clave anterior para que entienda la orden de parada
    irrigation.abort_station_irrigations(db, ws_id, "CLAVE_REVOCADA", "Claves revocadas por Central")
    _publish_engine_command(ws_id, "BLOQUEAR")

    # Ahora borra la clave simetrica en BD: ningun mensaje cifrado con la clave vieja volvera a ser aceptado
    db.execute("UPDATE stations SET aes_key = NULL WHERE id = ?", (ws_id,))
    db.commit()

    # Quita el socket de active_ws, avisa con REVOKED y lo cierra para forzar re-autenticacion manual
    with socket_server.active_ws_lock:
        conn = socket_server.active_ws.pop(ws_id, None)

    if conn is not None:
        try:
            conn.sendall("REVOKED#Claves revocadas por Central".encode("utf-8"))
        except OSError:
            pass
        try:
            conn.close()
        except OSError:
            pass

    print(f"[CENTRAL] {ws_id}: claves revocadas -> FUERA_DE_SERVICIO (debe re-autenticarse)")
    return True, f"Claves de {ws_id} revocadas (FUERA_DE_SERVICIO)"


# Restaura (revoca) las claves de una WS: borra aes_key, pasa a FUERA_DE_SERVICIO y corta su socket TLS
# La WS tendra que volver a autenticarse desde el menu de WM_WS_M para recibir clave nueva
def revoke_keys(db, ws_id, source_ip="CENTRAL"):
    row = db.execute("SELECT status FROM stations WHERE id = ?", (ws_id,)).fetchone()
    if row is None:
        return False, f"Estacion {ws_id} no registrada"

    db.execute(
        "UPDATE stations SET aes_key = NULL, status = 'FUERA_DE_SERVICIO', block_reason = 'CLAVE_REVOCADA' "
        "WHERE id = ?",
        (ws_id,),
    )
    database.write_audit_log(
        db,
        ws_id,
        source_ip,
        "KEY_REVOKED",
        f"Claves revocadas por Central (previo: {row[0]}); requiere nueva autenticacion desde WM_WS_M",
    )
    db.commit()

    # Cierra cualquier riego abierto y ordena BLOQUEAR al Engine
    irrigation.abort_station_irrigations(db, ws_id, "CLAVE_REVOCADA", "Claves revocadas por Central")
    _publish_engine_command(ws_id, "BLOQUEAR")

    # Avisa al Monitor y cierra su socket TLS para forzar nueva autenticacion manual
    with socket_server.active_ws_lock:
        conn = socket_server.active_ws.pop(ws_id, None)

    socket_closed = False
    if conn is not None:
        try:
            conn.sendall("REVOKED#Claves revocadas por Central".encode("utf-8"))
        except OSError:
            pass
        try:
            conn.close()
            socket_closed = True
        except OSError:
            pass

    print(f"[CENTRAL] Claves de {ws_id} revocadas -> FUERA_DE_SERVICIO (socket_cerrado={socket_closed})")
    return True, f"Claves de {ws_id} revocadas (FUERA_DE_SERVICIO; re-autenticar desde WM_WS_M)"
