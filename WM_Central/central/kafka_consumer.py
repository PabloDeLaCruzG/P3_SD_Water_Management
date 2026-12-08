# kafka_consumer.py - Hilo que lee los mensajes de Kafka dirigidos a Central
#
# Flujo de cada mensaje:
#   bytes -> JSON externo -> si viene cifrado AES-256-GCM: descifra con la clave de la WS
#                         -> si viene en claro: solo se permite origen FO:* en solicitudes
#         -> validate_envelope -> caducado? -> duplicado? -> handler
# Topics que lee:
#   wm.central.solicitudes -> SOLICITUD_RIEGO, DETENER_RIEGO             (operario en claro o WS cifrada)
#   wm.central.telemetria  -> RESPUESTA_INICIO, TELEMETRIA, FIN_RIEGO   (siempre cifrado por WS)

import json
import time
import traceback

from confluent_kafka import Consumer, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

from WM_Central.central import config
from WM_Central.central import crypto_utils
from WM_Central.central import database
from WM_Central.central import irrigation
from WM_Central.central import kafka_utils

# Estaciones que han sufrido un error de descifrado reciente (para avisar al recuperarse)
_crypto_error_ws = set()


# Con el broker vacio, el topic aun no existe al suscribirse; durante el margen inicial no se muestra error
def should_ignore_consumer_error(err, started_at):
    return (err.code() == KafkaError.UNKNOWN_TOPIC_OR_PART
            and time.time() - started_at < config.STARTUP_GRACE_S)


# Registra una incidencia de descifrado en consola/panel y en audit_logs (visible en Front)
def _report_crypto_error(db, ws_id, detail_extra=""):
    label_ws = ws_id or "DESCONOCIDA"
    msg = f"Imposible conectar con WS {label_ws}. Mensajes no comprensibles."
    print(f"[SEGURIDAD] {msg}" + (f" ({detail_extra})" if detail_extra else ""))
    database.write_audit_log(
        db,
        label_ws,
        "KAFKA",
        "CRYPTO_ERROR",
        msg + (f" ({detail_extra})" if detail_extra else ""),
    )
    db.commit()
    if ws_id:
        _crypto_error_ws.add(ws_id)


# Desenvuelve un mensaje Kafka: descifra si viene con AES-256-GCM y rechaza mensajes en claro de WS
def unwrap_kafka_message(topic, raw, db):
    try:
        outer = json.loads(raw.decode(config.FORMAT))
    except (ValueError, UnicodeDecodeError):
        print(f"[KAFKA] Mensaje no JSON en {topic}, descartado")
        return None

    # Caso 1: sobre cifrado con AES-256-GCM (enviado por una WS)
    if crypto_utils.is_encrypted_payload(outer):
        ws_id = outer.get("ws_id")
        if not isinstance(ws_id, str) or not ws_id:
            _report_crypto_error(db, None, "sobre cifrado sin ws_id")
            return None

        row = db.execute("SELECT aes_key FROM stations WHERE id = ?", (ws_id,)).fetchone()
        aes_key = row[0] if row else None
        if not aes_key:
            _report_crypto_error(db, ws_id, "estacion sin clave AES activa en Central")
            return None

        try:
            inner = crypto_utils.decrypt_envelope(outer, aes_key, expected_ws_id=ws_id)
        except crypto_utils.CryptoError as exc:
            _report_crypto_error(db, ws_id, str(exc))
            return None

        msg = kafka_utils.validate_envelope(inner)
        if msg is None:
            _report_crypto_error(db, ws_id, "sobre interno mal formado")
            return None

        # Anti-suplantacion: el origen interno tiene que corresponder al ws_id del sobre cifrado
        if msg["origen"] != f"WS:{ws_id}":
            _report_crypto_error(db, ws_id, f"origen interno {msg['origen']} no coincide con {ws_id}")
            return None

        # Si venia de un error de clave y ahora descifra bien, avisamos de la recuperacion
        if ws_id in _crypto_error_ws:
            _crypto_error_ws.discard(ws_id)
            rec_msg = f"Comunicacion cifrada con WS {ws_id} restaurada."
            print(f"[SEGURIDAD] {rec_msg}")
            database.write_audit_log(db, ws_id, "KAFKA", "CRYPTO_RECOVERED", rec_msg)
            db.commit()

        return msg

    # Caso 2: mensaje en claro (solo permitido para operarios FO en wm.central.solicitudes)
    msg = kafka_utils.validate_envelope(outer)
    if msg is None:
        print(f"[KAFKA] Mensaje mal formado en {topic}, descartado")
        return None

    if topic == config.TOPIC_TELEMETRY or msg["origen"].startswith("WS:"):
        ws_id = msg["origen"].split(":", 1)[1] if msg["origen"].startswith("WS:") else None
        _report_crypto_error(db, ws_id, "mensaje de WS recibido sin cifrar")
        return None

    return msg


# Filtros comunes a cualquier mensaje; si falla uno, se descarta y se sigue
def process_kafka_message(topic, raw, db):
    msg = unwrap_kafka_message(topic, raw, db)
    if msg is None:
        return

    # No puede ser un mensaje antiguo en solicitudes
    if topic == config.TOPIC_REQ:
        age = time.time() - msg["ts"]
        if age > config.MAX_AGE_S:
            print(f"[KAFKA] Mensaje caducado descartado: {msg['tipo']} {msg['id_msg']} ({age:.0f}s)")
            return

    # No puede haberse procesado ya (TELEMETRIA se salta este filtro porque llega cada segundo)
    if msg["tipo"] != "TELEMETRIA" and database.already_processed(db, msg["id_msg"]):
        print(f"[KAFKA] Mensaje duplicado ignorado: {msg['id_msg']}")
        return

    tipo = msg["tipo"]
    if topic == config.TOPIC_REQ and tipo == "SOLICITUD_RIEGO":
        irrigation.handle_irrigation_request(msg, db)
    elif topic == config.TOPIC_REQ and tipo == "DETENER_RIEGO":
        irrigation.handle_stop_request(msg, db)
    elif topic == config.TOPIC_TELEMETRY and tipo == "RESPUESTA_INICIO":
        irrigation.handle_start_response(msg, db)
    elif topic == config.TOPIC_TELEMETRY and tipo == "TELEMETRIA":
        irrigation.handle_telemetry(msg, db)
    elif topic == config.TOPIC_TELEMETRY and tipo == "FIN_RIEGO":
        irrigation.handle_irrigation_end(msg, db)
    else:
        print(f"[KAFKA] Tipo no soportado en {topic}: {tipo}")


# Asegura que los topics de entrada de Central existen desde el segundo 0 (evita esperas de metadata en broker nuevo)
def _ensure_central_topics(broker):
    try:
        admin = AdminClient({"bootstrap.servers": broker})
        futures = admin.create_topics([
            NewTopic(config.TOPIC_REQ, num_partitions=1, replication_factor=1),
            NewTopic(config.TOPIC_TELEMETRY, num_partitions=1, replication_factor=1),
        ])
        for fut in futures.values():
            try:
                fut.result(timeout=3)
            except Exception:
                pass   # Si ya existian, seguimos sin problema
    except Exception:
        pass


# Cuerpo del hilo consumidor de Kafka de Central
def kafka_loop(broker):
    _ensure_central_topics(broker)
    db = database.get_db_connection()
    consumer = Consumer({
        "bootstrap.servers": broker,
        "group.id": config.KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "allow.auto.create.topics": True,
        # Refresca metadata cada 2 s en vez de 5 min por defecto si aparece un topic nuevo
        "topic.metadata.refresh.interval.ms": 2000,
    })
    consumer.subscribe([config.TOPIC_REQ, config.TOPIC_TELEMETRY])
    print(f"[KAFKA] Escuchando {config.TOPIC_REQ} y {config.TOPIC_TELEMETRY} (group.id={config.KAFKA_GROUP_ID})")

    started_at = time.time()
    last_expire_check = 0

    try:
        while True:
            # Cada 2s cierra los riegos PENDIENTE que la estacion no ha confirmado a tiempo
            if time.time() - last_expire_check >= 2:
                last_expire_check = time.time()
                try:
                    irrigation.expire_pending_irrigations(db)
                except Exception:
                    print("[RIEGO] Error cerrando riegos caducados:")
                    traceback.print_exc()

            m = consumer.poll(1.0)
            if m is None:
                continue
            if m.error():
                if should_ignore_consumer_error(m.error(), started_at):
                    continue
                print(f"[KAFKA] Error del consumidor: {m.error()}")
                continue

            try:
                process_kafka_message(m.topic(), m.value(), db)
            except Exception:
                print("[KAFKA] Error tratando un mensaje:")
                traceback.print_exc()
    finally:
        consumer.close()
        db.close()
