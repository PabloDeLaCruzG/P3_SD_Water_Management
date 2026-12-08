# kafka_utils.py - Utilidades de Kafka de WM_Central
#   - Productor unico (init_producer)
#   - Cifrado automatico AES-256-GCM en mensajes dirigidos a estaciones (topic wm.ws.<id>)
#   - Los mensajes a operarios (wm.fo.<id>) siguen en claro segun enunciado
#   - Validacion del sobre JSON comun y atajo notify()

import json
import time
import uuid

from confluent_kafka import Producer

from WM_Central.central import config
from WM_Central.central import crypto_utils
from WM_Central.central import database

# Productor unico de todo el programa, empieza en None y se crea al arrancar con init_producer()
producer = None


def init_producer(broker):
    global producer
    producer = Producer({"bootstrap.servers": broker})


# Callback de Kafka, avisa si un mensaje no se pudo entregar
def delivery_report(err, msg):
    if err is not None:
        print(f"[KAFKA] Delivery to {msg.topic()} failed: {err}")


# Obtiene la clave AES-256 vigente de una WS desde SQLite (o None si no tiene clave activa)
def _get_ws_aes_key(ws_id):
    conn = database.get_db_connection()
    try:
        row = conn.execute("SELECT aes_key FROM stations WHERE id = ?", (ws_id,)).fetchone()
        return row[0] if row else None
    finally:
        conn.close()


# Envuelve el payload en el JSON comun y lo publica; si va a una WS (wm.ws.<id>), lo cifra con AES-256-GCM
def publish_json(topic, msg_type, payload):
    if topic == config.TOPIC_SCREEN:
        return   # Es para la propia Central, no sale a Kafka

    envelope = {
        "tipo": msg_type,
        "id_msg": str(uuid.uuid4()),   # identificador unico para detectar duplicados
        "origen": "CENTRAL",
        "ts": int(time.time()),
        "payload": payload,
    }

    if topic.startswith("wm.ws."):
        ws_id = topic[len("wm.ws."):]
        aes_key = _get_ws_aes_key(ws_id)
        if not aes_key:
            print(f"[SEGURIDAD] No se envia {msg_type} a {ws_id}: la estacion no tiene clave AES activa")
            return
        try:
            raw_bytes = crypto_utils.encrypt_envelope(envelope, ws_id, aes_key)
        except crypto_utils.CryptoError as exc:
            print(f"[SEGURIDAD] Error cifrando mensaje para {ws_id}: {exc}")
            return
    else:
        # Operarios (wm.fo.*) no requieren cifrado segun el enunciado
        raw_bytes = json.dumps(envelope).encode(config.FORMAT)

    producer.produce(topic, value=raw_bytes, callback=delivery_report)
    producer.poll(0)


# Traduce el campo "origen" del mensaje al topic donde hay que contestar
def reply_topic(origin):
    if origin == "CENTRAL":
        return config.TOPIC_SCREEN
    kind, _, ident = origin.partition(":")
    if not ident:
        return None
    if kind == "FO":
        return f"wm.fo.{ident}"
    if kind == "WS":
        return f"wm.ws.{ident}"
    return None


# Valida que un diccionario cumple la estructura del sobre JSON comun
def validate_envelope(msg):
    if not isinstance(msg, dict) or any(f not in msg for f in config.REQUIRED_FIELDS):
        return None
    if not all(isinstance(msg[f], str) and msg[f] for f in ("tipo", "id_msg", "origen")):
        return None
    if isinstance(msg["ts"], bool) or not isinstance(msg["ts"], (int, float)):
        return None
    if not isinstance(msg["payload"], dict):
        return None
    return msg


# Convierte bytes JSON en claro en un diccionario validado
def parse_envelope(raw):
    try:
        msg = json.loads(raw.decode(config.FORMAT))
    except (ValueError, UnicodeDecodeError):
        return None
    return validate_envelope(msg)


# Informa al solicitante de como va su peticion (RECIBIDA, VALIDANDO, AUTORIZADA o DENEGADA)
def notify(topic, request_id, ws_id, state, reason=""):
    print(f"[ESTADO] {request_id[:8]} {ws_id}: {state} {reason}".rstrip())
    publish_json(topic, "ESTADO_SOLICITUD", {
        "id_solicitud": request_id,
        "ws_id": ws_id,
        "estado": state,
        "motivo": reason,
    })
