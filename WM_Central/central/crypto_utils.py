# crypto_utils.py - Cifrado autenticado AES-256-GCM para mensajes Kafka (WM_Central <-> WM_WS_E)
# Cada mensaje usa un nonce aleatorio de 12 bytes y ws_id como AAD (dato autenticado asociado)

import base64
import json
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

ENC_ALG = "AES-256-GCM"
NONCE_SIZE = 12   # 96 bits, tamaño estandar recomendado para AES-GCM
KEY_SIZE = 32     # 256 bits


class CryptoError(Exception):
    pass


# Decodifica la clave AES-256 desde base64 y comprueba que mide exactamente 32 bytes
def _decode_key(aes_key_b64):
    if not isinstance(aes_key_b64, str) or not aes_key_b64:
        raise CryptoError("Clave AES ausente")
    try:
        key = base64.b64decode(aes_key_b64.encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError) as exc:
        raise CryptoError("Clave AES con formato base64 invalido") from exc
    if len(key) != KEY_SIZE:
        raise CryptoError(f"La clave AES debe tener {KEY_SIZE} bytes")
    return key


# Cifra un diccionario JSON con AES-256-GCM y devuelve el sobre cifrado en bytes UTF-8
def encrypt_envelope(envelope_dict, ws_id, aes_key_b64):
    key = _decode_key(aes_key_b64)
    plaintext = json.dumps(envelope_dict).encode("utf-8")
    # Nonce unico por mensaje: en AES-GCM nunca se debe reutilizar nonce con la misma clave
    nonce = os.urandom(NONCE_SIZE)
    aad = ws_id.encode("utf-8")

    # AESGCM.encrypt devuelve ciphertext + tag de integridad de 16 bytes concatenados
    ciphertext = AESGCM(key).encrypt(nonce, plaintext, aad)
    wrapper = {
        "enc": ENC_ALG,
        "ws_id": ws_id,
        "nonce": base64.b64encode(nonce).decode("ascii"),
        "ciphertext": base64.b64encode(ciphertext).decode("ascii"),
    }
    return json.dumps(wrapper).encode("utf-8")


# True si el JSON recibido corresponde a un sobre cifrado AES-256-GCM
def is_encrypted_payload(data):
    return isinstance(data, dict) and data.get("enc") == ENC_ALG


# Descifra y verifica el tag GCM de un sobre recibido; lanza CryptoError si falla la clave o fue manipulado
def decrypt_envelope(wrapper_dict, aes_key_b64, expected_ws_id=None):
    if not is_encrypted_payload(wrapper_dict):
        raise CryptoError("Sobre no cifrado con AES-256-GCM")

    ws_id = wrapper_dict.get("ws_id")
    nonce_b64 = wrapper_dict.get("nonce")
    ct_b64 = wrapper_dict.get("ciphertext")
    if not all(isinstance(v, str) and v for v in (ws_id, nonce_b64, ct_b64)):
        raise CryptoError("Faltan campos en el sobre cifrado")

    if expected_ws_id is not None and ws_id != expected_ws_id:
        raise CryptoError(f"ws_id del sobre ({ws_id}) no coincide con {expected_ws_id}")

    key = _decode_key(aes_key_b64)
    try:
        nonce = base64.b64decode(nonce_b64.encode("ascii"), validate=True)
        ciphertext = base64.b64decode(ct_b64.encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError) as exc:
        raise CryptoError("Nonce o ciphertext en base64 invalido") from exc

    if len(nonce) != NONCE_SIZE:
        raise CryptoError("Tamaño de nonce invalido")

    try:
        # Si la clave no coincide o alguien manipulo el mensaje/ws_id, AESGCM lanza InvalidTag
        plaintext = AESGCM(key).decrypt(nonce, ciphertext, ws_id.encode("utf-8"))
    except InvalidTag as exc:
        raise CryptoError("Tag GCM invalido (clave distinta o mensaje manipulado)") from exc

    try:
        inner = json.loads(plaintext.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise CryptoError("Contenido descifrado no es JSON valido") from exc

    if not isinstance(inner, dict):
        raise CryptoError("El sobre interno debe ser un objeto JSON")
    return inner
