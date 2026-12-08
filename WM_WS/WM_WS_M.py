# WM_WS_M.py - Monitor de la Watering Station
# Se registra/da de baja en WM_Registry por HTTPS, se autentica en WM_Central por socket TLS,
# pasa la clave AES-256 al Engine (WM_WS_E) y vigila su salud cada segundo

import argparse
import os
import select
import socket
import ssl
import threading
import time

# Permite importar registry_client tanto desde la raiz del repo como dentro de Docker (WM_WS/)
try:
    from WM_WS.registry_client import RegistryClient
except ImportError:
    from registry_client import RegistryClient

HEADER = 64
FORMAT = "utf-8"
HEALTH_INTERVAL = 1   # segundos entre comprobaciones de salud al Engine
ENGINE_TIMEOUT = 2    # segundos que se espera la respuesta del Engine


# Lee los argumentos de consola (los 5 de P2 mas los parametros de WM_Registry y certificado TLS)
def parse_args():
    parser = argparse.ArgumentParser(
        description="WM_WS_M - Monitor de la Watering Station"
    )
    parser.add_argument(
        "Port_Engine",
        type=int,
        help="Puerto en el que escucha al Engine (WM_WS_E)",
    )
    parser.add_argument(
        "Port_Central",
        type=int,
        help="Puerto TLS de la Central a la que se comunica (WM_Central)",
    )
    parser.add_argument(
        "IP_Central",
        type=str,
        help="IP de la Central a la que comunica (WM_Central)",
    )
    parser.add_argument(
        "WS_ID",
        type=str,
        help="Identificador unico de la Watering Station",
    )
    parser.add_argument(
        "WS_Location",
        type=str,
        help="Ubicacion de la Watering Station",
    )
    parser.add_argument(
        "--registry",
        type=str,
        required=True,
        help="URL HTTPS de WM_Registry, p. ej. https://127.0.0.1:5001",
    )
    parser.add_argument(
        "--cert",
        type=str,
        default="certs/server.crt",
        help="Ruta al certificado server.crt para validar TLS (por defecto: certs/server.crt)",
    )
    parser.add_argument(
        "--token-dir",
        type=str,
        default=".",
        help="Carpeta donde se guarda .token_<WS_ID> (por defecto: carpeta actual)",
    )
    return parser.parse_args()


# Envia un mensaje precedido de una cabecera fija de HEADER bytes con su longitud
def send(conn, msg):
    data = msg.encode(FORMAT)
    header = str(len(data)).encode(FORMAT)
    header += b" " * (HEADER - len(header))
    conn.sendall(header + data)


# Lee exactamente n bytes del socket (recv puede devolver menos bytes de los pedidos)
def recv_exact(conn, n):
    data = b""
    while len(data) < n:
        chunk = conn.recv(n - len(data))
        if not chunk:
            return None  # el otro extremo cerro la conexion
        data += chunk
    return data


# Lee un mensaje completo respetando la cabecera de longitud de HEADER bytes
def recv(conn):
    header = recv_exact(conn, HEADER)
    if header is None:
        return None
    length = int(header.decode(FORMAT).strip())
    body = recv_exact(conn, length)
    if body is None:
        return None
    return body.decode(FORMAT)


# Envia AUTH#id#token por el socket TLS y devuelve la clave AES-256 (base64) si Central acepta, o None si rechaza
def authenticate_in_central(central_tls, ws_id, token):
    send(central_tls, f"AUTH#{ws_id}#{token}")
    response = central_tls.recv(4096).decode(FORMAT)
    if response.startswith("STATUS#OK#"):
        aes_key_b64 = response.split("#", 2)[2].strip()
        if not aes_key_b64:
            print("[Monitor] Central contesto OK pero no envio clave AES")
            return None
        # Nunca imprimimos la clave AES completa por pantalla
        print(f"[Monitor] Autenticacion TLS correcta; clave AES-256 recibida ({aes_key_b64[:6]}...)")
        return aes_key_b64

    print(f"[Monitor] Central rechazo la autenticacion: {response or 'sin respuesta'}")
    return None


# Conexion TLS con Central protegida con lock (la usan el hilo del menu y el hilo que vigila al Engine)
class CentralLink:
    RETRY_INTERVAL = 3   # segundos minimos entre intentos de reconexion automatica

    def __init__(self, ip, port, ws_id, location, cert_path):
        self.ip = ip
        self.port = port
        self.ws_id = ws_id
        self.location = location
        self.cert_path = cert_path
        self.token = None
        self.aes_key = None
        self.key_version = 0       # Sube cada vez que llega una clave nueva o se borra (avisa al Engine)
        self.sock = None
        self.enabled = False       # Solo reconecta automaticamente cuando ya hubo autenticacion previa
        self.revoked = False       # True si Central revoco claves (exige re-autenticacion manual)
        self.reconnected = False   # True tras una reconexion, lo consume engine_handler
        self.last_try = 0
        self.lock = threading.RLock()

    # Actualiza la ubicacion si se cambia desde el menu
    def set_location(self, new_location):
        with self.lock:
            self.location = new_location

    # Devuelve (version, clave_aes_b64) de forma segura para que engine_handler detecte cambios de clave
    def get_key_snapshot(self):
        with self.lock:
            return self.key_version, self.aes_key

    # Abre socket TLS validando server.crt y envia AUTH#id#token. True si Central acepta
    def connect(self, token=None):
        with self.lock:
            if token is not None:
                self.token = token
            if not self.token:
                print("[Monitor] No hay token local para autenticar en WM_Central")
                return False
            if not os.path.exists(self.cert_path):
                print(f"[Monitor] Certificado TLS no encontrado en '{self.cert_path}'")
                return False

            self._close_socket()
            self.last_try = time.time()
            raw_sock = None
            tls_sock = None
            try:
                # Valida firma y SAN del servidor (nunca CERT_NONE ni check_hostname=False)
                ctx = ssl.create_default_context(cafile=self.cert_path)
                raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                raw_sock.settimeout(5)
                raw_sock.connect((self.ip, self.port))
                tls_sock = ctx.wrap_socket(raw_sock, server_hostname=self.ip)
                print(f"[Monitor] Canal TLS establecido con Central ({self.ip}:{self.port}, {tls_sock.version()})")

                aes_key_b64 = authenticate_in_central(tls_sock, self.ws_id, self.token)
                if not aes_key_b64:
                    tls_sock.close()
                    # Si Central rechazo credenciales/caducidad no insistimos en bucle
                    self.enabled = False
                    return False
            except ssl.SSLError as exc:
                print(f"[Monitor] Error TLS al validar WM_Central: {exc}")
                self._safe_close(tls_sock or raw_sock)
                self.enabled = False
                return False
            except OSError as exc:
                print(f"[Monitor] Imposible conectar con WM_Central ({self.ip}:{self.port}): {exc}")
                self._safe_close(tls_sock or raw_sock)
                return False

            self.sock = tls_sock
            self.aes_key = aes_key_b64
            self.key_version += 1
            self.enabled = True
            self.revoked = False
            return True

    # True si el socket TLS sigue abierto; detecta tambien si Central mando REVOKED# antes de cerrar
    # En SSLSocket no se puede usar MSG_PEEK, por eso comprobamos pending()/select() y leemos si hay datos
    def alive(self):
        with self.lock:
            if self.sock is None:
                return False
            try:
                has_data = self.sock.pending() > 0
                if not has_data:
                    readable, _, _ = select.select([self.sock], [], [], 0)
                    has_data = bool(readable)
                if not has_data:
                    return True

                prev_timeout = self.sock.gettimeout()
                self.sock.settimeout(0.2)
                try:
                    chunk = self.sock.recv(2048)
                finally:
                    if self.sock is not None:
                        self.sock.settimeout(prev_timeout)

                if not chunk:
                    self._close_socket()
                    return False

                msg = chunk.decode(FORMAT, errors="replace")
                if msg.startswith("REVOKED#"):
                    # Revocacion explicita: se desactiva reconexion automatica para exigir opcion 5 del menu
                    self.enabled = False
                    self.revoked = True
                    self.aes_key = None
                    self.key_version += 1
                    self._close_socket()
                    print("\n[Monitor] AVISO: Claves revocadas por WM_Central. Usa la opcion 5 para re-autenticarte.")
                    return False
                return True
            except socket.timeout:
                return True
            except (ssl.SSLError, OSError):
                self._close_socket()
                return False

    # Comprueba la conexion y, si esta habilitada y se cayo Central, reconecta cada RETRY_INTERVAL s
    def ensure(self):
        with self.lock:
            if not self.enabled:
                return False
            if self.alive():
                return True
            if not self.enabled:
                # alive() pudo desactivar enabled si recibio REVOKED#
                return False
            if time.time() - self.last_try < self.RETRY_INTERVAL:
                return False
            print("\n[Monitor] Conexion con Central perdida, reintentando...")
            if self.connect():
                self.reconnected = True
                print("[Monitor] Reconectado y re-autenticado en Central")
                return True
            return False

    # Envia un mensaje a Central por TLS y lee su respuesta. True si Central contesto
    def notify(self, msg):
        with self.lock:
            if not self.ensure():
                return False
            try:
                print(f"\n[Monitor] -> Central: {msg}")
                send(self.sock, msg)
                response = self.sock.recv(2048).decode(FORMAT)
            except (ssl.SSLError, OSError):
                self._close_socket()
                return False
            if not response:
                self._close_socket()
                return False
            if response.startswith("REVOKED#"):
                self.enabled = False
                self.revoked = True
                self.aes_key = None
                self.key_version += 1
                self._close_socket()
                print("\n[Monitor] AVISO: Claves revocadas por WM_Central. Usa la opcion 5 para re-autenticarte.")
                return False
            print(f"[Monitor] <- Central: {response}")
            return True

    @staticmethod
    def _safe_close(sock_obj):
        if sock_obj is not None:
            try:
                sock_obj.close()
            except OSError:
                pass

    # Cierra el socket actual sin tocar el flag enabled (uso interno)
    def _close_socket(self):
        if self.sock is not None:
            self._safe_close(self.sock)
            self.sock = None

    # Desconecta de Central, borra la clave AES de memoria y desactiva la reconexion automatica
    def disconnect(self):
        with self.lock:
            self.enabled = False
            self.revoked = False
            if self.aes_key is not None:
                self.aes_key = None
                self.key_version += 1
            self._close_socket()


# Envia al Engine la clave AES-256 actual (o KEY#CLEAR si se borro) por el socket local
def sync_key_to_engine(engine, link, last_sent_version):
    version, aes_key = link.get_key_snapshot()
    if version == last_sent_version:
        return last_sent_version
    if aes_key:
        send(engine, f"KEY#{aes_key}")
    elif last_sent_version != -1:
        send(engine, "KEY#CLEAR")
    return version


# Vigila a un Engine conectado: le manda su ID, sincroniza su clave AES-256 y consulta SALUD cada segundo
def engine_handler(engine, link, id_ws, en_averia, stop_event):
    engine.settimeout(ENGINE_TIMEOUT)
    send(engine, f"ID#{id_ws}")
    last_key_version = sync_key_to_engine(engine, link, -1)
    last_print = 0

    while not stop_event.is_set():
        connection_lost = False
        resp = None

        try:
            # Si hubo autenticacion o revocacion desde el menu, actualiza la clave en el Engine
            last_key_version = sync_key_to_engine(engine, link, last_key_version)
            send(engine, "SALUD")
            resp = recv(engine)
            if resp is None:
                connection_lost = True
        except socket.timeout:
            resp = None
        except OSError:
            connection_lost = True

        # Latido visible cada 10 s solo para confirmar que el Engine responde
        if time.time() - last_print >= 10:
            print(f"\n[Monitor] {id_ws}: Engine {'OK' if resp == 'OK' else 'KO'} (comprobacion cada {HEALTH_INTERVAL}s)")
            last_print = time.time()

        # Si estamos conectados a Central, mantiene el enlace y reenvia averia tras reconexion
        link.ensure()
        if link.reconnected:
            link.reconnected = False
            if en_averia:
                link.notify(f"AVERIA#{id_ws}#DETECTADA")

        # El cambio de estado solo cuenta si Central recibio el aviso
        if resp != "OK" and not en_averia:
            if link.notify(f"AVERIA#{id_ws}#DETECTADA"):
                en_averia = True
        elif resp == "OK" and en_averia:
            if link.notify(f"AVERIA#{id_ws}#RESUELTA"):
                en_averia = False

        if connection_lost:
            print("\n[Monitor] Conexion con el Engine perdida")
            return en_averia

        stop_event.wait(HEALTH_INTERVAL)

    return en_averia


# Hilo en segundo plano: abre el servidor TCP para WM_WS_E y vigila su salud mientras el menu corre
def engine_server_loop(port_engine, link, ws_id, stop_event):
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", port_engine))
    server.listen(1)
    server.settimeout(1.0)
    print(f"[Monitor] Esperando al Engine en el puerto {port_engine}...")

    en_averia = False
    try:
        while not stop_event.is_set():
            try:
                engine, addr = server.accept()
            except socket.timeout:
                link.ensure()   # Tambien detecta REVOKED# o reconecta mientras no hay Engine
                continue
            except OSError:
                break

            print(f"\n[Monitor] Engine conectado desde {addr}")
            en_averia = engine_handler(engine, link, ws_id, en_averia, stop_event)
            engine.close()
            if not stop_event.is_set():
                print("[Monitor] Esperando de nuevo al Engine...")
    finally:
        server.close()


# Muestra el menu interactivo de WM_WS_M para gestionar registro HTTPS y autenticacion TLS con Central
def run_menu(registry, link, ws_id, initial_location, stop_event):
    current_location = initial_location
    token = registry.load_token()

    if token:
        print(f"[Monitor] Token cargado desde {registry.token_path}: {registry.token_preview(token)}")
    else:
        print("[Monitor] Sin token local. Usa la opcion 1 para darte de alta en WM_Registry.")

    while not stop_event.is_set():
        if link.alive():
            central_state = "CONECTADO (TLS)"
        elif link.revoked:
            central_state = "REVOCADA (requiere opcion 5)"
        else:
            central_state = "DESCONECTADO"
        _, aes_key = link.get_key_snapshot()
        aes_state = f"{aes_key[:6]}..." if aes_key else "ninguna"
        token_state = registry.token_preview(token)

        print(f"""
===== WM_WS_M ({ws_id} | {current_location}) =====
  Token: {token_state} | Clave AES: {aes_state} | Central: {central_state}
  1) Dar de alta en WM_Registry (HTTPS)
  2) Dar de baja en WM_Registry (HTTPS)
  3) Consultar estado y verificar token en WM_Registry
  4) Actualizar ubicacion en WM_Registry
  5) Conectar / re-autenticar en WM_Central (TLS)
  0) Salir
""")
        try:
            option = input("Opcion: ").strip()
        except EOFError:
            # Si se ejecuta en Docker sin terminal interactiva (-it), se queda vivo vigilando al Engine
            print("[Monitor] Sin entrada interactiva; manteniendo vigilancia del Engine")
            stop_event.wait()
            return
        except KeyboardInterrupt:
            stop_event.set()
            return

        if option == "1":
            if token:
                print(f"[Monitor] Ya tienes un token local ({registry.token_preview(token)}). Date de baja antes si quieres regenerarlo.")
                continue
            ok, msg, new_token = registry.register(current_location)
            print(f"[Monitor] {msg}")
            if ok:
                token = new_token
                print(f"[Monitor] Credencial guardada: {registry.token_preview(token)}")

        elif option == "2":
            ok, msg, data = registry.unregister(token)
            print(f"[Monitor] {msg}")
            if ok:
                token = None
                link.disconnect()
                if data is not None:
                    print(f"[Monitor] Central notificada por Registry: {data.get('central_notified')}")
            elif not registry.load_token():
                token = None
                link.disconnect()

        elif option == "3":
            ok_st, msg_st, data_st = registry.get_status()
            print(f"[Monitor] Estado en Registry: {msg_st}")
            if ok_st and data_st:
                print(f"          ubicacion={data_st.get('ubicacion')} | status={data_st.get('status')}")
            if token:
                ok_v, msg_v, _ = registry.verify_token(token)
                print(f"[Monitor] Verificacion token: {msg_v}")
            else:
                print("[Monitor] Verificacion token: no hay token local guardado")

        elif option == "4":
            new_loc = input("  Nueva ubicacion: ").strip()
            if not new_loc:
                print("[Monitor] Ubicacion vacia, cancelado")
                continue
            ok, msg, _ = registry.update_location(token, new_loc)
            print(f"[Monitor] {msg}")
            if ok:
                current_location = new_loc
                link.set_location(new_loc)

        elif option == "5":
            if not token:
                print("[Monitor] No puedes autenticarte en WM_Central sin estar registrado. Usa primero la opcion 1.")
                continue
            if link.connect(token):
                print("[Monitor] Conexion TLS y autenticacion con WM_Central activas")
            else:
                print("[Monitor] No se pudo conectar o Central rechazo la autenticacion")

        elif option == "0":
            print("[Monitor] Cerrando...")
            stop_event.set()
            return

        else:
            print("[Monitor] Opcion no valida")


########## MAIN ##########
if __name__ == "__main__":
    args = parse_args()
    print(f"Water Station Monitor - {args.WS_ID} ({args.WS_Location})")

    registry = RegistryClient(
        base_url=args.registry,
        cert_path=args.cert,
        ws_id=args.WS_ID,
        token_dir=args.token_dir,
    )
    link = CentralLink(
        args.IP_Central,
        args.Port_Central,
        args.WS_ID,
        args.WS_Location,
        args.cert,
    )
    stop_event = threading.Event()

    # Arranca el servidor para el Engine en segundo plano mientras el hilo principal atiende el menu
    engine_thread = threading.Thread(
        target=engine_server_loop,
        args=(args.Port_Engine, link, args.WS_ID, stop_event),
        daemon=True,
    )
    engine_thread.start()

    try:
        run_menu(registry, link, args.WS_ID, args.WS_Location, stop_event)
    finally:
        stop_event.set()
        link.disconnect()
