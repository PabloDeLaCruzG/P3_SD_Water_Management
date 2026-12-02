# WM_WS_M.py - Monitor de la Watering Station
# Se registra/da de baja en WM_Registry por HTTPS, se conecta a WM_Central y vigila la salud del Engine

import argparse
import select
import socket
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
        help="Puerto de la Central a la que se comunica (WM_Central)",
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


# Envia REGISTRO a Central y devuelve True si Central lo acepta
def register_in_central(central, ws_id, location):
    send(central, f"REGISTRO#{ws_id}#{location}")
    response = central.recv(2048).decode(FORMAT)
    print(f"[Monitor] Central responde: {response}")
    return response.startswith("STATUS#OK")


# Conexion con Central protegida con lock (la usan el hilo del menu y el hilo que vigila al Engine)
class CentralLink:
    RETRY_INTERVAL = 3   # segundos minimos entre intentos de reconexion automatica

    def __init__(self, ip, port, ws_id, location):
        self.ip = ip
        self.port = port
        self.ws_id = ws_id
        self.location = location
        self.sock = None
        self.enabled = False       # Solo reconecta automaticamente cuando el usuario ya se ha conectado
        self.reconnected = False   # True tras una reconexion, lo consume engine_handler
        self.last_try = 0
        self.lock = threading.RLock()

    # Actualiza la ubicacion si se cambia desde el menu
    def set_location(self, new_location):
        with self.lock:
            self.location = new_location

    # Abre la conexion con Central y registra/autentica la estacion. True si Central acepta
    def connect(self):
        with self.lock:
            self._close_socket()
            self.last_try = time.time()
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(5)
                sock.connect((self.ip, self.port))
                print(f"[Monitor] Conectado a Central en {self.ip}:{self.port}")
                if not register_in_central(sock, self.ws_id, self.location):
                    sock.close()
                    return False
            except OSError as exc:
                print(f"[Monitor] No se pudo conectar con Central ({self.ip}:{self.port}): {exc}")
                return False
            self.sock = sock
            self.enabled = True
            return True

    # True si el socket sigue abierto (si Central lo cerro, select lo marca legible con 0 bytes)
    def alive(self):
        with self.lock:
            if self.sock is None:
                return False
            try:
                readable, _, _ = select.select([self.sock], [], [], 0)
                if readable and not self.sock.recv(1, socket.MSG_PEEK):
                    return False
                return True
            except OSError:
                return False

    # Comprueba la conexion y, si esta habilitada y se cayo, la rehace cada RETRY_INTERVAL s
    def ensure(self):
        with self.lock:
            if not self.enabled:
                return False
            if self.alive():
                return True
            if time.time() - self.last_try < self.RETRY_INTERVAL:
                return False
            print("[Monitor] Conexion con Central perdida, reintentando...")
            if self.connect():
                self.reconnected = True
                print("[Monitor] Reconectado de nuevo en Central")
                return True
            return False

    # Envia un mensaje a Central y lee su respuesta. True si Central contesto
    def notify(self, msg):
        with self.lock:
            if not self.ensure():
                return False
            try:
                print(f"[Monitor] -> Central: {msg}")
                send(self.sock, msg)
                response = self.sock.recv(2048).decode(FORMAT)
            except OSError:
                self._close_socket()
                return False
            if not response:   # Central cerro la conexion
                self._close_socket()
                return False
            print(f"[Monitor] <- Central: {response}")
            return True

    # Cierra el socket actual sin tocar el flag enabled (uso interno)
    def _close_socket(self):
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    # Desconecta de Central y desactiva la reconexion automatica (al darse de baja o salir)
    def disconnect(self):
        with self.lock:
            self.enabled = False
            self._close_socket()


# Vigila a un Engine conectado: le manda su ID y consulta SALUD cada segundo
def engine_handler(engine, link, id_ws, en_averia, stop_event):
    engine.settimeout(ENGINE_TIMEOUT)
    send(engine, f"ID#{id_ws}")
    last_print = 0

    while not stop_event.is_set():
        connection_lost = False
        resp = None

        try:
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
                link.ensure()   # Tambien reconecta con Central si no hay Engine conectado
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


# Muestra el menu interactivo de WM_WS_M para gestionar registro/baja HTTPS y conexion con Central
def run_menu(registry, link, ws_id, initial_location, stop_event):
    current_location = initial_location
    token = registry.load_token()

    if token:
        print(f"[Monitor] Token cargado desde {registry.token_path}: {registry.token_preview(token)}")
    else:
        print("[Monitor] Sin token local. Usa la opcion 1 para darte de alta en WM_Registry.")

    while not stop_event.is_set():
        central_state = "CONECTADO" if link.alive() else "DESCONECTADO"
        token_state = registry.token_preview(token)
        print(f"""
===== WM_WS_M ({ws_id} | {current_location}) =====
  Token local: {token_state} | Central: {central_state}
  1) Dar de alta en WM_Registry (HTTPS)
  2) Dar de baja en WM_Registry (HTTPS)
  3) Consultar estado y verificar token en WM_Registry
  4) Actualizar ubicacion en WM_Registry
  5) Conectar / autenticar en WM_Central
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
                # Si el servidor devolvio 404 y se limpio el fichero local, sincronizamos memoria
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
                print("[Monitor] No puedes conectar a WM_Central sin estar registrado. Usa primero la opcion 1.")
                continue
            if link.connect():
                print("[Monitor] Conexion con WM_Central activa")
            else:
                print("[Monitor] No se pudo conectar o Central rechazo la peticion")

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
    link = CentralLink(args.IP_Central, args.Port_Central, args.WS_ID, args.WS_Location)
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
