# Receptor HTTP interno dentro de WM_Central (puerto 5051, red privada Docker)
# Recibe avisos en tiempo real de WM_Registry (bajas de WS) y de API_Central (alertas climaticas de WM_W)

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

from WM_Central.central import config
from WM_Central.central import control
from WM_Central.central import database


# Atiende las peticiones HTTP internas entre contenedores (solo red interna Docker, no se expone en AWS)
class InternalHandler(BaseHTTPRequestHandler):

    # Envia una respuesta JSON con codigo de estado HTTP
    def _send_json(self, status_code, payload):
        body = json.dumps(payload).encode(config.FORMAT)
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # Lee y decodifica el cuerpo JSON de un POST (devuelve {} si viene vacio o None si es invalido)
    def _read_json_body(self):
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode(config.FORMAT))
            return data if isinstance(data, dict) else None
        except (ValueError, UnicodeDecodeError):
            return None

    # Silencia el log automatico por defecto de BaseHTTPRequestHandler para no ensuciar la consola
    def log_message(self, format, *args):
        return

    # GET /internal/health - Comprobacion rapida del servidor interno
    def do_GET(self):
        if self.path == "/internal/health":
            self._send_json(200, {"ok": True, "service": "WM_Central_Internal"})
            return
        self._send_json(404, {"error": "ruta interna no encontrada"})

    # POST /internal/ws/<ws_id>/unregister y POST /internal/alerta-clima
    def do_POST(self):
        source_ip = self.client_address[0] if self.client_address else "internal"

        # Aviso de baja desde WM_Registry: POST /internal/ws/<ws_id>/unregister
        if self.path.startswith("/internal/ws/") and self.path.endswith("/unregister"):
            middle = self.path[len("/internal/ws/"):-len("/unregister")]
            ws_id = unquote(middle).strip()
            if not ws_id or "/" in ws_id:
                self._send_json(400, {"error": "ws_id invalido"})
                return

            db = database.get_db_connection()
            try:
                ok, msg = control.force_unregister_station(db, ws_id, source_ip=source_ip)
            finally:
                db.close()

            self._send_json(200 if ok else 400, {"ok": ok, "ws_id": ws_id, "message": msg})
            return

        # Revocacion de claves desde API externa/Front: POST /internal/ws/<ws_id>/revoke-keys
        if self.path.startswith("/internal/ws/") and self.path.endswith("/revoke-keys"):
            middle = self.path[len("/internal/ws/"):-len("/revoke-keys")]
            ws_id = unquote(middle).strip()
            if not ws_id or "/" in ws_id:
                self._send_json(400, {"error": "ws_id invalido"})
                return

            db = database.get_db_connection()
            try:
                ok, msg = control.revoke_keys(db, ws_id, source_ip=source_ip)
            finally:
                db.close()

            self._send_json(200 if ok else 404, {"ok": ok, "ws_id": ws_id, "message": msg})
            return

        # Revocacion de claves desde API externa/Front: POST /internal/ws/<ws_id>/revoke-keys
        if self.path.startswith("/internal/ws/") and self.path.endswith("/revoke-keys"):
            middle = self.path[len("/internal/ws/"):-len("/revoke-keys")]
            ws_id = unquote(middle).strip()
            if not ws_id or "/" in ws_id:
                self._send_json(400, {"error": "ws_id invalido"})
                return

            db = database.get_db_connection()
            try:
                ok, msg = control.revoke_keys(db, ws_id, source_ip=source_ip)
            finally:
                db.close()

            self._send_json(200 if ok else 404, {"ok": ok, "ws_id": ws_id, "message": msg})
            return

        # Aviso de clima desde API_Central: POST /internal/alerta-clima
        if self.path == "/internal/alerta-clima":
            body = self._read_json_body()
            if body is None:
                self._send_json(400, {"error": "JSON invalido"})
                return

            ws_id = body.get("ws_id")
            active = body.get("activa")
            if not isinstance(ws_id, str) or not ws_id.strip() or not isinstance(active, bool):
                self._send_json(400, {"error": "Se requieren 'ws_id' (str) y 'activa' (bool)"})
                return

            ws_id = ws_id.strip()
            db = database.get_db_connection()
            try:
                if active:
                    ok, msg = control.apply_weather_alert(
                        db,
                        ws_id,
                        ciudad=body.get("ciudad", ""),
                        motivo=body.get("motivo", "CLIMA"),
                        temp=body.get("temp"),
                        source_ip=source_ip,
                    )
                else:
                    ok, msg = control.clear_weather_alert(db, ws_id, source_ip=source_ip)
            finally:
                db.close()

            self._send_json(200 if ok else 400, {"ok": ok, "ws_id": ws_id, "message": msg})
            return

        self._send_json(404, {"error": "ruta interna no encontrada"})


# Arranca el servidor HTTP interno en un hilo dedicado de WM_Central
def run_internal_api(port=None):
    listen_port = port if port is not None else config.INTERNAL_PORT
    server = ThreadingHTTPServer(("0.0.0.0", listen_port), InternalHandler)
    print(f"[INTERNAL] Receptor interno de WM_Central escuchando en 0.0.0.0:{listen_port}")
    server.serve_forever()
