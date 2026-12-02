# Cliente HTTPS de WM_WS_M para hablar con WM_Registry
# Verifica siempre el certificado del servidor y guarda el token en .token_<WS_ID>

import os

import requests


class RegistryClient:
    TIMEOUT_S = 5.0

    # Inicializa la URL HTTPS de WM_Registry, la ruta del certificado y el fichero local del token
    def __init__(self, base_url, cert_path, ws_id, token_dir="."):
        self.base_url = base_url.rstrip("/")
        self.cert_path = cert_path
        self.ws_id = ws_id
        self.token_path = os.path.join(token_dir, f".token_{ws_id}")
        # Reutiliza la sesion TCP/TLS entre peticiones
        self.session = requests.Session()


    
    ## PERSISTENCIA LOCAL DEL TOKEN

    # Lee el token guardado en .token_<WS_ID> si existe
    def load_token(self):
        if not os.path.exists(self.token_path):
            return None
        try:
            with open(self.token_path, "r", encoding="utf-8") as token_file:
                token = token_file.read().strip()
            return token if token else None
        except OSError:
            return None

    # Guarda el token en disco con permisos 0600 (solo lectura/escritura del dueño)
    def save_token(self, token):
        parent = os.path.dirname(self.token_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(self.token_path, "w", encoding="utf-8") as token_file:
            token_file.write(token + "\n")
        os.chmod(self.token_path, 0o600)

    # Borra el fichero local del token al darse de baja
    def delete_token(self):
        try:
            if os.path.exists(self.token_path):
                os.remove(self.token_path)
        except OSError:
            pass

    # Muestra solo el inicio del token para confirmar que existe sin imprimir el secreto entero
    @staticmethod
    def token_preview(token):
        if not token:
            return "ninguno"
        return f"{token[:6]}... ({len(token)} chars)"


    
    ## PETICIONES HTTPS CON VALIDACION DE CERTIFICADO

    # Ejecuta una peticion HTTPS validando el certificado del servidor y devolviendo (resp, error_msg)
    def _request(self, method, path, token=None, json_body=None):
        if not self.base_url.startswith("https://"):
            return None, "La URL de WM_Registry debe usar HTTPS (no se permiten credenciales en claro)"

        if not os.path.exists(self.cert_path):
            return None, f"Certificado TLS no encontrado en '{self.cert_path}'"

        headers = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"

        url = f"{self.base_url}{path}"
        try:
            # verify=self.cert_path comprueba firma y SAN del servidor
            resp = self.session.request(
                method=method,
                url=url,
                headers=headers,
                json=json_body,
                verify=self.cert_path,
                timeout=self.TIMEOUT_S,
            )
            return resp, None
        except requests.exceptions.SSLError as exc:
            return None, f"Error TLS/Certificado al validar WM_Registry: {exc}"
        except requests.exceptions.ConnectionError:
            return None, f"Imposible conectar con WM_Registry en {self.base_url}"
        except requests.exceptions.Timeout:
            return None, f"Timeout esperando respuesta de WM_Registry ({self.TIMEOUT_S}s)"
        except requests.RequestException as exc:
            return None, f"Error HTTP con WM_Registry: {exc}"

    # Extrae el campo error de una respuesta JSON si viene informado
    @staticmethod
    def _extract_error(resp):
        try:
            data = resp.json()
            if isinstance(data, dict) and data.get("error"):
                return data["error"]
        except ValueError:
            pass
        return f"HTTP {resp.status_code}"

    # POST /stations - Da de alta la estacion, guarda el token recibido y devuelve (ok, msg, token)
    def register(self, location):
        resp, err = self._request(
            "POST",
            "/stations",
            json_body={"id": self.ws_id, "ubicacion": location},
        )
        if err:
            return False, err, None

        if resp.status_code == 201:
            data = resp.json()
            token = data.get("token")
            if not token:
                return False, "WM_Registry no devolvio ningun token", None
            self.save_token(token)
            return True, f"Alta correcta en WM_Registry (token guardado en {self.token_path})", token

        if resp.status_code == 409:
            return False, f"La estacion {self.ws_id} ya estaba registrada en WM_Registry (409 Conflict)", None

        return False, f"Alta rechazada ({resp.status_code}): {self._extract_error(resp)}", None

    # DELETE /stations/<ws_id> - Da de baja la estacion autenticandose con su Bearer token
    def unregister(self, token):
        if not token:
            return False, "No hay token local; no se puede acreditar la baja ante WM_Registry", None

        resp, err = self._request("DELETE", f"/stations/{self.ws_id}", token=token)
        if err:
            return False, err, None

        if resp.status_code == 200:
            self.delete_token()
            data = resp.json()
            return True, f"Baja completada en WM_Registry (token local eliminado)", data

        if resp.status_code == 404:
            # Si ya no existia en el servidor, limpiamos tambien el fichero local
            self.delete_token()
            return False, f"La estacion {self.ws_id} no existia en WM_Registry (404)", None

        return False, f"Baja rechazada ({resp.status_code}): {self._extract_error(resp)}", None

    # GET /stations/<ws_id> - Consulta el estado de registro en WM_Registry (sin secretos)
    def get_status(self):
        resp, err = self._request("GET", f"/stations/{self.ws_id}")
        if err:
            return False, err, None

        if resp.status_code == 200:
            return True, "Estacion registrada en WM_Registry", resp.json()

        if resp.status_code == 404:
            return False, f"Estacion {self.ws_id} NO registrada en WM_Registry (404)", None

        return False, f"Error consultando estado ({resp.status_code}): {self._extract_error(resp)}", None

    # POST /stations/<ws_id>/verify - Comprueba si el token local sigue siendo valido en WM_Registry
    def verify_token(self, token):
        if not token:
            return False, "No hay token local para verificar", None

        resp, err = self._request("POST", f"/stations/{self.ws_id}/verify", token=token)
        if err:
            return False, err, None

        if resp.status_code == 200:
            return True, "Token verificado correctamente en WM_Registry", resp.json()

        return False, f"Verificacion fallida ({resp.status_code}): {self._extract_error(resp)}", None

    # PUT /stations/<ws_id> - Actualiza la ubicacion de la estacion usando su Bearer token
    def update_location(self, token, new_location):
        if not token:
            return False, "No hay token local; date de alta antes de actualizar ubicacion", None

        resp, err = self._request(
            "PUT",
            f"/stations/{self.ws_id}",
            token=token,
            json_body={"ubicacion": new_location},
        )
        if err:
            return False, err, None

        if resp.status_code == 200:
            return True, f"Ubicacion actualizada a '{new_location}' en WM_Registry", resp.json()

        return False, f"Actualizacion rechazada ({resp.status_code}): {self._extract_error(resp)}", None
