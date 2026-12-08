# Constantes y variables de entorno de WM_Registry

import os
import re

# Ruta a la SQLite compartida con WM_Central y API_Central (en Docker va en /data/wm_central.db)
DB_FILE = os.environ.get("DB_FILE", "wm_central.db")

# URL interna de WM_Central dentro de Docker para avisarle al dar de baja una WS
CENTRAL_INTERNAL_URL = os.environ.get("CENTRAL_INTERNAL_URL", "http://wm_central:5051")
CENTRAL_NOTIFY_TIMEOUT_S = 2.0

# Tiempo de validez del token en segundos (24 h por defecto; parametrizable para probar caducidad)
TOKEN_TTL_S = int(os.environ.get("TOKEN_TTL_S", "86400"))

# El ID no puede llevar '#' porque el protocolo de sockets con Central usa '#' como separador
WS_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,32}$")