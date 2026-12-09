# Front.py - Panel web publico de la Central
#
# Pagina web que pide los datos a API_Central y los muestra en un dashboard.
# Decision: Flask + Jinja2 (sin JavaScript, como en decisiones.txt). El servidor del Front es quien llama a
# API_Central, asi el navegador no necesita acceso directo a la API (ni hay que configurar CORS) y la
# pagina se refresca sola con una etiqueta <meta refresh>.
#
# Variables de entorno:
#   API_CENTRAL_URL   URL base de API_Central (por defecto http://localhost:5000)
#   REFRESH_S         segundos entre refrescos de la pagina (por defecto 5)
#   PORT              puerto de escucha (por defecto 8000)

import os
import time

import requests
from flask import Flask, render_template

API_URL = os.environ.get("API_CENTRAL_URL", "http://localhost:5000").rstrip("/")
REFRESH_S = int(os.environ.get("REFRESH_S", "5"))
HTTP_TIMEOUT_S = 3

app = Flask(__name__)
http = requests.Session()


def api_get(path, **params):
    # Devuelve (datos, None) o (None, mensaje_de_error). Un fallo de una peticion no rompe la pagina entera
    try:
        r = http.get(f"{API_URL}{path}", params=params, timeout=HTTP_TIMEOUT_S)
    except requests.RequestException as e:
        return None, f"{path}: sin conexion ({type(e).__name__})"
    if r.status_code != 200:
        return None, f"{path}: HTTP {r.status_code}"
    try:
        return r.json(), None
    except ValueError:
        return None, f"{path}: respuesta no valida"


@app.template_filter("hora")
def hora(ts):
    # Marca de tiempo Unix -> "dd/mm HH:MM:SS"
    if not ts:
        return "-"
    return time.strftime("%d/%m %H:%M:%S", time.localtime(ts))


@app.template_filter("iso")
def iso(ts):
    # "2026-12-02T10:30:00Z" -> "02/12 10:30:00" (UTC, tal y como lo guardan Central y Registry)
    if not ts:
        return "-"
    try:
        return time.strftime("%d/%m %H:%M:%S", time.strptime(ts, "%Y-%m-%dT%H:%M:%SZ"))
    except ValueError:
        return ts


# Acciones de audit_logs que se consideran errores o incidencias (se muestran aparte)
ERROR_MARKERS = ("FAIL", "ERROR", "CONFLICT", "LEAK_DETECTED", "KEY_REVOKED", "DENIED")


def es_error(action):
    return any(m in action for m in ERROR_MARKERS)


def active_weather_error(logs_weather):
    # Si el ultimo evento de conectividad de OpenWeather es WEATHER_ERROR (sin WEATHER_RECOVERED posterior), devuelve su texto
    for log in logs_weather:
        if log["action"] == "WEATHER_ERROR":
            return log["details"]
        if log["action"] == "WEATHER_RECOVERED":
            return None
    return None


@app.get("/")
def dashboard():
    estaciones, e1 = api_get("/api/ws")
    operarios, e2 = api_get("/api/operarios")
    riegos, e3 = api_get("/api/riegos", limit=10)
    alertas, e4 = api_get("/api/alertas")
    logs_wm_w_data, e5 = api_get("/api/logs", prefijo="WEATHER", limit=10)    # WEATHER_ALERT, WEATHER_CLEAR, WEATHER_ERROR...
    logs_wm_w = (logs_wm_w_data or {}).get("logs", [])
    logs, e6 = api_get("/api/logs", limit=100)
    logs = (logs or {}).get("logs", [])

    return render_template(
        "dashboard.html",
        estaciones=(estaciones or {}).get("estaciones", []),
        operarios=(operarios or {}).get("operarios", []),
        riegos=(riegos or {}).get("riegos", []),
        alertas=(alertas or {}).get("alertas", []),
        logs_wm_w=logs_wm_w,
        clima_error=active_weather_error(logs_wm_w),
        auditoria=logs[:20],
        errores_log=[l for l in logs if es_error(l["action"])][:10],
        ahora_ts=time.time(),
        errores=[e for e in (e1, e2, e3, e4, e5, e6) if e],
        refresh=REFRESH_S,
        ahora=time.strftime("%H:%M:%S"),
        api_url=API_URL,
    )


@app.get("/health")
def health():
    return {"status": "ok", "service": "Front"}


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8000)))
