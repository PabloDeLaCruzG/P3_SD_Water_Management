# weather_sync.py - Reconciliacion periodica entre las alertas de clima y el estado de las estaciones
#
# El aviso normal (API_Central -> POST /internal/alerta-clima) es inmediato, pero puede perderse: Central
# reiniciandose, red caida, API_Central escribiendo la alerta justo antes de que Central escuche...
# Este hilo compara cada SYNC_INTERVAL_S la tabla alertas_clima (lo que dice WM_W) con el estado real de
# cada estacion y aplica lo que falte, reutilizando control.apply_weather_alert / clear_weather_alert:
#   - alerta activa y la estacion no esta ni bloqueada ni regando -> se bloquea
#   - estacion bloqueada por CLIMA pero ya sin alerta           -> se restaura
# Una diferencia solo se corrige si aparece en dos pasadas seguidas, para no adelantarse (ni duplicar
# eventos de auditoria) al aviso normal cuando este va en camino.
# Una estacion REGANDO no se toca: su bloqueo lo aplica irrigation.close_running_irrigation al terminar el riego.

import time

from WM_Central.central import control
from WM_Central.central import database

SYNC_INTERVAL_S = 10

_pending = set()    # diferencias vistas en la pasada anterior: {(ws_id, "apply" | "clear")}


def sync_once(db):
    global _pending
    alerts = {row[0]: row[1:] for row in db.execute("SELECT ws_id, ciudad, motivo, temp FROM alertas_clima")}
    seen = set()

    for ws_id, status, reason in db.execute("SELECT id, status, block_reason FROM stations").fetchall():
        if ws_id in alerts:
            if status in ("FUERA_DE_SERVICIO", "REGANDO"):
                continue
            key = (ws_id, "apply")
        elif status == "FUERA_DE_SERVICIO" and reason == "CLIMA":
            key = (ws_id, "clear")
        else:
            continue

        if key not in _pending:
            seen.add(key)       # primera vez: se anota y se espera a la siguiente pasada
            continue

        if key[1] == "apply":
            city, motive, temp = alerts[ws_id]
            control.apply_weather_alert(db, ws_id, ciudad=city, motivo=motive, temp=temp, source_ip="WEATHER_SYNC")
        else:
            control.clear_weather_alert(db, ws_id, source_ip="WEATHER_SYNC")

    _pending = seen


def run_sync_loop(interval_s=SYNC_INTERVAL_S):
    while True:
        db = database.get_db_connection()
        try:
            sync_once(db)
        except Exception as e:      # el hilo nunca debe morir por un error puntual (BD ocupada, etc.)
            print(f"[CLIMA] Error en la reconciliacion: {type(e).__name__}: {e}")
        finally:
            db.close()
        time.sleep(interval_s)
