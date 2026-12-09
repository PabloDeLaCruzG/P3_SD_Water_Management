"""Prueba de la RECONCILIACION de alertas de clima (weather_sync).
No necesita broker ni Docker: sustituye el envio a Kafka por una lista y usa una BD temporal.
Uso, desde la raiz del repo:  python3 tests/test_weather_sync.py
"""
import os, sys, tempfile, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from WM_Central.central import config, control, database, kafka_utils, socket_server, weather_sync
config.DB_FILE = os.path.join(tempfile.mkdtemp(), "t.db")
database.init_db()
sent = []
kafka_utils.producer = object()      # para que control publique (la funcion real esta sustituida abajo)
kafka_utils.publish_json = lambda topic, tipo, payload: sent.append((topic, tipo))
db = database.get_db_connection()

fails = 0
def check(name, got, expected):
    global fails
    ok = got == expected; fails += not ok
    print(("OK   " if ok else "FAIL ") + name)
    if not ok: print("   esperado:", expected); print("   obtenido:", got)

def st(ws): return tuple(db.execute("SELECT status, block_reason FROM stations WHERE id=?", (ws,)).fetchone())
def n_audit(action): return db.execute("SELECT COUNT(*) FROM audit_logs WHERE action=?", (action,)).fetchone()[0]
def reset(status="ACTIVADA", reason=None, alert=False):
    db.execute("DELETE FROM stations"); db.execute("DELETE FROM alertas_clima"); db.execute("DELETE FROM audit_logs")
    db.execute("INSERT INTO stations (id, ubicacion, status, block_reason) VALUES ('WS1','Oslo',?,?)", (status, reason))
    if alert:
        db.execute("INSERT INTO alertas_clima (ws_id, ciudad, motivo, temp, ts) VALUES ('WS1','Oslo','HELADA',-3.0,?)", (int(time.time()),))
    db.commit(); sent.clear(); socket_server.active_ws.clear(); weather_sync._pending = set()

# 1. Aviso perdido: alerta guardada, estacion ACTIVADA. A la 1a pasada no hace nada; a la 2a la bloquea
reset("ACTIVADA", alert=True)
weather_sync.sync_once(db)
check("1a pasada: no actua todavia", st("WS1"), ("ACTIVADA", None))
weather_sync.sync_once(db)
check("2a pasada: bloquea por CLIMA", st("WS1"), ("FUERA_DE_SERVICIO", "CLIMA"))
check("   manda BLOQUEAR al Engine", ("wm.ws.WS1", "BLOQUEAR") in sent, True)
weather_sync.sync_once(db); weather_sync.sync_once(db)
check("   no repite el bloqueo", n_audit("WEATHER_ALERT"), 1)

# 2. Aviso perdido al cancelar: sin alerta pero bloqueada por CLIMA -> se restaura
reset("FUERA_DE_SERVICIO", "CLIMA", alert=False)
weather_sync.sync_once(db); weather_sync.sync_once(db)
check("restaura cuando ya no hay alerta", st("WS1"), ("DESCONECTADA", None))
check("   manda ACTIVAR al Engine", ("wm.ws.WS1", "ACTIVAR") in sent, True)

# 3. Una estacion REGANDO no se toca (su bloqueo lo aplica el fin de riego)
reset("REGANDO", alert=True)
weather_sync.sync_once(db); weather_sync.sync_once(db); weather_sync.sync_once(db)
check("REGANDO con alerta: sigue regando", st("WS1"), ("REGANDO", None))

# 4. Los bloqueos MANUAL y CLAVE_REVOCADA no se pisan ni con alerta ni sin ella
for reason in ("MANUAL", "CLAVE_REVOCADA"):
    for alert in (True, False):
        reset("FUERA_DE_SERVICIO", reason, alert=alert)
        weather_sync.sync_once(db); weather_sync.sync_once(db)
        check(f"{reason} intacto (alerta={alert})", st("WS1"), ("FUERA_DE_SERVICIO", reason))

# 5. Si el aviso normal llega entre las dos pasadas, la reconciliacion no lo duplica
reset("ACTIVADA", alert=True)
weather_sync.sync_once(db)
control.apply_weather_alert(db, "WS1", ciudad="Oslo", motivo="HELADA", temp=-3.0)
weather_sync.sync_once(db)
check("aviso normal en medio: estado correcto", st("WS1"), ("FUERA_DE_SERVICIO", "CLIMA"))
check("   sin evento duplicado", n_audit("WEATHER_ALERT"), 1)

# 6. Bloqueo manual levantado mientras sigue la alerta: se vuelve a bloquear por CLIMA
reset("FUERA_DE_SERVICIO", "MANUAL", alert=True)
control.activate_station(db, "WS1")
check("activacion manual deja ACTIVADA/DESCONECTADA", st("WS1")[0] in ("ACTIVADA", "DESCONECTADA"), True)
weather_sync.sync_once(db); weather_sync.sync_once(db)
check("   y la alerta la vuelve a bloquear", st("WS1"), ("FUERA_DE_SERVICIO", "CLIMA"))

print("\nTODO OK" if not fails else f"\n{fails} FALLOS")
sys.exit(1 if fails else 0)
