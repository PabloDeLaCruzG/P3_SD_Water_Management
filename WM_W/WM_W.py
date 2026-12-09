# WM_W.py - Weather Control Office
#
# Consulta el clima de las ciudades donde estan las Water Stations (OpenWeather) y avisa a
# API_Central cuando una estacion debe parar (helada o lluvia) y cuando puede volver a funcionar.
#
# Flujo:   OpenWeather <--GET-- WM_W --PUT/DELETE--> API_Central --> Central --> Engine
#
# Decisiones:
#   - El bucle se ejecuta cada 4 s (requisito del enunciado) pero NO llama a OpenWeather en cada vuelta:
#     cada ciudad tiene una cache con TTL, porque OpenWeather solo renueva sus datos cada 10 minutos
#     y el plan gratuito limita a 60 llamadas por minuto.
#   - Se llama una sola vez por ciudad distinta aunque haya varias WS en ella.
#   - Solo se avisa a API_Central cuando CAMBIA la situacion (alerta nueva o alerta cancelada).
#   - Si OpenWeather falla con una ciudad, se espera ERROR_RETRY_S antes de reintentar y se sigue usando el
#     ultimo dato bueno (si lo hay), para no martillear la API ni dar una alerta por cancelada por un fallo de red.
#   - Las estaciones y su ciudad se consultan a API_Central (GET /api/ws, ubicacion registrada) cada --sync
#     segundos: las altas se vigilan solas y las bajas se olvidan. Lo fijado a mano (menu o fichero) tiene
#     prioridad y esa consulta no lo pisa.
#   - Tras cada consulta real a OpenWeather se envia el clima a API_Central (PUT /api/ws/<id>/clima), para que
#     el Front lo muestre tambien cuando no hay alerta.
#   - Con --dry-run no se contacta con API_Central: los avisos solo se muestran por pantalla.
#   - Si API_Central no contesta, no se da el aviso por hecho y se reintenta en la siguiente vuelta.

import argparse
import os
import threading
import time

import requests

try:
    from dotenv import load_dotenv
    load_dotenv()          # si existe un fichero .env, sus valores pasan a os.environ (no pisa lo ya definido)
except ImportError:
    pass                   # sin python-dotenv sigue funcionando con variables de entorno normales

OWM_URL = "https://api.openweathermap.org/data/2.5/weather"
FORMAT = "utf-8"
INTERVAL_S = 4            # cada cuanto se revisan las estaciones
TTL_S = 60                # segundos que se reutiliza el dato de una ciudad antes de volver a pedirlo
HTTP_TIMEOUT_S = 3
SYNC_S = 30               # cada cuanto se consulta a API_Central la lista de estaciones
ERROR_RETRY_S = 15        # tras un fallo con una ciudad, espera esto antes de volver a probar
TEMP_MIN_C = 0.0          # por debajo de esta temperatura (en grados C) hay helada
RAIN_GROUPS = {"Rain", "Drizzle", "Thunderstorm"}   # valores de weather[0].main que cuentan como lluvia

MENU = """
===== WM_W =====
 1) Cambiar la ciudad de una estacion (o anadir una nueva)
 2) Ver clima
 3) Ver estaciones y alertas
 4) Devolver una estacion a su ubicacion registrada
 0) Salir
"""


def parse_args():
    parser = argparse.ArgumentParser(description="WM_W - Weather Control Office")
    parser.add_argument("api_central", type=str, nargs="?", default=None,
                        help="URL base de API_Central, p. ej. http://IP_CENTRAL:5000 (opcional con --dry-run)")
    parser.add_argument("--dry-run", action="store_true",
                        help="No contacta con API_Central: solo muestra los avisos que enviaria")
    parser.add_argument("--fichero", type=str, default=None,
                        help="Fichero con lineas 'WS1,Alicante'. Se recarga solo si cambia mientras WM_W corre")
    parser.add_argument("--intervalo", type=int, default=INTERVAL_S,
                        help="Segundos entre revisiones (por defecto 4)")
    parser.add_argument("--ttl", type=int, default=TTL_S,
                        help="Segundos de validez de la cache por ciudad (por defecto 60)")
    parser.add_argument("--sync", type=int, default=SYNC_S,
                        help="Segundos entre consultas a API_Central de la lista de estaciones (0 = solo fichero y menu)")
    return parser.parse_args()


class ClimaError(Exception):
    pass


class WeatherOffice:
    def __init__(self, api_key, api_central, interval_s=INTERVAL_S, ttl_s=TTL_S, path=None, dry_run=False, sync_s=SYNC_S):
        self.api_key = api_key
        self.api_central = (api_central or "").rstrip("/")
        self.dry_run = dry_run
        self.sync_s = sync_s
        self.last_sync = 0
        self.interval_s = interval_s
        self.ttl_s = ttl_s
        self.path = path
        self.path_mtime = None

        # ws_id -> {"ciudad": str, "alerta_enviada": bool}
        # alerta_enviada refleja lo que API_Central sabe: True si ya se le aviso de una alerta activa
        self.stations = {}
        # ciudad -> {"temp", "desc", "motivo", "ts"}
        self.cache = {}
        self.last_error = {}              # ciudad -> ultimo error mostrado, para no repetirlo cada 4 s
        self.retry_at = {}                # ciudad -> instante antes del cual no se vuelve a pedir tras un fallo
        self.owm_error_reported = False   # True si ya se aviso a API_Central de fallo de acceso a OpenWeather
        self.lock = threading.RLock()     # protege stations y cache entre el hilo del bucle y el menu
        self.http = requests.Session()    # reutiliza la conexion TCP entre llamadas
        self.stop_event = threading.Event()

    ##################################################################
    ## ESTACIONES Y CIUDADES

    def set_city(self, ws_id, city, manual=True):
        # Alta o cambio de ciudad de una estacion, sin reiniciar nada.
        # manual=True (menu o fichero): esa ciudad manda sobre la ubicacion registrada que llega de API_Central.
        # Si la estacion ya tenia una alerta enviada se conserva el flag: en la siguiente vuelta se evalua la
        # ciudad nueva y, si el clima es bueno, se cancela la alerta en API_Central
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None:
                self.stations[ws_id] = {"ciudad": city, "alerta_enviada": False, "manual": manual, "reportado": None}
                print(f"[WM_W] {ws_id} anadida en {city} ({'manual' if manual else 'ubicacion registrada'})")
                return
            if manual:
                st["manual"] = True
            if st["ciudad"] != city:
                print(f"[WM_W] {ws_id}: {st['ciudad']} -> {city}")
                st["ciudad"] = city

    def sync_from_api(self):
        # Consulta a API_Central que estaciones hay y donde estan (ubicacion registrada) cada self.sync_s segundos.
        # Las altas nuevas se vigilan solas; las bajas se olvidan (cancelando antes su alerta si la tenian).
        # Las estaciones fijadas a mano (menu o fichero) no se tocan
        if not self.api_central or self.sync_s <= 0 or time.time() - self.last_sync < self.sync_s:
            return
        self.last_sync = time.time()
        try:
            r = self.http.get(f"{self.api_central}/api/ws", timeout=HTTP_TIMEOUT_S)
            if r.status_code != 200:
                raise ValueError(f"HTTP {r.status_code}")
            registered = {}
            for s in r.json()["estaciones"]:
                ws_id, place = s.get("id"), (s.get("ubicacion") or "").strip()
                if ws_id and place:
                    registered[ws_id] = place
        except (requests.RequestException, ValueError, KeyError, TypeError) as e:
            msg = f"{type(e).__name__}: {e}"
            if self.last_error.get("__sync__") != msg:
                self.last_error["__sync__"] = msg
                print(f"[WM_W] No se pudo consultar la lista de estaciones a API_Central ({msg})")
            return
        self.last_error.pop("__sync__", None)

        with self.lock:
            for ws_id, place in registered.items():
                st = self.stations.get(ws_id)
                if st is None or (not st["manual"] and st["ciudad"] != place):
                    self.set_city(ws_id, place, manual=False)
            gone = [ws for ws, st in self.stations.items() if not st["manual"] and ws not in registered]

        for ws_id in gone:
            with self.lock:
                st = self.stations.get(ws_id)
                city = st["ciudad"] if st else None
                had_alert = bool(st and st["alerta_enviada"])
            if had_alert and not self.notify_central(ws_id, city, None, False):
                continue    # no se pudo cancelar su alerta: se reintenta en la siguiente consulta
            with self.lock:
                self.stations.pop(ws_id, None)
            print(f"[WM_W] {ws_id} ya no esta registrada: se deja de vigilar")

    def release_manual(self, ws_id):
        # La estacion vuelve a seguir la ubicacion registrada en el sistema (se aplica en la siguiente consulta)
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None:
                return False
            st["manual"] = False
        self.last_sync = 0
        return True

    def reload_file_if_changed(self):
        if not self.path:
            return
        try:
            mtime = os.path.getmtime(self.path)
        except OSError:
            return
        if mtime == self.path_mtime:
            return
        self.path_mtime = mtime
        print(f"[WM_W] Leyendo {self.path}")
        with open(self.path, encoding=FORMAT) as f:
            for n, line in enumerate(f, 1):
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                parts = [p.strip() for p in line.split(",")]
                if len(parts) != 2 or not parts[0] or not parts[1]:
                    print(f"[WM_W] Linea {n} ignorada (formato 'WS1,Alicante'): {line}")
                    continue
                self.set_city(parts[0], parts[1])

    ##################################################################
    ## OPENWEATHER

    def fetch_weather(self, city):
        # Una llamada real a OpenWeather. units=metric para recibir grados C (por defecto serian Kelvin)
        try:
            r = self.http.get(OWM_URL, timeout=HTTP_TIMEOUT_S,
                              params={"q": city, "units": "metric", "appid": self.api_key})
        except requests.RequestException as e:
            raise ClimaError(f"sin conexion con OpenWeather ({type(e).__name__})")

        if r.status_code == 401:
            raise ClimaError("API key de OpenWeather no valida")
        if r.status_code == 404:
            raise ClimaError(f"ciudad no encontrada: {city}")
        if r.status_code == 429:
            raise ClimaError("limite de llamadas de OpenWeather superado")
        if r.status_code != 200:
            raise ClimaError(f"OpenWeather respondio {r.status_code}")

        try:
            data = r.json()
            temp = float(data["main"]["temp"])
            weather = data["weather"][0]
            group, desc = weather["main"], weather.get("description", "")
        except (ValueError, KeyError, IndexError, TypeError):
            raise ClimaError("respuesta de OpenWeather con formato inesperado")

        if temp < TEMP_MIN_C:
            reason = "HELADA"
        elif group in RAIN_GROUPS:
            reason = "LLUVIA"
        else:
            reason = None
        return {"temp": temp, "desc": desc, "motivo": reason, "ts": time.time()}

    def get_weather(self, city):
        # Devuelve el clima de la ciudad: de la cache si es reciente, y si no, pidiendolo.
        # Si falla y habia un dato anterior se sigue usando (mejor un dato viejo que dar la alerta por cancelada)
        with self.lock:
            cached = self.cache.get(city)
        if cached and time.time() - cached["ts"] < self.ttl_s:
            return cached
        if time.time() < self.retry_at.get(city, 0):
            return cached    # fallo reciente: no insistir en cada vuelta de 4 s

        try:
            fresh = self.fetch_weather(city)    # fuera del lock: no se bloquea el menu mientras dura la peticion
        except ClimaError as e:
            self.retry_at[city] = time.time() + ERROR_RETRY_S
            if self.last_error.get(city) != str(e):
                self.last_error[city] = str(e)
                print(f"[WM_W] Imposible acceder al clima. Conexión con OpenWeather no disponible. ({city}: {e})")
            # Los fallos de acceso/servicio (no una ciudad mal escrita 404) se notifican a API_Central/Front
            if not str(e).startswith("ciudad no encontrada:") and not self.owm_error_reported:
                if self.report_weather_error(True, city=city, detail=str(e)):
                    self.owm_error_reported = True
            return cached    # puede ser None si nunca se obtuvo un dato

        self.last_error.pop(city, None)
        self.retry_at.pop(city, None)
        if self.owm_error_reported:
            if self.report_weather_error(False, city=city):
                self.owm_error_reported = False
                print("[WM_W] Conexion con OpenWeather restaurada.")
        with self.lock:
            self.cache[city] = fresh
        return fresh

    ##################################################################
    ## AVISOS A API_CENTRAL

    def notify_central(self, ws_id, city, weather, active):
        # PUT = hay alerta, DELETE = alerta cancelada. True si API_Central lo acepto
        url = f"{self.api_central}/api/ws/{ws_id}/alerta-clima"
        if self.dry_run:
            print(f"[DRY-RUN] {'PUT' if active else 'DELETE'} {url}"
                  + (f" motivo={weather['motivo']} temp={weather['temp']:.1f}" if active else ""))
            return True
        try:
            if active:
                r = self.http.put(url, timeout=HTTP_TIMEOUT_S, json={
                    "ciudad": city, "motivo": weather["motivo"],
                    "temp": weather["temp"], "ts": int(time.time()),
                })
            else:
                r = self.http.delete(url, timeout=HTTP_TIMEOUT_S)
        except requests.RequestException as e:
            print(f"[WM_W] No se pudo avisar a API_Central ({type(e).__name__}), se reintentara")
            return False
        if r.status_code >= 300:
            print(f"[WM_W] API_Central rechazo el aviso de {ws_id}: HTTP {r.status_code}")
            return False
        return True

    def report_weather(self, ws_id, city, weather):
        # Envia a API_Central el clima de la estacion, una vez por consulta real a OpenWeather. Es solo
        # informativo (para el Front): si falla no afecta a las alertas y se reintenta en la siguiente vuelta
        if self.dry_run or not self.api_central:
            return
        key = (city, weather["ts"])
        with self.lock:
            st = self.stations.get(ws_id)
            if st is None or st["reportado"] == key:
                return
        try:
            r = self.http.put(f"{self.api_central}/api/ws/{ws_id}/clima", timeout=HTTP_TIMEOUT_S, json={
                "ciudad": city, "temp": weather["temp"], "condicion": weather["desc"],
                "motivo": weather["motivo"], "ts": int(weather["ts"]),
            })
            problem = None if r.status_code < 300 else f"HTTP {r.status_code}"
        except requests.RequestException as e:
            problem = type(e).__name__
        if problem is None:
            self.last_error.pop("__clima__", None)
            with self.lock:
                st = self.stations.get(ws_id)
                if st is not None:
                    st["reportado"] = key
        elif self.last_error.get("__clima__") != problem:
            self.last_error["__clima__"] = problem
            print(f"[WM_W] No se pudo enviar el clima de {ws_id} a API_Central ({problem}), se reintentara")

    def report_weather_error(self, active, city="", detail=""):
        # Avisa a API_Central (y por ella a Central y Front) de fallo o recuperacion de OpenWeather
        if self.dry_run or not self.api_central:
            return True
        try:
            r = self.http.post(
                f"{self.api_central}/api/clima-error",
                timeout=HTTP_TIMEOUT_S,
                json={"activo": active, "ciudad": city, "detalle": detail},
            )
            return r.status_code < 300
        except requests.RequestException:
            return False

    ##################################################################
    ## BUCLE PRINCIPAL

    def cycle(self):
        self.reload_file_if_changed()
        self.sync_from_api()
        with self.lock:
            snapshot = [(ws, st["ciudad"], st["alerta_enviada"]) for ws, st in self.stations.items()]

        for ws_id, city, sent in snapshot:
            weather = self.get_weather(city)
            if weather is None:
                continue
            self.report_weather(ws_id, city, weather)
            reason = weather["motivo"]

            if reason and not sent:
                if self.notify_central(ws_id, city, weather, True):
                    self._mark_sent(ws_id, city, True)
                    print(f"[ALERTA] {ws_id} ({city}): {reason}, {weather['temp']:.1f} C -> Central avisada")
            elif not reason and sent:
                if self.notify_central(ws_id, city, weather, False):
                    self._mark_sent(ws_id, city, False)
                    print(f"[ALERTA] {ws_id} ({city}): clima favorable ({weather['temp']:.1f} C) -> alerta cancelada")

    def _mark_sent(self, ws_id, city, value):
        # Solo se anota si la estacion sigue en la misma ciudad: el menu pudo cambiarla durante la peticion
        with self.lock:
            st = self.stations.get(ws_id)
            if st and st["ciudad"] == city:
                st["alerta_enviada"] = value

    def run(self):
        while not self.stop_event.is_set():
            try:
                self.cycle()
            except Exception as e:      # el bucle nunca debe morir por un error inesperado
                print(f"[WM_W] Error inesperado en el bucle: {type(e).__name__}: {e}")
            self.stop_event.wait(self.interval_s)

    ##################################################################
    ## MENU

    def show_weather(self):
        with self.lock:
            cities = sorted({st["ciudad"] for st in self.stations.values()})
            cache = dict(self.cache)
        if not cities:
            print("No hay ciudades configuradas")
            return
        for city in cities:
            w = cache.get(city)
            if w is None:
                print(f"  {city}: sin datos todavia")
            else:
                age = int(time.time() - w["ts"])
                print(f"  {city}: {w['temp']:.1f} C, {w['desc']} | {w['motivo'] or 'favorable'} | dato de hace {age} s")

    def show_stations(self):
        with self.lock:
            rows = sorted(self.stations.items())
        if not rows:
            print("No hay estaciones configuradas")
            return
        for ws_id, st in rows:
            origin = "manual" if st["manual"] else "registrada"
            print(f"  {ws_id}: {st['ciudad']} ({origin}) | alerta en Central: {'SI' if st['alerta_enviada'] else 'no'}")

    def menu(self):
        while True:
            print(MENU)
            try:
                option = input("Opcion: ").strip()
            except EOFError:
                # Sin terminal (docker sin -it): WM_W sigue funcionando solo con el fichero
                print("[WM_W] Sin entrada interactiva, solo modo fichero")
                self.stop_event.wait()
                return
            if option == "1":
                ws_id = input("  ID de la estacion: ").strip()
                city = input("  Ciudad (ej. Alicante,ES): ").strip()
                if ws_id and city:
                    self.set_city(ws_id, city)
                else:
                    print("  Datos vacios, nada que cambiar")
            elif option == "2":
                self.show_weather()
            elif option == "3":
                self.show_stations()
            elif option == "4":
                ws_id = input("  ID de la estacion: ").strip()
                if self.release_manual(ws_id):
                    print("  Seguira la ubicacion registrada en el sistema (se aplica en unos segundos)")
                else:
                    print("  Estacion desconocida")
            elif option == "0":
                self.stop_event.set()
                return
            else:
                print("Opcion no valida")


if __name__ == "__main__":
    args = parse_args()

    # La key nunca va en el codigo: asi no acaba en GitHub
    api_key = os.environ.get("OPENWEATHER_API_KEY")
    if not api_key:
        raise SystemExit("Falta la variable de entorno OPENWEATHER_API_KEY")

    if not args.api_central and not args.dry_run:
        raise SystemExit("Indica la URL de API_Central o usa --dry-run")

    office = WeatherOffice(api_key, args.api_central, args.intervalo, args.ttl, args.fichero, args.dry_run, args.sync)
    office.reload_file_if_changed()

    threading.Thread(target=office.run, daemon=True).start()
    destino = "DRY-RUN (sin API_Central)" if args.dry_run else args.api_central
    print(f"[WM_W] En marcha: revision cada {args.intervalo} s, cache de {args.ttl} s, API_Central: {destino}")
    office.menu()