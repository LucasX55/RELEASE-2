# Uso de la oficina meteorologica: python WM_W.py <url_api_central> [ciudades.txt]

import os
import sys
import threading
import time

import requests

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common import panel_mini

PERIODO = float(os.environ.get("WM_PERIODO", 4))  # Segundos entre las consultas
MAX_LLAMADAS = int(os.environ.get("WM_MAX_LLAMADAS", 4))
OWM_KEY = os.environ.get("WM_OWM_KEY", "")  # API de OpenWeather
API_KEY = os.environ.get("WM_API_KEY", "")  # Key para escribir en la API_Central
OWM_URL = os.environ.get(
    "WM_OWM_URL", "https://api.openweathermap.org/data/2.5/weather"
)
CERT = os.environ.get("WM_CERT", "certs/cert.pem")  # Certificado publico
LLUVIA = {
    "Rain",
    "Drizzle",
    "Thunderstorm",
}  # Tanto la lluvia, las tormentas y las lloviznas, cuentan como lluvia

ciudades = {}  # id de la estacion -> te envia la ciudad
alerta = {}  # id de estacion -> envia True si hay alerta confirmada
cache = {}  # ciudad -> ultima lectura{temp_c, condicion}
lock = threading.Lock()  # El menu y el ciclo usan las ciudades a la vez
turno = 0  # Rotar las ciudades si hay mas del maximo de llamadas
owm_avisado = None  # Lo ultimo que se le dijo a la Central de OpenWeather
SIN_CLIMA = "Imposible acceder al clima. Conexión con OpenWeather no disponible."
sincronizando = False  # Se pone a true cuando se han leido de la API las alertas que tenia la central


# Lee ciudades.txt y lo cargara en "ciudades"
def carga_fichero(ruta):
    nuevas = {}
    with open(ruta, encoding="utf-8") as f:
        for linea in f:
            linea = linea.strip()
            if linea and not linea.startswith("#") and "," in linea:
                st, ciudad = linea.split(
                    ",", 1
                )  # Con el split parte solo por la primera coma, por lo que asi la ciudad puede llevar comas
                nuevas[st.strip()] = ciudad.strip()

    with lock:
        ciudades.clear()
        ciudades.update(nuevas)


# Llamada a OpenWeather, si falla devuelve None
def consultar(ciudad):
    try:
        # la libreria construye la URL y escapa espacios y tildes
        r = requests.get(OWM_URL, params={"q": ciudad, "appid": OWM_KEY}, timeout=3)
        if r.status_code != 200:
            # 401 = clave no válida o no activa, 404 = ciudad no encontrada 429 = demasiadas llamadas
            print(f"[WM_W] OpenWeather {r.status_code} para '{ciudad}': {r.text[:80]}")
            return None, r.status_code == 401 or r.status_code >= 500

        j = r.json()
        return (
            {
                "temp_c": round(j["main"]["temp"] - 273.15, 1),
                "condicion": j["weather"][0]["main"],
            },
            False,
        )  # Como OpenWeather nos da la temperatura en Kelvins hay que pasarla a *C

    except requests.RequestException as e:
        print(f"[WM_W] Error consultando '{ciudad}': {e}")
        return None, True

    except (KeyError, ValueError) as e:
        print(f"[WM_W] Respuesta rara de OpenWeather para '{ciudad}': {e}")
        return None, False


# Llamada REST a la API_Central, si sale bien devuelve true y en caso contrario False
def api(metodo, ruta, cuerpo=None):
    try:
        r = requests.request(
            metodo,
            API + ruta,
            json=cuerpo,
            headers={"X-API-Key": API_KEY},
            timeout=3,
            verify=CERT if API.startswith("https") else True,
        )

        if r.status_code >= 400:
            print(
                f"[WM_W] API_Central {metodo} {ruta} -> {r.status_code} {r.text[:80]}"
            )

        return r.status_code < 400

    except requests.RequestException:
        print("[WM_W] Imposible conectar con la API_Central")
        return False


# Le dice a la central si openweather contesta
def avisar_openweather(va_todo_ok):
    global owm_avisado

    if va_todo_ok == owm_avisado:
        return

    if not va_todo_ok:
        print(f"[WM_W] {SIN_CLIMA}")

    elif owm_avisado is not None:  # Si antes estaba caido
        print("[WM_W] Conexion con OpenWeather restablecida")

    if api(
        "PUT",
        "/api/v1/openweather",
        {"disponible": va_todo_ok, "error": "" if va_todo_ok else SIN_CLIMA},
    ):
        owm_avisado = va_todo_ok


# Al rrancar las alertas que la central ya tiene se van a marcar como avisadas
def sincronizar_alertas():
    try:
        r = requests.get(
            API + "/api/v1/estaciones",
            timeout=3,
            verify=CERT if API.startswith("https") else True,
        )

        for e in r.json():
            if e.get("alerta"):
                alerta[e["id"]] = True

        print(
            f"[WM_W] Alertas que ya tenia la Central: {[st for st, a in alerta.items() if a] or 'ninguna'}"
        )
        return True

    except (requests.RequestException, ValueError, KeyError, TypeError):
        print(
            "[WM_W] Imposible conectar con la API_Central para ver sus alertas (Reintento en el proximo ciclo)"
        )
        return False


# Vuelta completa, se consulta OpenWeather y para cada estacion manda la lectura y avisa si ha cambiado el estado
def ciclo():
    global turno, sincronizando

    if not sincronizando:
        sincronizando = sincronizar_alertas()

    with lock:
        copia = dict(
            ciudades
        )  # Vamos trabajar usando una copia para que asi mientras tanto el menu pueda cambiar de ciudades

    # Si a una estacion se le quita la ciudad por cualquier medio, se cancela
    for st in [s for s, activa in alerta.items() if activa and s not in copia]:
        if api("DELETE", f"/api/v1/alertas/{st}"):
            alerta[st] = False
            print(f"[WM_W] Alerta cancelada {st}: ya no tiene ciudad")

    # Primero consultamos Openweather, cada ciudad se consulta una sola vez aunque varias estaciones la compartan
    distintas = sorted(set(copia.values()))

    if distintas:
        # Como el plan gratuito solo admite 60 llamadas por minuto, si hay un ciclo cada 4s habra 15 ciclos. Por lo que habra como maximo 4 llamadas por ciclo
        n = min(
            MAX_LLAMADAS, len(distintas)
        )  # Hay que tener en cuenta que si hay mas ciudades que MAX_LLAMADAS, iremos rotando, cada ciclo tendre unas distintas

        caidas = 0

        for i in range(n):
            c = distintas[(turno + i) % len(distintas)]
            lec, caido = consultar(c)
            caidas += caido

            if lec:
                cache[c] = lec
        turno = (turno + n) % len(distintas)

        avisar_openweather(caidas < n)

    # Ahora notificamos a la API_Central
    for st, ciudad in copia.items():
        lec = cache.get(ciudad)

        if not lec:  # Si no dato de esa ciudad o ha fallado la consulta
            continue

        adversa = (
            lec["temp_c"] < 0 or lec["condicion"] in LLUVIA
        )  # Si hay condiciones adversas, si hay menos de 0 grados es helada, sino lluvia
        motivo = "HELADA" if lec["temp_c"] < 0 else "LLUVIA"

        api(
            "PUT", f"/api/v1/clima/{st}", {"ciudad": ciudad, **lec, "alerta": adversa}
        )  # La lectura se manda siempre, sera lo que use el front para pintar el clima

        # La alerta se manda cuando se cambia de estado
        if adversa and not alerta.get(st):
            if api(
                "PUT",
                f"/api/v1/alertas/{st}",
                {"motivo": motivo, "ciudad": ciudad, "temp_c": lec["temp_c"]},
            ):
                alerta[st] = (
                    True  # Se marcaa como avisada si la API responde bien, si estaba caida se volvera a intentar en el siguiente ciclo
                )

                print(f"[WM_W] ALERTA {st} ({ciudad}): {motivo} {lec['temp_c']} *C")

        elif not adversa and alerta.get(st):  # Antes habia alerta, pero ahora ya no
            if api("DELETE", f"/api/v1/alertas/{st}"):
                alerta[st] = False
                print(
                    f"[WM_W] Alerta cancelada {st} ({ciudad}): {lec['temp_c']} *C, {lec['condicion']}"
                )


# Repite el ciclo cada x segundos todo el rato, es el hilo de fondo.
# Ademas antes de cada ciclo mira si ciudades.txt ha cambiado y si cambia lo vuelve a leer.
def bucle(fichero):
    ultima_mod = 0
    while True:
        try:
            if (
                fichero
                and os.path.exists(fichero)
                and os.path.getmtime(fichero) != ultima_mod
            ):
                ultima_mod = os.path.getmtime(fichero)
                carga_fichero(fichero)
                print(f"[WM_W] Ciudades recargadas: {ciudades}")
            ciclo()

        except Exception as e:
            print(f"[WM_W] Error en el ciclo: {e}")

        time.sleep(PERIODO)


# Esto es lo que se ve en el panel web
def estado_wmw():
    with lock:
        asignadas = dict(ciudades)

    return {
        "ciudades": ", ".join(f"{st} = {c}" for st, c in sorted(asignadas.items()))
        or "ninguna",
        "alertas activas": ", ".join(st for st, a in sorted(alerta.items()) if a)
        or "ninguna",
        "ultimas lecturas": "; ".join(
            f"{c}: {l['temp_c']} C {l['condicion']}" for c, l in sorted(cache.items())
        )
        or "ninguna",
        "OpenWeather": SIN_CLIMA if owm_avisado is False else "responde",
        "periodo (s)": PERIODO,
        "API_Central": API,
    }


# Botones del panel
def boton_ciudad(d):
    st = (d.get("estacion") or "").strip()
    ciudad = (d.get("ciudad") or "").strip()

    if not st or not ciudad:
        return "Hacen falta la estacion y la ciudad"

    with lock:
        ciudades[st] = ciudad

    return f"{st} -> {ciudad}"


def boton_quitar(d):
    st = (d.get("estacion") or "").strip()

    with lock:
        existia = ciudades.pop(st, None)

    return f"{st} quitada" if existia else f"{st} no tenia ciudad"


# Menu por teclado
def menu():
    print("Ordenes: ciudad <ST> <ciudad> | quitar <ST> | listar | salir")

    while True:
        try:
            p = input(
                "WM_W> "
            ).split(
                maxsplit=2
            )  # Parte como mucho en tres, asi tenemos en cuenta casos con ciudades con mas de una palabra

        except EOFError:
            return

        if not p:
            continue
        o = p[0].lower()

        if o == "ciudad" and len(p) == 3:
            with lock:
                ciudades[p[1]] = p[2]
            print(f"{p[1]} -> {p[2]}")

        elif o == "quitar" and len(p) == 2:
            with lock:
                ciudades.pop(p[1], None)

        elif o == "listar":
            print(ciudades, alerta)

        elif o == "salir":
            return


# Main
if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        print("Uso: python WM_W.py <url_api_central> [ciudades.txt]")
        sys.exit(1)

    if not OWM_KEY:
        print("Falta la variable de la API key de OpenWeather -> WM_OWM_KEY")
        sys.exit(1)

    API = sys.argv[1].rstrip("/")  # URL de la API_Central

    threading.Thread(
        target=bucle, args=(sys.argv[2] if len(sys.argv) == 3 else None,), daemon=True
    ).start()

    if os.environ.get("WM_PANEL"):
        panel_mini.arrancar(
            os.environ["WM_PANEL"],
            "WM_W",
            estado_wmw,
            [
                panel_mini.Accion(
                    "ciudad",
                    "Asignar ciudad a una estacion",
                    boton_ciudad,
                    [
                        ("estacion", "Estacion (ST1...) ", ""),
                        ("ciudad", "Ciudad", "Alicante"),
                    ],
                ),
                panel_mini.Accion(
                    "quitar",
                    "Quitar una estacion",
                    boton_quitar,
                    [("estacion", "Estacion", lambda: sorted(ciudades))],
                    peligro=True,
                ),
            ],
        )

    menu()

    while os.environ.get("WM_PANEL"):
        time.sleep(60)
