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
    # Diccionario nuevo: asi el fichero se lee entero antes de tocar 'ciudades'
    nuevas = {}
    with open(ruta, encoding="utf-8") as f:
        # Una ciudad por linea con formato 'ST1,Alicante'
        for linea in f:
            linea = linea.strip()
            # Se saltan las lineas vacias, los comentarios (#) y las que no tienen coma
            if linea and not linea.startswith("#") and "," in linea:
                st, ciudad = linea.split(
                    ",", 1
                )  # Con el split parte solo por la primera coma, por lo que asi la ciudad puede llevar comas
                nuevas[st.strip()] = ciudad.strip()

    # El lock evita que el menu y el ciclo lean 'ciudades' a medio cambiar
    with lock:
        # Se sustituye todo: lo que ya no esta en el fichero deja de tener ciudad
        ciudades.clear()
        ciudades.update(nuevas)


# Llamada a OpenWeather, si falla devuelve None
def consultar(ciudad):
    # Cualquier fallo de red se captura para que no se caiga el hilo
    try:
        # la libreria construye la URL y escapa espacios y tildes
        # params hace que requests escape la ciudad; appid es la clave de OpenWeather; timeout de 3 s
        r = requests.get(OWM_URL, params={"q": ciudad, "appid": OWM_KEY}, timeout=3)
        # Devuelve (lectura, caido): el segundo valor dice si OpenWeather esta caido o la clave no vale
        if r.status_code != 200:
            # 401 = clave no válida o no activa, 404 = ciudad no encontrada 429 = demasiadas llamadas
            print(f"[WM_W] OpenWeather {r.status_code} para '{ciudad}': {r.text[:80]}")
            # 401 (clave mala) y 5xx cuentan como OpenWeather caido; un 404 (ciudad no encontrada) no, porque el servicio funciona
            return None, r.status_code == 401 or r.status_code >= 500

        j = r.json()
        return (
            {
                # Kelvin -> Celsius, con un decimal
                "temp_c": round(j["main"]["temp"] - 273.15, 1),
                # 'main' es el tipo de tiempo: Clear, Rain, Snow...
                "condicion": j["weather"][0]["main"],
            },
            False,
        )  # Como OpenWeather nos da la temperatura en Kelvins hay que pasarla a *C

    except requests.RequestException as e:
        print(f"[WM_W] Error consultando '{ciudad}': {e}")
        # Sin conexion con OpenWeather: cuenta como caido
        return None, True

    except (KeyError, ValueError) as e:
        print(f"[WM_W] Respuesta rara de OpenWeather para '{ciudad}': {e}")
        # Respuesta sin los campos esperados: no es culpa del servicio, no cuenta como caido
        return None, False


# Llamada REST a la API_Central, si sale bien devuelve true y en caso contrario False
def api(metodo, ruta, cuerpo=None):
    # Una sola funcion para todas las llamadas de escritura a la API_Central
    try:
        r = requests.request(
            metodo,
            API + ruta,
            json=cuerpo,
            # X-API-Key es la clave que la API exige para PUT y DELETE
            headers={"X-API-Key": API_KEY},
            timeout=3,
            # Con HTTPS se verifica contra el certificado fijado (cert.pem); con http se usa la verificacion normal
            verify=CERT if API.startswith("https") else True,
        )

        # Cualquier 4xx/5xx se imprime para poder ver el motivo (por ejemplo 401 por clave de API mala)
        if r.status_code >= 400:
            print(
                f"[WM_W] API_Central {metodo} {ruta} -> {r.status_code} {r.text[:80]}"
            )

        # True si salio bien (codigo < 400); asi el que llama sabe si debe reintentar
        return r.status_code < 400

    except requests.RequestException:
        print("[WM_W] Imposible conectar con la API_Central")
        return False


# Le dice a la central si openweather contesta
def avisar_openweather(va_todo_ok):
    global owm_avisado

    # Solo se avisa a la Central cuando cambia el estado de OpenWeather, no en cada ciclo
    if va_todo_ok == owm_avisado:
        return

    # No va bien: se saca por consola el mensaje de SIN_CLIMA
    if not va_todo_ok:
        print(f"[WM_W] {SIN_CLIMA}")

    # Si ya estaba avisado como caido y ahora va bien, se informa de que se ha restablecido (owm_avisado is None es el primer ciclo)
    elif owm_avisado is not None:  # Si antes estaba caido
        print("[WM_W] Conexion con OpenWeather restablecida")

    # PUT /openweather con disponible y el error; la Central lo enseña en su panel y en el Front
    if api(
        "PUT",
        "/api/v1/openweather",
        {"disponible": va_todo_ok, "error": "" if va_todo_ok else SIN_CLIMA},
    ):
        # Solo se da por avisado si la API respondio bien; si no, se vuelve a intentar en el ciclo siguiente
        owm_avisado = va_todo_ok


# Al rrancar las alertas que la central ya tiene se van a marcar como avisadas
def sincronizar_alertas():
    try:
        # GET /estaciones no necesita API key
        r = requests.get(
            API + "/api/v1/estaciones",
            timeout=3,
            verify=CERT if API.startswith("https") else True,
        )

        # Cada estacion de la API trae el campo 'alerta'
        for e in r.json():
            if e.get("alerta"):
                # Se marcan como ya avisadas, asi al reiniciar WM_W no se vuelve a mandar una alerta que la Central ya tiene
                alerta[e["id"]] = True

        print(
            f"[WM_W] Alertas que ya tenia la Central: {[st for st, a in alerta.items() if a] or 'ninguna'}"
        )
        # True = ya esta sincronizado, no se vuelve a pedir en los ciclos siguientes
        return True

    # Si la API esta caida o responde algo raro, se devuelve False y se reintenta en el ciclo siguiente
    except (requests.RequestException, ValueError, KeyError, TypeError):
        print(
            "[WM_W] Imposible conectar con la API_Central para ver sus alertas (Reintento en el proximo ciclo)"
        )
        return False


# Vuelta completa, se consulta OpenWeather y para cada estacion manda la lectura y avisa si ha cambiado el estado
def ciclo():
    global turno, sincronizando

    # Mientras no se haya podido leer las alertas de la Central, se reintenta al principio de cada ciclo
    if not sincronizando:
        sincronizando = sincronizar_alertas()

    # Se copia con el lock para trabajar sin que el menu cambie las ciudades a mitad
    with lock:
        copia = dict(
            ciudades
        )  # Vamos trabajar usando una copia para que asi mientras tanto el menu pueda cambiar de ciudades

    # Si a una estacion se le quita la ciudad por cualquier medio, se cancela
    # Estaciones con alerta activa a las que se les ha quitado la ciudad: no habra mas lecturas, asi que la alerta se cancela
    for st in [s for s, activa in alerta.items() if activa and s not in copia]:
        # DELETE /alertas/<id> = cancelar la alerta
        if api("DELETE", f"/api/v1/alertas/{st}"):
            # Solo se marca como cancelada si la API respondio bien
            alerta[st] = False
            print(f"[WM_W] Alerta cancelada {st}: ya no tiene ciudad")

    # Primero consultamos Openweather, cada ciudad se consulta una sola vez aunque varias estaciones la compartan
    # set() quita las ciudades repetidas: dos estaciones con la misma ciudad = una sola llamada; sorted para que el orden rotatorio sea estable
    distintas = sorted(set(copia.values()))

    if distintas:
        # Como el plan gratuito solo admite 60 llamadas por minuto, si hay un ciclo cada 4s habra 15 ciclos. Por lo que habra como maximo 4 llamadas por ciclo
        # No mas de MAX_LLAMADAS ciudades por ciclo
        n = min(
            MAX_LLAMADAS, len(distintas)
        )  # Hay que tener en cuenta que si hay mas ciudades que MAX_LLAMADAS, iremos rotando, cada ciclo tendre unas distintas

        # Cuantas de las consultas de este ciclo han fallado por estar OpenWeather caido
        caidas = 0

        for i in range(n):
            # turno hace que cada ciclo empiece por una ciudad distinta (rotacion)
            c = distintas[(turno + i) % len(distintas)]
            # consultar devuelve (lectura, caido)
            lec, caido = consultar(c)
            # True cuenta como 1, False como 0
            caidas += caido

            # Solo se guarda en la cache si hubo lectura; si falla se queda la anterior
            if lec:
                cache[c] = lec
        # Se avanza el turno para que el siguiente ciclo consulte otras ciudades
        turno = (turno + n) % len(distintas)

        # OpenWeather se considera caido solo si fallaron todas las consultas del ciclo (caidas == n)
        avisar_openweather(caidas < n)

    # Ahora notificamos a la API_Central
    for st, ciudad in copia.items():
        # Se usa la cache: si una ciudad no se consulto este ciclo se usa su ultima lectura
        lec = cache.get(ciudad)

        if not lec:  # Si no dato de esa ciudad o ha fallado la consulta
            continue

        # Alerta si hay menos de 0 grados o si llueve (Rain/Drizzle/Thunderstorm)
        adversa = (
            lec["temp_c"] < 0 or lec["condicion"] in LLUVIA
        )  # Si hay condiciones adversas, si hay menos de 0 grados es helada, sino lluvia
        # El motivo solo se usa cuando adversa es True
        motivo = "HELADA" if lec["temp_c"] < 0 else "LLUVIA"

        # Siempre se manda la lectura, tenga o no alerta, para que el Front enseñe el clima
        api(
            "PUT", f"/api/v1/clima/{st}", {"ciudad": ciudad, **lec, "alerta": adversa}
        )  # La lectura se manda siempre, sera lo que use el front para pintar el clima

        # La alerta se manda cuando se cambia de estado
        # Entra aqui solo en el cambio de estado: hay alerta nueva y antes no habia
        if adversa and not alerta.get(st):
            # Se marca como avisada solo si la API respondio bien; si no, se reintenta en el ciclo siguiente
            if api(
                "PUT",
                f"/api/v1/alertas/{st}",
                {"motivo": motivo, "ciudad": ciudad, "temp_c": lec["temp_c"]},
            ):
                alerta[st] = (
                    True  # Se marcaa como avisada si la API responde bien, si estaba caida se volvera a intentar en el siguiente ciclo
                )

                print(f"[WM_W] ALERTA {st} ({ciudad}): {motivo} {lec['temp_c']} *C")

        # Cambio al reves: habia alerta y el clima ya es bueno, se cancela
        elif not adversa and alerta.get(st):  # Antes habia alerta, pero ahora ya no
            if api("DELETE", f"/api/v1/alertas/{st}"):
                alerta[st] = False
                print(
                    f"[WM_W] Alerta cancelada {st} ({ciudad}): {lec['temp_c']} *C, {lec['condicion']}"
                )


# Repite el ciclo cada x segundos todo el rato, es el hilo de fondo.
# Ademas antes de cada ciclo mira si ciudades.txt ha cambiado y si cambia lo vuelve a leer.
def bucle(fichero):
    # ultima_mod = fecha de modificacion que se leyo por ultima vez (0 = nunca)
    ultima_mod = 0
    while True:
        try:
            # Si el fichero existe y su fecha ha cambiado, se vuelve a leer
            if (
                fichero
                and os.path.exists(fichero)
                and os.path.getmtime(fichero) != ultima_mod
            ):
                ultima_mod = os.path.getmtime(fichero)
                carga_fichero(fichero)
                print(f"[WM_W] Ciudades recargadas: {ciudades}")
            # El ciclo se ejecuta siempre, haya cambiado el fichero o no
            ciclo()

        # Un fallo en un ciclo no debe parar el hilo: se imprime y se sigue
        except Exception as e:
            print(f"[WM_W] Error en el ciclo: {e}")

        # Pausa de PERIODO segundos entre ciclos
        time.sleep(PERIODO)


# Esto es lo que se ve en el panel web
def estado_wmw():
    # Copia con el lock para recorrerla sin que otro hilo la cambie
    with lock:
        asignadas = dict(ciudades)

    return {
        # Una cadena 'ST1 = Madrid, ST2 = Alicante' o 'ninguna'
        "ciudades": ", ".join(f"{st} = {c}" for st, c in sorted(asignadas.items()))
        or "ninguna",
        "alertas activas": ", ".join(st for st, a in sorted(alerta.items()) if a)
        or "ninguna",
        "ultimas lecturas": "; ".join(
            f"{c}: {l['temp_c']} C {l['condicion']}" for c, l in sorted(cache.items())
        )
        or "ninguna",
        # Si la ultima respuesta fue que OpenWeather esta caido se enseña el mensaje, si no 'responde'
        "OpenWeather": SIN_CLIMA if owm_avisado is False else "responde",
        "periodo (s)": PERIODO,
        "API_Central": API,
    }


# Botones del panel
def boton_ciudad(d):
    # 'or ""' evita que un campo vacio (None) rompa el strip
    st = (d.get("estacion") or "").strip()
    ciudad = (d.get("ciudad") or "").strip()

    # Hacen falta las dos cosas
    if not st or not ciudad:
        return "Hacen falta la estacion y la ciudad"

    # Asigna o cambia la ciudad: el siguiente ciclo ya la usa
    with lock:
        ciudades[st] = ciudad

    return f"{st} -> {ciudad}"


def boton_quitar(d):
    st = (d.get("estacion") or "").strip()

    with lock:
        # pop devuelve el valor o None: asi se sabe si la estacion tenia ciudad
        existia = ciudades.pop(st, None)

    return f"{st} quitada" if existia else f"{st} no tenia ciudad"


# Menu por teclado
def menu():
    # Menu de consola; el panel web hace lo mismo con botones
    print("Ordenes: ciudad <ST> <ciudad> | quitar <ST> | listar | salir")

    while True:
        try:
            # Lee una linea y la parte en 3 trozos como mucho: 'ciudad ST1 San Vicente del Raspeig' -> ['ciudad','ST1','San Vicente del Raspeig']
            p = input(
                "WM_W> "
            ).split(
                maxsplit=2
            )  # Parte como mucho en tres, asi tenemos en cuenta casos con ciudades con mas de una palabra

        # Sin consola (contenedor sin stdin) el hilo termina
        except EOFError:
            return

        # Linea vacia: se vuelve a pedir
        if not p:
            continue
        # El primer trozo es la orden, en minusculas
        o = p[0].lower()

        # 'ciudad <ST> <ciudad>': tres trozos exactamente
        if o == "ciudad" and len(p) == 3:
            with lock:
                ciudades[p[1]] = p[2]
            print(f"{p[1]} -> {p[2]}")

        # 'quitar <ST>': dos trozos; la alerta de esa estacion se cancela en el siguiente ciclo
        elif o == "quitar" and len(p) == 2:
            with lock:
                ciudades.pop(p[1], None)

        # Para ver por consola las ciudades y las alertas
        elif o == "listar":
            print(ciudades, alerta)

        elif o == "salir":
            return


# Main
if __name__ == "__main__":
    # Se necesita la URL de la API y, opcional, el fichero de ciudades
    if len(sys.argv) not in (2, 3):
        print("Uso: python WM_W.py <url_api_central> [ciudades.txt]")
        sys.exit(1)

    # Sin clave de OpenWeather no se puede hacer nada util
    if not OWM_KEY:
        print("Falta la variable de la API key de OpenWeather -> WM_OWM_KEY")
        sys.exit(1)

    API = sys.argv[1].rstrip("/")  # URL de la API_Central

    # El bucle de consultas va en un hilo en segundo plano (daemon)
    threading.Thread(
        target=bucle, args=(sys.argv[2] if len(sys.argv) == 3 else None,), daemon=True
    ).start()

    # Con WM_PANEL se arranca el panel web con botones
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

    # El menu por consola ocupa el hilo principal
    menu()

    # En un contenedor no hay teclado y menu() vuelve enseguida: este bucle mantiene vivo el proceso
    while os.environ.get("WM_PANEL"):
        time.sleep(60)
