# ============================================================================
# WM_WS_M.py  -  MONITOR de una estación de riego (WaterStation Monitor)
#
# Qué hace:
#   - Hacia la CENTRAL (sockets): se registra, se autentica, manda un latido
#     (PING) cada pocos segundos y le avisa de FUGA / RESUELTA.
#   - Hacia el ENGINE (sockets): hace de servidor, le pregunta "STATUS" cada
#     segundo y según conteste (OK / KO) o deje de contestar, avisa a la Central.
#
# Uso: python WM_WS_M.py <puerto_escolta> <ip_central> <puerto_central> <id_estacion> <ubicacion> [url_registry]
# ============================================================================

# Librerias
import json
import os
import socket
import sys
import threading
import time

import requests

# Para importar la carpeta /common
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common import crypto, panel_mini, tls
from common.protocol import ConnectionClosed, recv_message, send_message

# Cada cuantos segundos manda ping a la central
LATIDO = float(os.environ.get("WM_LATIDO", 2))

# Si el engina tarda mas de esto en contestar al status, se considera que se ha caido
TIMEOUT_ENGINE = float(os.environ.get("WM_TIMEOUT_ENGINE", 3))

# Si la central tarda mas de esto en contestar, se considera caida
TIMEOUT_CENTRAL = float(os.environ.get("WM_TIMEOUT_CENTRAL", 10))

# Segundos que se espera entre reintentos de conexion
REINTENTO = float(os.environ.get("WM_REINTENTO", 3))

URL_REGISTRY = os.environ.get(
    "WM_REGISTRY", "https://localhost:5000"
)  # URL del registro de estaciones
CERT = os.environ.get("WM_CERT", "certs/cert.pem")  # Certificado publico

central_socket = None  # Socket abierto con la central
candado = (
    threading.Lock()
)  # Evita que dos hilos usen el socket de la central al mismo tiempo
en_fuga = True  # Si es igual a true, la estacion estara averiada

engines = 0  # Cuantos engines hay conectados
credencial = None  # la que nos da el registry en el alta
token = None  # Token que se enseña a la central
token_hasta = 0.0  # Hasta cuando valdra el token
clave = None  # clave que da la central al autentificarse

renovar_desde = 0.0  # A partir de cuando se renovara el token
no_renovar = False  # dejar que el token caduque estando conectada
ultimo_intento = 0.0  # ultima vez que se intento renovar
clave_buena = None  # Clave para hacer pruebas
aviso = ""  # Problema actual ya sea con la central o el registry, si esta asi "" no tendra problemas
NO_REGISTRY = "WM_Registry no responde"
ILEGIBLE = "Mensajes con WM_Central no comprensibles"


# El fichero donde se guarda la credencial de la estacion
def fichero_cred():
    return os.path.join(os.environ.get("WM_DATOS", "."), f"cred_{WATERSTATION_ID}.json")


def cargar_cred():
    global credencial

    try:
        with open(fichero_cred()) as f:
            credencial = json.load(f)["credencial"]

    except (FileNotFoundError, ValueError, KeyError):
        credencial = None


# Preticion al registry por HTTPS
def registry(metodo, ruta="", cuerpo=None):
    cabeceras = {"Authorization": f"Bearer {credencial}"} if credencial else {}
    return requests.request(
        metodo,
        f"{URL_REGISTRY}/api/v1/estaciones{ruta}",
        json=cuerpo,
        headers=cabeceras,
        verify=CERT,
        timeout=5,
    )


# El problema actual
def avisar(texto):
    global aviso

    if texto != aviso:
        aviso = texto
        print(texto or "Comunicacion con WM_Central correcta")


# Guarda el token que da el Registry y calcula cuando caduca
def guardar_token(datos):
    global token, token_hasta, renovar_desde
    token = datos["token"]
    token_hasta = time.time() + datos["valido_s"]
    renovar_desde = time.time() + 0.8 * datos["valido_s"]


def pedir_token():
    try:
        r = registry("POST", f"/{WATERSTATION_ID}/token")

    except requests.exceptions.RequestException:
        avisar(NO_REGISTRY)
        return False

    if r.status_code != 201:
        print(f"El Registry no da token ({r.status_code}): {r.text[:80]}")
        return False

    guardar_token(r.json())
    return True


# Dar de alta a la estacion en el Registry
def alta():
    global credencial

    try:
        r = registry("POST", "", {"id": WATERSTATION_ID, "ubicacion": UBICACION})

    except requests.exceptions.RequestException:
        avisar(NO_REGISTRY)
        return NO_REGISTRY

    if r.status_code == 201:
        credencial = r.json()["credencial"]
        guardar_token(r.json())  # Cuando damos de alta traemos el primer token
        with open(fichero_cred(), "w") as f:
            json.dump({"credencial": credencial}, f)

        os.chmod(fichero_cred(), 0o600)
        return "Alta correcta: se ha guardado la credencial. Pulsa 'autenticar'"

    if r.status_code == 409 and credencial:
        return "Ya se habia dado de alta la estacion. " + cambiar_ubicacion(UBICACION)

    if r.status_code == 409:
        return f"{WATERSTATION_ID} ya existe pero no tenemos su credencial: usa otro id"

    return f"Alta rechazada: {r.status_code} {r.json().get('error', r.text)}"


# Cambiar la ubicacion de la estacion en el Registry
def cambiar_ubicacion(nueva):
    global UBICACION

    nueva = nueva.strip().replace("#", " ")  # Hay que tener en cuenta que separa campos

    try:
        r = registry("PUT", f"/{WATERSTATION_ID}", {"ubicacion": nueva})

    except requests.exceptions.RequestException:
        avisar(NO_REGISTRY)
        return NO_REGISTRY

    if r.status_code == 200:
        UBICACION = nueva

        # Si esta autentificada, la central lee la nueva ubi del registry
        if clave:
            enviar_central(f"UBICACION#{WATERSTATION_ID}")

        return f"Ubicacion cambiada a {nueva}"

    return f"Cambio de ubi rechazado: {r.status_code} {r.json().get('error', r.text)}"


# Dar de baja la estacion en el Registry (Tambien borra la credencial guardada)
def baja():
    global credencial, clave, token

    try:
        r = registry("DELETE", f"/{WATERSTATION_ID}")

    except requests.exceptions.RequestException:
        avisar(NO_REGISTRY)
        return NO_REGISTRY

    if r.status_code in (200, 204):
        credencial = None
        clave = None
        token = None
        if os.path.exists(fichero_cred()):
            os.remove(fichero_cred())
        return "Baja correcta: se ha borrado la credencial"

    return f"Baja rechazada: {r.status_code} {r.json().get('error', r.text)}"


# Autentificarse con la central, si todo va bien contesta OK y la clave
def autentificar(reintento=True):
    global central_socket, clave, clave_buena, no_renovar

    if not credencial:
        return "Primero hay que darse de alta en el Registry"

    if (not token or time.time() > token_hasta - 30) and not pedir_token():
        return "El Registry no da token: no se puede autenticar"

    try:
        crudo = socket.create_connection(ADDR_CENTARLITA, timeout=TIMEOUT_CENTRAL)
        s = CTX.wrap_socket(crudo)  # Se comprueba el certificado
        s.settimeout(TIMEOUT_CENTRAL)
        send_message(s, f"AUTENTICAR#{WATERSTATION_ID}#{token}")
        respuesta = recv_message(s)

    except Exception as e:
        avisar("Imposible conectar con WM_Central")
        return f"Imposible conectar con la Central: {e}"

    if respuesta == "KO#TOKEN_CADUCADO" and reintento:
        s.close()
        print("La Central ha comunicado que el token ha caducado: pide otro")
        if not pedir_token():
            return "El Registry no da token: la autentificacion no es posible"
        return autentificar(reintento=False)

    if not respuesta.startswith("OK#"):
        s.close()
        clave = None

        if "ya conectada" in respuesta or "otra estacion" in respuesta:
            return f"La central ya tiene otra {WATERSTATION_ID} conectada (¿esta lanzada en otro ordenador?)"

        return f"Autentificacion DENEGADA por la central ({respuesta}): ¿Esta dada de alta en el registry?"

    clave = respuesta[3:]  # Despues del OK esta la clave
    clave_buena = None
    no_renovar = False
    central_socket = s
    avisar("")
    print("Autentificada: clave recibida")

    # En caso de que este averiada lo recordamos
    if en_fuga:
        threading.Thread(target=fuga_inicial, daemon=True).start()

    return "Autentificada en la central: Se ha recibido la clave"


# Avisa de la averia al autenticarse
def fuga_inicial():
    with candado:
        hablar_central(f"FUGA#{WATERSTATION_ID}")


# Si la central contestada REVOCADA, se queda sin clave y sin servicio hasta nueva autentificacion
def hablar_central(texto):
    global clave, clave_buena

    send_message(central_socket, "C#" + crypto.cifrar(clave, texto))

    try:
        respuesta = crypto.descifrar(
            clave, recv_message(central_socket)[2:]
        )  # Quita OK

    except crypto.ErrorCifrado:
        avisar(ILEGIBLE)
        return None

    if aviso == ILEGIBLE:
        avisar("")

    if respuesta == "KO#TOKEN_CADUCADO" and not texto.startswith("RENOVAR"):
        central_socket.close()
        print(
            "La Central dice que el token ha caducado y ha cortado: se pedira otro y se volvera a autentificar"
        )
        print(autentificar())

    if respuesta == "REVOCADA":
        clave = None
        clave_buena = None
        central_socket.close()
        print("CLAVE REVOCADA: estacion fuera de servicio. Usa la opcion 'autenticar'")

    return respuesta


# Manda un mensaje a la central y devuelve su respuesta. Lo usan el hilo del latido y los hilos de com_engine,
# asi un envio y su respuesta no se mezclan con los de otro hilo.
# Si falla se reconecta con la Central y vuelve a intentarlo.
def enviar_central(msg):
    with candado:
        while clave:
            try:
                return hablar_central(msg)

            except (Exception, ConnectionClosed) as e:
                if aviso != NO_REGISTRY:
                    avisar("Imposible conectar con WM_Central")
                    print(f"Imposible conectar con WM_Central: {e}")
                time.sleep(REINTENTO)
                print(autentificar())

        return None


# Avisaa la Central de que la estacion esta averiada, solo avisa una vez por averia.
def fuga(id_ws):

    global en_fuga

    if en_fuga:
        return

    en_fuga = True
    msg = f"FUGA#{id_ws}"
    print(
        f"[{id_ws}] Envio de averia a Central", msg
    )  # Si el Engine falla o se desconecta se lo comunica a central
    try:
        enviar_central(msg)

    except Exception as e:
        print(
            f"Error al enviar el mensaje de fuga: {e}"
        )  # Si hay problemas al mandar el mensaje salta la excepcion


# Avisa a la central de que se ha resuelto la averia.
def resuelta(id_ws):
    global en_fuga
    if not en_fuga:
        return

    en_fuga = False
    print(
        f"[{id_ws}] Averia resuelta"
    )  # Si el Engine falla o se desconecta se lo comunica a central
    enviar_central(f"RESUELTA#{id_ws}")


# Un hilo por cada Engine que este conectado. Cada segundo pregunta STATUS y actua segun que respuesta haya
def com_engine(conn, addr, id_ws):
    global engines
    print(f"[NUEVA CONEXION ENGINE] {addr} connected.")
    engines += 1

    # Si el engine no conteta a tiempo, recv_message lanza la excepcion y se trata como si fuera una caida
    conn.settimeout(TIMEOUT_ENGINE)
    enviada = object()
    connected = True
    aviso_enviado = ""

    while connected:
        try:
            if clave != enviada:  # Clave nueva o que se ha revocado, hay que pasarla
                actual = clave
                send_message(conn, f"CLAVE#{actual or ''}")
                recv_message(conn)
                enviada = actual
                continue

            if (
                aviso != aviso_enviado
            ):  # El problema con la Central/Registry tambien se ve en el engine
                actual = aviso
                send_message(conn, f"AVISO#{actual}")
                recv_message(conn)
                aviso_enviado = actual
                continue

            send_message(conn, f"STATUS#{id_ws}")
            msg = recv_message(conn)

            # El Engine dice KO: fuga simuilada. Avisamos a la central.
            if "KO" in msg:
                if not en_fuga:
                    print(f"[{id_ws}] Fuga o averia detectada")
                    fuga(id_ws)

            # El engine dice OK si estaba averiada, ahora esta resuelta, si no se recibe respuesta desde el WM_WS_E
            elif msg == "OK":
                resuelta(id_ws)

            time.sleep(1)

        except (Exception, ConnectionClosed) as e:
            # Engine caido, cerrado o sin contestar a tiempo se avisa y se corta
            print(
                f"Error al comunicar con Engine: {e}"
            )  # Si hay problemas salta la excepcion
            fuga(id_ws)
            connected = False

    engines -= 1
    conn.close()


# Al 80% de la vida del token se pedira otro al registry y se manda a la central
def renovar_token(id_ws):
    global ultimo_intento

    if no_renovar or time.time() < renovar_desde or time.time() - ultimo_intento < 5:
        return
    ultimo_intento = time.time()

    if not pedir_token():
        return

    respuesta = enviar_central(f"RENOVAR#{id_ws}#{token}")
    print(
        "Token renovado en la Central"
        if respuesta == "OK"
        else f"La central no acepta el token nuevo ({respuesta})"
    )


def dejar_caducar_prueba():
    global no_renovar
    no_renovar = True

    return f"PRUEBA: el token ya no se renueva. Caduca en {max(0, int(token_hasta - time.time()))} s y la Central cortara; El monitor se reconectara solo"


def cambiar_clave_prueba():
    global clave, clave_buena
    with candado:
        if not clave:
            return "Sin clave: primero hay que autenticarse"

        if clave_buena:
            return "La clave ha cambiado"

        clave_buena, clave = clave, crypto.nueva_clave()
    return "PRUEBA: clave cambiada en la estacion. La central no va a entender sus mensajes"


def volver_clave_buena():
    global clave, clave_buena
    with candado:
        if not clave_buena:
            return "La clave no estaba cambiada"

        clave, clave_buena = clave_buena, None
        return "Ha vuelto la clave buena, la comunacion se recuperara sola"


# El hilo del latido, basicamente, cada segundos manda ping a la central
def latido(id_ws):
    while True:
        time.sleep(LATIDO)
        if clave:
            renovar_token(id_ws)
            enviar_central(f"PING#{id_ws}")


# Menu
def menu():
    op_menu = {
        "1": alta,
        "2": baja,
        "3": pulsar_autentificar,
        "4": estado_monitor,
        "6": cambiar_clave_prueba,
        "7": volver_clave_buena,
        "8": dejar_caducar_prueba,
    }

    while True:
        print(
            "\n 1) alta en Registry 2) baja 3) autenticar en la Central 4) estado 5) cambiar ubicacion"
            "\n 6) PRUEBA: cambiar la clave solo aqui 7) volver a la clave buena 8) PRUEBA: dejar caducar el token"
        )

        try:
            opcion = input("WS_M> ").strip()

        except EOFError:
            return

        if opcion in op_menu:
            print(op_menu[opcion]())

        elif opcion == "5":
            print(cambiar_ubicacion(input("Nueva ubicacion: ")))


# Servidor que espera a los engines, cada conexion nueva se atiende en su propio hilo.
# daemon= True, si se cierra el monitor, estos hilos no lo mantienen vivo
def start(server_socket, id, addr_escuchar):
    server_socket.listen()
    print(f"[LISTENING] Servidor a la escucha en {addr_escuchar}")

    while True:
        conn, addr = server_socket.accept()
        thread = threading.Thread(target=com_engine, args=(conn, addr, id), daemon=True)
        thread.start()

        CONEX_ACTIVAS = threading.active_count() - 1
        print(f"[CONEXIONES ACTIVAS] {CONEX_ACTIVAS}")


def estado_monitor():
    return {
        "estacion": WATERSTATION_ID,
        "ubicacion": UBICACION,
        "registrada (credencial)": "si" if credencial else "no",
        "token": f"válido aún {int(token_hasta - time.time())} s"
        if token and time.time() < token_hasta
        else "caducado o sin token",
        "renovación del token": "PRUEBA: no se renueva"
        if no_renovar
        else "automática (al 80% de su vida)",
        "autentificada (clave)": ("CAMBIADA (prueba)" if clave_buena else "si")
        if clave
        else "no",
        "engine": "conectado" if engines else "sin engine",
        "averia": "si" if en_fuga else "no",
        "aviso": aviso or "ninguno",
    }


def pulsar_autentificar():
    cargar_cred()
    return autentificar()


######################### MAIN ##########################


if len(sys.argv) in (6, 7):
    PUERTO_ESCOLTA = int(sys.argv[1])  # Puerto donde se escucha al engine
    IP_CENTRALITA = sys.argv[2]
    PUERTO_CENTRALITA = int(sys.argv[3])
    WATERSTATION_ID = sys.argv[4]
    UBICACION = sys.argv[5]
    URL_REGISTRY = (
        sys.argv[6] if len(sys.argv) == 7 else "https://localhost:5000"
    ).rstrip("/")
    ADDR_CENTARLITA = (IP_CENTRALITA, PUERTO_CENTRALITA)
    CTX = tls.contexto_cliente(CERT)

    if os.environ.get("WM_PANEL"):
        panel_mini.arrancar(
            os.environ["WM_PANEL"],
            f"Monitor {WATERSTATION_ID}",
            estado_monitor,
            [
                panel_mini.Accion("alta", "Alta en el Registry", lambda d: alta()),
                panel_mini.Accion(
                    "autenticar",
                    "Autenticar en la Central",
                    lambda d: pulsar_autentificar(),
                ),
                panel_mini.Accion(
                    "ubicacion",
                    "Cambiar ubicación",
                    lambda d: cambiar_ubicacion(d.get("ubicacion", "")),
                    [("ubicacion", "Nueva ubicación", "")],
                ),
                panel_mini.Accion(
                    "baja", "Baja en el Registry", lambda d: baja(), peligro=True
                ),
                panel_mini.Accion(
                    "clave_mal",
                    "PRUEBA: cambiar la clave solo aqui",
                    lambda d: cambiar_clave_prueba(),
                    peligro=True,
                ),
                panel_mini.Accion(
                    "clave_bien", "Volver a clave buena", lambda d: volver_clave_buena()
                ),
                panel_mini.Accion(
                    "token_caduca",
                    "PRUEBA: dejar caducar el token",
                    lambda d: dejar_caducar_prueba(),
                    peligro=True,
                ),
            ],
        )

    cargar_cred()

    if not credencial and os.environ.get("WM_AUTO") == "1":
        print(alta())

    if credencial:
        print(autentificar())

    else:
        print("Sin credencial: usa 'alta' y luego 'autenticar'")

    # Arraca el latido en segundo plano
    threading.Thread(target=latido, args=(WATERSTATION_ID,), daemon=True).start()
    threading.Thread(target=menu, daemon=True).start()  # Hilo del menu de usuario

    # Abrir el servidor para el engine, SO_REUSADOR permite relanzar el monitor enseguida
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    ADDR_ESCOLTA = ("0.0.0.0", PUERTO_ESCOLTA)
    server_socket.bind(ADDR_ESCOLTA)

    print(f"Iniciando Monitor {WATERSTATION_ID}")
    start(server_socket, WATERSTATION_ID, ADDR_ESCOLTA)

else:
    print(
        "Uso: python WM_WS_M.py <puerto_escolta> <ip_central> <puerto_central> <id_estacion> <ubicacion> [url_registry]"
    )
