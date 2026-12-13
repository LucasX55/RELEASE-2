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

    # Lee la credencial que se guardo en el alta (cred_<id>.json)
    try:
        with open(fichero_cred()) as f:
            credencial = json.load(f)["credencial"]

    # Si no existe el fichero o esta mal formado, es como si no tuviera credencial todavia
    except (FileNotFoundError, ValueError, KeyError):
        credencial = None


# Preticion al registry por HTTPS
def registry(metodo, ruta="", cuerpo=None):
    # Con credencial se manda 'Authorization: Bearer <credencial>'; en el alta todavia no hay, asi que va sin cabecera
    cabeceras = {"Authorization": f"Bearer {credencial}"} if credencial else {}
    # verify=CERT: HTTPS contra el certificado fijado (cert.pem); timeout=5 para que no se quede colgado si el Registry no responde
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

    # Solo se imprime cuando cambia el problema, para no repetir el mismo mensaje cada 2 segundos
    if texto != aviso:
        aviso = texto
        # Si el aviso es vacio se informa de que la comunicacion se ha restablecido
        print(texto or "Comunicacion con WM_Central correcta")


# Guarda el token que da el Registry y calcula cuando caduca
def guardar_token(datos):
    global token, token_hasta, renovar_desde
    # El Registry da el token y cuantos segundos vale
    token = datos["token"]
    # Instante exacto de caducidad = ahora + validez
    token_hasta = time.time() + datos["valido_s"]
    # Se renueva al 80 % de la vida: 0,8 * validez desde ahora
    renovar_desde = time.time() + 0.8 * datos["valido_s"]


def pedir_token():
    try:
        # POST /<id>/token con la credencial como Bearer: renovar o pedir un token nuevo
        r = registry("POST", f"/{WATERSTATION_ID}/token")

    except requests.exceptions.RequestException:
        # Registry caido o sin red: se pone el aviso y se devuelve False
        avisar(NO_REGISTRY)
        return False

    # Solo vale 201 (token emitido); cualquier otro codigo, error
    if r.status_code != 201:
        print(f"El Registry no da token ({r.status_code}): {r.text[:80]}")
        return False

    # Guarda el token nuevo y calcula cuando caduca y cuando toca renovarlo
    guardar_token(r.json())
    return True


# Dar de alta a la estacion en el Registry
def alta():
    global credencial

    try:
        # Alta: manda id y ubicacion; el Registry responde con la credencial y el primer token
        r = registry("POST", "", {"id": WATERSTATION_ID, "ubicacion": UBICACION})

    except requests.exceptions.RequestException:
        avisar(NO_REGISTRY)
        return NO_REGISTRY

    if r.status_code == 201:
        # Alta correcta (201)
        credencial = r.json()["credencial"]
        # Guarda la credencial en memoria
        guardar_token(r.json())  # Cuando damos de alta traemos el primer token
        # Y en un fichero, para no perderla si se reinicia el monitor
        with open(fichero_cred(), "w") as f:
            json.dump({"credencial": credencial}, f)

        # Solo el propietario puede leer/escribir el fichero (rw-------)
        os.chmod(fichero_cred(), 0o600)
        return "Alta correcta: se ha guardado la credencial. Pulsa 'autenticar'"

    # 409 = el id ya existe. Si ademas tenemos credencial, es nuestra estacion: solo se actualiza la ubicacion
    if r.status_code == 409 and credencial:
        return "Ya se habia dado de alta la estacion. " + cambiar_ubicacion(UBICACION)

    # 409 sin credencial: otra estacion usa ese id y no podemos demostrar que es nuestro
    if r.status_code == 409:
        return f"{WATERSTATION_ID} ya existe pero no tenemos su credencial: usa otro id"

    # Cualquier otro error: se enseña el mensaje del Registry
    return f"Alta rechazada: {r.status_code} {r.json().get('error', r.text)}"


# Cambiar la ubicacion de la estacion en el Registry
def cambiar_ubicacion(nueva):
    global UBICACION

    # '#' separa campos en el protocolo por socket, asi que se cambia por un espacio
    nueva = nueva.strip().replace("#", " ")  # Hay que tener en cuenta que separa campos

    try:
        # PUT con la credencial: el Registry comprueba que es nuestra antes de cambiarla
        r = registry("PUT", f"/{WATERSTATION_ID}", {"ubicacion": nueva})

    except requests.exceptions.RequestException:
        avisar(NO_REGISTRY)
        return NO_REGISTRY

    # 200 = cambiada en el Registry
    if r.status_code == 200:
        UBICACION = nueva

        # Si esta autentificada, la central lee la nueva ubi del registry
        # Solo se avisa a la Central si ya estamos autenticados: ella vuelve a leer la ubicacion del Registry
        if clave:
            # UBICACION#<id> cifrado con Fernet, como el resto de mensajes
            enviar_central(f"UBICACION#{WATERSTATION_ID}")

        return f"Ubicacion cambiada a {nueva}"

    return f"Cambio de ubi rechazado: {r.status_code} {r.json().get('error', r.text)}"


# Dar de baja la estacion en el Registry (Tambien borra la credencial guardada)
def baja():
    global credencial, clave, token

    # DELETE con la credencial: solo puede borrarla quien la tiene
    try:
        r = registry("DELETE", f"/{WATERSTATION_ID}")

    except requests.exceptions.RequestException:
        avisar(NO_REGISTRY)
        return NO_REGISTRY

    # 200 o 204: borrado correcto
    if r.status_code in (200, 204):
        # Se olvida todo: credencial, clave y token
        credencial = None
        clave = None
        token = None
        # Tambien se borra el fichero de la credencial
        if os.path.exists(fichero_cred()):
            os.remove(fichero_cred())
        return "Baja correcta: se ha borrado la credencial"

    return f"Baja rechazada: {r.status_code} {r.json().get('error', r.text)}"


# Autentificarse con la central, si todo va bien contesta OK y la clave
def autentificar(reintento=True):
    global central_socket, clave, clave_buena, no_renovar

    # Sin credencial no hay forma de autenticarse
    if not credencial:
        return "Primero hay que darse de alta en el Registry"

    # Si no hay token o le quedan menos de 30 s, se pide uno nuevo antes de conectar
    if (not token or time.time() > token_hasta - 30) and not pedir_token():
        return "El Registry no da token: no se puede autenticar"

    try:
        # Conexion TCP normal con la Central (puerto de los sockets)
        crudo = socket.create_connection(ADDR_CENTARLITA, timeout=TIMEOUT_CENTRAL)
        # La envuelve en TLS: verifica que el certificado es el que tenemos fijado
        s = CTX.wrap_socket(crudo)  # Se comprueba el certificado
        s.settimeout(TIMEOUT_CENTRAL)
        # Primer mensaje del protocolo: id de la estacion y token, ya dentro del canal TLS
        send_message(s, f"AUTENTICAR#{WATERSTATION_ID}#{token}")
        # La Central responde OK#<clave>, KO#... o REVOCADA
        respuesta = recv_message(s)

    # Cualquier fallo de conexion: se avisa y se vuelve a intentar mas tarde
    except Exception as e:
        avisar("Imposible conectar con WM_Central")
        return f"Imposible conectar con la Central: {e}"

    # La Central dice que el token caducó: se pide uno nuevo y se reintenta UNA vez (reintento=False evita bucles)
    if respuesta == "KO#TOKEN_CADUCADO" and reintento:
        s.close()
        print("La Central ha comunicado que el token ha caducado: pide otro")
        if not pedir_token():
            return "El Registry no da token: la autentificacion no es posible"
        return autentificar(reintento=False)

    # Si no es OK#<clave> se deniega y se cierra la conexion
    if not respuesta.startswith("OK#"):
        s.close()
        clave = None

        # Un id ya conectado desde otro sitio se distingue del resto de errores para dar un mensaje util
        if "ya conectada" in respuesta or "otra estacion" in respuesta:
            return f"La central ya tiene otra {WATERSTATION_ID} conectada (¿esta lanzada en otro ordenador?)"

        return f"Autentificacion DENEGADA por la central ({respuesta}): ¿Esta dada de alta en el registry?"

    # Todo lo que va detras de 'OK#' es la clave simetrica (Fernet) de esta estacion
    clave = respuesta[3:]  # Despues del OK esta la clave
    # Se descarta cualquier clave de prueba anterior
    clave_buena = None
    # Se cancela la prueba de dejar caducar el token
    no_renovar = False
    # Este socket se usara para el latido y el resto de mensajes
    central_socket = s
    avisar("")
    print("Autentificada: clave recibida")

    # En caso de que este averiada lo recordamos
    # Si la estacion ya estaba averiada, se le dice a la Central en un hilo aparte (no bloquea la autenticacion)
    if en_fuga:
        threading.Thread(target=fuga_inicial, daemon=True).start()

    return "Autentificada en la central: Se ha recibido la clave"


# Avisa de la averia al autenticarse
def fuga_inicial():
    # El candado evita que este mensaje se mezcle con otro que se este enviando
    with candado:
        hablar_central(f"FUGA#{WATERSTATION_ID}")


# Si la central contestada REVOCADA, se queda sin clave y sin servicio hasta nueva autentificacion
def hablar_central(texto):
    global clave, clave_buena

    # Todo va cifrado: 'C#' + el texto cifrado con la clave de la estacion
    send_message(central_socket, "C#" + crypto.cifrar(clave, texto))

    try:
        # La respuesta tambien viene cifrada: se quita el 'OK' del principio y se descifra
        respuesta = crypto.descifrar(
            clave, recv_message(central_socket)[2:]
        )  # Quita OK

    # Si no se entiende (clave distinta), la estacion NO se desconecta: avisa y sigue intentando
    except crypto.ErrorCifrado:
        avisar(ILEGIBLE)
        return None

    # Si se vuelve a entender, se quita el aviso
    if aviso == ILEGIBLE:
        avisar("")

    # Token caducado estando conectada (salvo si lo que se mandaba era una renovacion): se cierra y se vuelve a autenticar con otro token
    if respuesta == "KO#TOKEN_CADUCADO" and not texto.startswith("RENOVAR"):
        central_socket.close()
        print(
            "La Central dice que el token ha caducado y ha cortado: se pedira otro y se volvera a autentificar"
        )
        print(autentificar())

    # REVOCADA = se han restaurado las claves en la Central: hay que olvidar la clave y cerrar la conexion
    if respuesta == "REVOCADA":
        clave = None
        clave_buena = None
        central_socket.close()
        # Hasta que se pulse 'autenticar' no hay servicio
        print("CLAVE REVOCADA: estacion fuera de servicio. Usa la opcion 'autenticar'")

    return respuesta


# Manda un mensaje a la central y devuelve su respuesta. Lo usan el hilo del latido y los hilos de com_engine,
# asi un envio y su respuesta no se mezclan con los de otro hilo.
# Si falla se reconecta con la Central y vuelve a intentarlo.
def enviar_central(msg):
    # Todos los mensajes a la Central pasan por aqui y con el candado, para que cada envio y su respuesta no se crucen con los de otro hilo
    with candado:
        # Mientras haya clave se sigue intentando; si se pierde la clave (revocada) se sale y devuelve None
        while clave:
            try:
                return hablar_central(msg)

            except (Exception, ConnectionClosed) as e:
                if aviso != NO_REGISTRY:
                    avisar("Imposible conectar con WM_Central")
                    print(f"Imposible conectar con WM_Central: {e}")
                # Pausa antes de reintentar para no saturar
                time.sleep(REINTENTO)
                # Reconecta y autentica de nuevo; si sale bien, el while vuelve a enviar el mensaje
                print(autentificar())

        return None


# Avisaa la Central de que la estacion esta averiada, solo avisa una vez por averia.
def fuga(id_ws):

    global en_fuga

    # Si ya esta en fuga no se avisa otra vez: solo una vez por averia
    if en_fuga:
        return

    # Se marca la averia antes de enviar para que otro hilo no la envie dos veces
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
    # Solo se avisa si estaba en fuga
    if not en_fuga:
        return

    # Se marca como resuelta y se avisa a la Central
    en_fuga = False
    print(
        f"[{id_ws}] Averia resuelta"
    )  # Si el Engine falla o se desconecta se lo comunica a central
    enviar_central(f"RESUELTA#{id_ws}")


# Un hilo por cada Engine que este conectado. Cada segundo pregunta STATUS y actua segun que respuesta haya
def com_engine(conn, addr, id_ws):
    # engines cuenta cuantos Engines hay conectados (se enseña en el panel)
    global engines
    print(f"[NUEVA CONEXION ENGINE] {addr} connected.")
    engines += 1

    # Si el engine no conteta a tiempo, recv_message lanza la excepcion y se trata como si fuera una caida
    conn.settimeout(TIMEOUT_ENGINE)
    # enviada: marca para saber si la clave actual ya se la hemos pasado al Engine. object() es distinto de cualquier clave, asi que la primera vez siempre se manda
    enviada = object()
    # Controla el bucle: cuando falla algo pasa a False y el hilo acaba
    connected = True
    # Ultimo aviso que se le ha pasado al Engine
    aviso_enviado = ""

    while connected:
        try:
            # Si la clave ha cambiado (nueva, revocada o de prueba), se la pasamos al Engine; el 'continue' vuelve a empezar el bucle
            if clave != enviada:  # Clave nueva o que se ha revocado, hay que pasarla
                # Se guarda en una variable porque 'clave' puede cambiar mientras se envia
                actual = clave
                # Si no hay clave se manda 'CLAVE#' vacio, y el Engine entiende que no hay servicio
                send_message(conn, f"CLAVE#{actual or ''}")
                # El Engine confirma con una respuesta; sin ella se produciria timeout
                recv_message(conn)
                enviada = actual
                continue

            # Lo mismo con los avisos (Central o Registry caidos): el Engine tambien los ve
            if (
                aviso != aviso_enviado
            ):  # El problema con la Central/Registry tambien se ve en el engine
                actual = aviso
                send_message(conn, f"AVISO#{actual}")
                recv_message(conn)
                aviso_enviado = actual
                continue

            # Mensaje normal de cada vuelta: STATUS#<id>
            send_message(conn, f"STATUS#{id_ws}")
            # Se espera la respuesta (OK o KO) hasta TIMEOUT_ENGINE
            msg = recv_message(conn)

            # El Engine dice KO: fuga simuilada. Avisamos a la central.
            # Cualquier respuesta con KO es avería simulada
            if "KO" in msg:
                if not en_fuga:
                    print(f"[{id_ws}] Fuga o averia detectada")
                    fuga(id_ws)

            # OK: si estaba en fuga, se resuelve; si no estaba, 'resuelta' no hace nada
            # El engine dice OK si estaba averiada, ahora esta resuelta, si no se recibe respuesta desde el WM_WS_E
            elif msg == "OK":
                resuelta(id_ws)

            # Un STATUS por segundo
            time.sleep(1)

        # Timeout, Engine cerrado o error de red: se trata como averia
        except (Exception, ConnectionClosed) as e:
            # Engine caido, cerrado o sin contestar a tiempo se avisa y se corta
            print(
                f"Error al comunicar con Engine: {e}"
            )  # Si hay problemas salta la excepcion
            # Un Engine caido es una fuga (FUGA a la Central)
            fuga(id_ws)
            # Sale del while y el hilo acaba
            connected = False

    # Se descuenta el Engine y se cierra su socket
    engines -= 1
    conn.close()


# Al 80% de la vida del token se pedira otro al registry y se manda a la central
def renovar_token(id_ws):
    global ultimo_intento

    # No renueva si esta la prueba de no renovar, si aun no toca (80 %) o si ha habido un intento hace menos de 5 s
    if no_renovar or time.time() < renovar_desde or time.time() - ultimo_intento < 5:
        return
    # Se apunta el intento para no insistir si falla
    ultimo_intento = time.time()

    # Pide token al Registry; si no hay Registry no se hace mas (el token actual sigue valiendo hasta que caduque)
    if not pedir_token():
        return

    # RENOVAR#<id>#<token> cifrado por la misma conexion: no hace falta reconectar
    respuesta = enviar_central(f"RENOVAR#{id_ws}#{token}")
    print(
        "Token renovado en la Central"
        if respuesta == "OK"
        else f"La central no acepta el token nuevo ({respuesta})"
    )


def dejar_caducar_prueba():
    # Solo para la prueba T10: se deja de renovar y el token caducara
    global no_renovar
    no_renovar = True

    return f"PRUEBA: el token ya no se renueva. Caduca en {max(0, int(token_hasta - time.time()))} s y la Central cortara; El monitor se reconectara solo"


def cambiar_clave_prueba():
    global clave, clave_buena
    # El candado: nadie puede enviar con la clave mientras se cambia
    with candado:
        if not clave:
            return "Sin clave: primero hay que autenticarse"

        if clave_buena:
            return "La clave ha cambiado"

        # Guarda la clave buena y pone una clave nueva cualquiera: la Central no podra descifrar nada
        clave_buena, clave = clave, crypto.nueva_clave()
    return "PRUEBA: clave cambiada en la estacion. La central no va a entender sus mensajes"


def volver_clave_buena():
    global clave, clave_buena
    # El candado: nadie puede enviar con la clave mientras se cambia
    with candado:
        if not clave_buena:
            return "La clave no estaba cambiada"

        # Intercambia las claves: la buena vuelve a ser la activa
        clave, clave_buena = clave_buena, None
        return "Ha vuelto la clave buena, la comunacion se recuperara sola"


# El hilo del latido, basicamente, cada segundos manda ping a la central
def latido(id_ws):
    while True:
        # Cada LATIDO segundos
        time.sleep(LATIDO)
        # Solo si hay clave (si esta revocada o sin autenticar no se envia nada)
        if clave:
            # Antes del ping se comprueba si toca renovar el token
            renovar_token(id_ws)
            # PING#<id> es el latido: la Central comprueba asi que la estacion sigue viva
            enviar_central(f"PING#{id_ws}")


# Menu
def menu():
    # Cada opcion del menu llama a una funcion sin argumentos; la 5 pide un dato y por eso va aparte
    op_menu = {
        "1": alta,
        "2": baja,
        "3": pulsar_autentificar,
        "4": estado_monitor,
        "6": cambiar_clave_prueba,
        "7": volver_clave_buena,
        "8": dejar_caducar_prueba,
    }

    # Bucle del menu por consola
    while True:
        print(
            "\n 1) alta en Registry 2) baja 3) autenticar en la Central 4) estado 5) cambiar ubicacion"
            "\n 6) PRUEBA: cambiar la clave solo aqui 7) volver a la clave buena 8) PRUEBA: dejar caducar el token"
        )

        try:
            # strip quita espacios y el salto de linea
            opcion = input("WS_M> ").strip()

        # EOFError: no hay consola (contenedor sin stdin); el hilo acaba y el programa sigue con el resto de hilos
        except EOFError:
            return

        if opcion in op_menu:
            # Ejecuta la funcion elegida y enseña lo que devuelve
            print(op_menu[opcion]())

        elif opcion == "5":
            print(cambiar_ubicacion(input("Nueva ubicacion: ")))


# Servidor que espera a los engines, cada conexion nueva se atiende en su propio hilo.
# daemon= True, si se cierra el monitor, estos hilos no lo mantienen vivo
def start(server_socket, id, addr_escuchar):
    # listen() sin argumento: usa el valor por defecto de conexiones en cola
    server_socket.listen()
    print(f"[LISTENING] Servidor a la escucha en {addr_escuchar}")

    while True:
        # accept() bloquea hasta que un Engine se conecta
        conn, addr = server_socket.accept()
        # Un hilo por Engine; daemon=True para que no impida cerrar el programa
        thread = threading.Thread(target=com_engine, args=(conn, addr, id), daemon=True)
        thread.start()

        # Se resta 1 por el hilo principal
        CONEX_ACTIVAS = threading.active_count() - 1
        print(f"[CONEXIONES ACTIVAS] {CONEX_ACTIVAS}")


def estado_monitor():
    # Diccionario que enseñan el panel web y la opcion 4 del menu
    return {
        "estacion": WATERSTATION_ID,
        "ubicacion": UBICACION,
        "registrada (credencial)": "si" if credencial else "no",
        # Si hay token y no ha caducado enseña los segundos que le quedan
        "token": f"válido aún {int(token_hasta - time.time())} s"
        if token and time.time() < token_hasta
        else "caducado o sin token",
        "renovación del token": "PRUEBA: no se renueva"
        if no_renovar
        else "automática (al 80% de su vida)",
        # Si la clave de prueba esta activa se marca como CAMBIADA
        "autentificada (clave)": ("CAMBIADA (prueba)" if clave_buena else "si")
        if clave
        else "no",
        "engine": "conectado" if engines else "sin engine",
        "averia": "si" if en_fuga else "no",
        "aviso": aviso or "ninguno",
    }


def pulsar_autentificar():
    # Vuelve a leer la credencial del fichero (por si el alta se hizo antes)
    cargar_cred()
    return autentificar()


######################### MAIN ##########################


# Se necesitan 5 argumentos, o 6 si se pasa la URL del Registry
if len(sys.argv) in (6, 7):
    PUERTO_ESCOLTA = int(sys.argv[1])  # Puerto donde se escucha al engine
    IP_CENTRALITA = sys.argv[2]
    PUERTO_CENTRALITA = int(sys.argv[3])
    WATERSTATION_ID = sys.argv[4]
    UBICACION = sys.argv[5]
    # URL del Registry: argumento 6 o localhost; sin la barra final para poder concatenar rutas
    URL_REGISTRY = (
        sys.argv[6] if len(sys.argv) == 7 else "https://localhost:5000"
    ).rstrip("/")
    ADDR_CENTARLITA = (IP_CENTRALITA, PUERTO_CENTRALITA)
    # Contexto TLS de cliente: solo confia en el certificado fijado (cert.pem)
    CTX = tls.contexto_cliente(CERT)

    # Si hay WM_PANEL (puerto) se arranca el panel web con botones; con WM_AUTO se hacen los pasos solos
    if os.environ.get("WM_PANEL"):
        # El panel enseña estado_monitor() y cada Accion llama a una de las funciones de arriba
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

    # Carga la credencial guardada de otras veces
    cargar_cred()

    # Modo automatico (WM_AUTO=1, lo usa WM_Lab): sin credencial se da de alta solo
    if not credencial and os.environ.get("WM_AUTO") == "1":
        print(alta())

    # Con credencial se autentica ya; si no, espera a que el usuario lo haga
    if credencial:
        print(autentificar())

    else:
        print("Sin credencial: usa 'alta' y luego 'autenticar'")

    # Arraca el latido en segundo plano
    # Hilo del latido y del menu en segundo plano; el hilo principal queda atendiendo a los Engines
    threading.Thread(target=latido, args=(WATERSTATION_ID,), daemon=True).start()
    threading.Thread(target=menu, daemon=True).start()  # Hilo del menu de usuario

    # Abrir el servidor para el engine, SO_REUSADOR permite relanzar el monitor enseguida
    # Socket TCP para que se conecte el Engine
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # Permite relanzar el monitor sin esperar a que el puerto quede libre
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    ADDR_ESCOLTA = ("0.0.0.0", PUERTO_ESCOLTA)
    # Escucha en todas las interfaces (0.0.0.0), necesario si el Engine esta en otro contenedor
    server_socket.bind(ADDR_ESCOLTA)

    print(f"Iniciando Monitor {WATERSTATION_ID}")
    # start() no vuelve: acepta Engines para siempre
    start(server_socket, WATERSTATION_ID, ADDR_ESCOLTA)

else:
    print(
        "Uso: python WM_WS_M.py <puerto_escolta> <ip_central> <puerto_central> <id_estacion> <ubicacion> [url_registry]"
    )
