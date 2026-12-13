# ============================================================================
# WM_FO.py  -  FIELD OPERATOR (operario de campo)
#
# El operario pide riegos a la Central y ve cómo van. Todo por Kafka:
#   - Manda peticiones (SOLICITAR / PARAR) al topic de peticiones.
#   - Recibe las respuestas de la Central en su topic personal (respuestas del operador).
#   - Recibe la lista de estaciones y sus estados en el topic de estados.
#
# Se puede manejar de dos formas: con un fichero de servicios (uno detrás de otro)
# y/o con el menú de órdenes por teclado (pedir / parar / ver / salir).
#
# Uso: python WM_FO.py <ip_kafka> <puerto_kafka> <id_operador> [fichero]
# ============================================================================


# Librerias

import os
import socket
import sys
import threading
import time

# Para importar la carpeta /common
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common import kafka_utils as k
from common import panel_mini  # Añadimos el panel

# Si pasan mas de estos segundos sin recibir la lista de estaciones de la Central,
# Se considera que la Central esta caida
TIEMPO_CENTRAL = float(os.environ.get("WM_TIEMPO_CENTRAL", 5))

# Se comparten los estados entre hilos

riego_activo = False  # True es igual a que hay un riego pedido que aun no ha terminado
estaciones = []  # Ultima lista de estaciones recibida de la central
central_caida = False  # True -> la central no responde
mis_riegos = {}  # Ultima frase recibbida de la central
ultimo_regando = {}
productor = None  # productor de kafka


def describir(res):
    # 'estado' dice en que punto va el riego; la Central lo manda en cada respuesta
    estado = res.get("estado")
    # Si el mensaje no trae estacion se pone '?'
    st = res.get("id_ws", "?")

    # Un if por estado, de principio a fin del riego: RECIBIDA, AUTORIZADO, INICIADO, REGANDO, FINALIZADO
    if estado == "RECIBIDA":
        return f"{st}: la central ha recibido la peticion"

    if estado == "AUTORIZADO":
        return f"{st}: la central ha autorizado el riego"

    # DENEGADO trae el motivo (estacion averiada, sin clave, clima adverso...)
    if estado == "DENEGADO":
        return f"{st}: la central ha denegado el riego ({res.get('motivo')})"

    if estado == "INICIADO":
        return f"{st}: la central ha iniciado el riego"

    if estado == "REGANDO":
        return f"{st}: regando a {res.get('caudal')} L/min, llevamos {res.get('volumen')} L"

    # INTERRUMPIDO: la Central corta un riego en curso (token caducado, clave...) y dice cuantos litros llevaba
    if estado == "INTERRUMPIDO":
        return f"{st}: riego interrumpido por la central ({res.get('motivo')}), llevaba {res.get('volumen')} L"

    if estado == "FINALIZADO":
        return f"{st}: riego finalizado ({res.get('motivo')}). {res.get('volumen_total')} L en {res.get('duracion_s')} s"

    # Cualquier otro mensaje se enseña tal cual
    return f"Mensaje de la central: {res}"


# Hilo que escucha las respuestas de la Central a este operador
# El grupo de consumidores es fijo (fo-<id>) y con solo_nuevos=False: si el
# operador se cae y se relanza, recibe tambien las respuestas que llegaron mientras estabacaido
def consumidor(id_operador):
    global riego_activo

    # El consumidor lee de las respuestas de este operador
    consumidor = k.crear_consumidor(
        # solo_nuevos=False: al relanzar el FO recibe tambien lo que llego mientras estaba caido
        KAFKA,
        f"fo-{id_operador}",
        [k.t_respuestas(id_operador)],
        solo_nuevos=False,
    )

    print(f"[{id_operador}] Escuchando a la central")

    while True:
        # leer espera un poco y devuelve None si no hay nada nuevo
        topic, res = k.leer(consumidor)

        # Nada nuevo, se sigue esperando
        if res is None:
            continue

        # Cada respuesta es de una estacion; se guarda la ultima frase de cada una para el panel
        st = res.get("id_ws", "?")
        frase = describir(res)
        mis_riegos[st] = frase

        # El riego ha terminado, ya se porque termino bien, por fuga o porque se ha denegado, y se libera al operador
        # Los REGANDO llegan cada segundo: solo se imprime uno cada 5 s para no llenar la pantalla; el resto de estados se imprimen siempre
        if (
            res.get("estado") != "REGANDO"
            or time.time() - ultimo_regando.get(st, 0) >= 5
        ):
            print(f"[{id_operador}] {frase}")

            # Se apunta cuando se imprimio el ultimo REGANDO de esa estacion
            if res.get("estado") == "REGANDO":
                ultimo_regando[st] = time.time()

        # Con estos estados el riego ha terminado: el operario queda libre (lo necesita el fichero de servicios)
        if res.get("estado") in ["FINALIZADO", "ERROR_FUGA", "DENEGADO"]:
            riego_activo = False


# Hilo que escucha la lista de estaciones que publica la central cada cierto tiempo
# Sirve para tener la lista actualizada ("ver") y detectar si la central se cae (Se pasa de TIEMPO_CENTRAL y no se recibe nada)
def escuchar_estados():
    global estaciones, central_caida
    # Grupo fijo 'fo-estados': lee la lista de estaciones que publica la Central cada pocos segundos
    consumidor = k.crear_consumidor(KAFKA, "fo-estados", [k.T_ESTADOS])
    # Momento del ultimo mensaje de la Central
    ultimo = time.time()  # Momento del ultimo mensaje recibido de la central

    while True:
        # leer devuelve (topic, mensaje) o (topic, None) si no llego nada
        topic, datos = k.leer(consumidor)
        if datos is not None:
            # Se guarda la lista nueva (id, ubicacion, estado...) para 'ver' y para el desplegable del panel
            estaciones = datos["estaciones"]
            ultimo = time.time()

            # Si estaba caida y vuelve a llegar info, la Central ha vuelto
            # Si estaba marcada como caida y llegan datos otra vez, vuelve
            if central_caida:
                central_caida = False
                print("WM_Central vuelve a estar disponible")

        # No llega nada y se pasa del tiempo permitda, central caida
        # Si no llega nada durante TIEMPO_CENTRAL segundos, se marca como caida (solo la primera vez)
        elif not central_caida and (time.time() - ultimo) > TIEMPO_CENTRAL:
            central_caida = True
            print("Imposible conectar con WM_Central")


# La audotoria pide la IP del operario, como por Kafka la Central no la ve, asi que la manda el propio FO
def ip_local():
    # Si se define WM_IP se usa esa (por ejemplo en Docker, donde la IP del contenedor no es la util)
    if os.environ.get("WM_IP"):
        return os.environ["WM_IP"]

    # Socket UDP: connect() no envia nada, solo hace que el sistema elija la interfaz de salida
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    try:
        # 8.8.8.8 es solo un destino de referencia; no se manda ningun paquete
        s.connect(("8.8.8.8", 80))
        # La IP local que ha elegido el sistema para salir a Internet
        return s.getsockname()[0]

    except OSError:
        return "127.0.0.1"  # Sin red, pongo la local en vez de que falle

    # Se cierra el socket aunque falle
    finally:
        s.close()


# Se calcula una vez al arrancar el FO
IP_LOCAL = ip_local()


# Manda una peticion de riego a la central. Si hay segundos =0 significa que no habra limite
# Devuelve false si no se pudo pedir (Se ha caido la central) para que quien la llame lo sepa
# Marca riego_activo a true, hasta que la central conteste con el final, y el operador se considerara ocupado
def pedir_riego(id_operador, id_ws, segundos, caudal=0, litros=0):
    global riego_activo

    # Con la Central caida no se manda nada: la peticion se perderia sin que el operario lo supiera
    if central_caida:
        print("Imposible conectar con WM_Central: no se pueden pedir riegos")
        return False

    # El mensaje que se publica en Kafka
    peticion = {
        "id_operador": id_operador,
        "id_ws": id_ws,
        "duracion_s": segundos,
        "accion": "SOLICITAR",
        "caudal": caudal,
        # 'litros' se sigue mandando en el protocolo aunque el FO ya no lo pide (0 = sin limite), para no tocar la Central
        "litros": litros,
        # La IP del operario, para la auditoria de la Central
        "ip": IP_LOCAL,
    }
    print(f"[{id_operador}] Solicitando riego: {peticion}")
    # Se publica en el topic de peticiones, que lee la Central
    k.enviar(productor, k.T_PETICIONES, peticion)
    # El operario queda ocupado hasta que llegue el final del riego
    riego_activo = True
    return True


# Muestra la lista de estaciones y marca las disponibles, si la central esta caida, no se muestra nada, ya que la informacion seria antigua
def ver_estaciones():
    # Con la Central caida no se enseña nada: la lista seria antigua
    if central_caida:
        print("Imposible conectar con WM_Central")
        return

    for s in estaciones:
        # Se marcan las estaciones DISPONIBLES
        marca = " <- disponible" if s["estado"] == "DISPONIBLE" else ""
        # Columnas alineadas con <6, <16 y <18 caracteres
        print(f" {s['id']:<6}{s['ubicacion']:<16}{s['estado']:<18}{marca}")


# Lee el fichero de servicios (formato: "ST1,5" = estación y segundos, una por línea)
# y los hace de uno en uno: pide el riego, espera a que termine y pasa al siguiente.
# Se ignoran las líneas vacías y las que empiezan por # (comentarios).
def procesar_fichero(id_operador, fichero):
    global riego_activo

    try:
        # Se leen todas las lineas de golpe
        with open(fichero, "r") as f:
            lineas = f.readlines()

        for linea in lineas:
            # strip quita espacios y saltos de linea
            linea = linea.strip()

            # Linea vacia: se salta
            if not linea:
                continue

            # Comentario (#): se salta
            if not linea or linea.startswith("#"):
                continue

            # 'ST1,30' o 'ST1,30,10': estacion, segundos y caudal opcional
            partes = linea.split(",")
            if len(partes) in (2, 3):
                # Si no hay tercer valor, caudal 0 = el de la estacion
                caudal = float(partes[2].strip()) if len(partes) == 3 else 0

                # Si no se pudo pedir (Central caida) se deja de procesar el fichero
                if not pedir_riego(
                    id_operador, partes[0].strip(), int(partes[1].strip()), caudal
                ):
                    break

                # Esperar a que la Central avise del final (riego_activa a false) o a que se caiga la central (para que no se quede esperando)
                # Espera a que termine el riego o a que se caiga la Central
                while riego_activo and not central_caida:
                    time.sleep(0.5)

                print(f"[{id_operador}] Servicio terminado.")
                # Pausa de 4 s entre servicios
                time.sleep(4)  # Segundos de seguridad
        print(f"[{id_operador}] Todas las peticiones han sido procesadas")

    # El fichero no existe: se avisa y se sigue con el menu
    except FileNotFoundError:
        print(f"No hay fichero {fichero}")

    # Cualquier otro error (por ejemplo un numero mal escrito en el fichero)
    except Exception as e:
        print(f"Error en la petición: {e}")


# Menu
# pedir <estacion> [segundos] -> pide un riego, si no hay segundos, no hay limite
# para <estacion> -> pide a la central que pare el riego
# ver -> muestra las estaciones
# salir -> termina el operario
def menu(id_operador):
    print(
        "Ordenes: pedir <estacion> [segundos] [caudal] | parar <estacion> | ver | salir"
    )

    while True:
        try:
            # Lee una linea del teclado y la parte en palabras
            partes = input("FO> ").split()

        # Sin teclado (contenedor): si hay panel web se queda dormido para no cerrar el proceso; si no, sale
        except EOFError:
            if os.environ.get("WM_PANEL"):
                while True:
                    time.sleep(3600)
            break

        # Linea vacia: se vuelve a pedir
        if not partes:
            continue

        # La primera palabra es la orden
        orden = partes[0].lower()

        # pedir <estacion> [segundos] [caudal]
        if orden == "pedir" and len(partes) >= 2:
            try:
                # Si faltan segundos o caudal se quedan en 0 (sin limite / el de la estacion)
                segundos = int(partes[2]) if len(partes) > 2 else 0
                caudal = float(partes[3]) if len(partes) > 3 else 0

            # Si no son numeros se enseña el uso
            except ValueError:
                print("Uso: pedir <estacion> [segundos] [caudal L/min]")
                continue
            pedir_riego(id_operador, partes[1], segundos, caudal)

        # parar <estacion>
        elif orden == "parar" and len(partes) == 2:
            # La parada tambien va a la Central, quer es la que ordena a la estacion
            # PARAR se publica en el mismo topic de peticiones
            k.enviar(
                productor,
                k.T_PETICIONES,
                {
                    "accion": "PARAR",
                    "id_operador": id_operador,
                    "id_ws": partes[1],
                    "ip": IP_LOCAL,
                },
            )
            # Solo se avisa de que se ha pedido: el resultado llega despues por el topic de respuestas
            print(f"[{id_operador}] Pidiendo parar el riego de {partes[1]}")

        # ver: lista de estaciones
        elif orden == "ver":
            ver_estaciones()

        # salir: se acaba el menu y el programa
        elif orden == "salir":
            break

        # Cualquier otra cosa: se enseña la ayuda
        else:
            print(
                "Ordenes: pedir <estacion> [segundos] [caudal] | parar <estacion> | ver | salir"
            )


# Funciones del panel


# Las estaciones que conoce el FO
def ids_estaciones():
    # Lista de ids para el desplegable del panel; si aun no hay estaciones, '(ninguna)'
    return [s["id"] for s in estaciones] or ["(ninguna)"]


def boton_pedir(d):

    # Solo se puede pedir una estacion que este en la lista actual
    if d.get("estacion") not in [s["id"] for s in estaciones]:
        return "La estacion no esta en la lista"

    # pedir_riego devuelve False si la Central esta caida
    if not pedir_riego(
        ID_OPERADOR,
        d["estacion"],
        # 'or 0' evita que un campo vacio rompa el int/float
        int(d.get("segundos", 0) or 0),
        float(d.get("caudal", 0) or 0),
    ):
        return "Imposible conectar con WM_Central"

    return f"Peticion enviada para {d['estacion']}"


def boton_parar(d):
    # El mismo mensaje PARAR que el del menu de consola
    k.enviar(
        productor,
        k.T_PETICIONES,
        {
            "accion": "PARAR",
            "id_operador": ID_OPERADOR,
            "id_ws": d["estacion"],
            "ip": IP_LOCAL,
        },
    )
    return f"Pedido parar {d['estacion']}"


def estado_fo():
    return {
        "operario": ID_OPERADOR,
        "central": "CAIDA" if central_caida else "conectada",
        # Los riegos que lleva este operador, uno por estacion, con el ultimo aviso
        "mis riegos": [
            {"estacion": st, "ultimo aviso": txt}
            # list() para copiar el diccionario mientras otro hilo lo modifica
            for st, txt in list(mis_riegos.items())
        ]
        or "ninguno todavia",
        "estaciones": estaciones,
    }


######################### MAIN ##########################
# Se necesitan 3 argumentos, o 4 si se pasa un fichero de servicios
if len(sys.argv) in (4, 5):
    IP_KAFKA = sys.argv[1]
    PUERTO_KAFKA = int(sys.argv[2])
    ID_OPERADOR = sys.argv[3]
    KAFKA = f"{IP_KAFKA}:{PUERTO_KAFKA}"

    # Se aseguran los topics que necesita el operario y se crea el productor
    # Se crean los topics si no existen, para no fallar si el FO arranca antes que la Central
    k.crear_topics(KAFKA, [k.t_respuestas(ID_OPERADOR), k.T_ESTADOS, k.T_PETICIONES])
    # Productor de Kafka para enviar peticiones
    productor = k.crear_productor(KAFKA)

    # Dos hilos en segundo plano (daemon) y respuestas de la central y lista de estaciones
    # Hilo de respuestas y hilo de la lista de estaciones, ambos en segundo plano
    threading.Thread(target=consumidor, args=(ID_OPERADOR,), daemon=True).start()
    threading.Thread(target=escuchar_estados, daemon=True).start()
    time.sleep(
        1
    )  # margen para que los consumidores arranquen antes de pedir cualquier cosa

    # Con WM_PANEL se arranca el panel web del operario
    if os.environ.get("WM_PANEL"):
        panel_mini.arrancar(
            os.environ["WM_PANEL"],
            f"Operario {ID_OPERADOR}",
            estado_fo,
            [
                panel_mini.Accion(
                    "pedir",
                    "Pedir riego",
                    boton_pedir,
                    [
                        # El desplegable de estaciones se rellena con ids_estaciones, que se vuelve a llamar con cada refresco
                        ("estacion", "Estacion", ids_estaciones),
                        ("segundos", "Segundos(0 -> Sin limite)", "30"),
                        ("caudal", "Caudal L/min (Vacio-> El de la estacion)", ""),
                    ],
                ),
                panel_mini.Accion(
                    "parar",
                    "Parar mi riego",
                    boton_parar,
                    [("estacion", "Estacion", ids_estaciones)],
                    peligro=True,
                ),
            ],
        )

    # Si se paso fichero, se procesa primero y despues queda el menu
    # Con fichero: se procesa entero antes de abrir el menu
    if len(sys.argv) == 5:
        procesar_fichero(ID_OPERADOR, sys.argv[4])
    menu(ID_OPERADOR)

else:
    print("Uso: python WM_FO.py <ip_kafka> <puerto_kafka> <id_operador> [fichero]")
