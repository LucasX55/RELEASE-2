# ============================================================================
# WM_WS_E.py  -  ENGINE de una estación de riego (WaterStation Engine)
#
# Simula la parte "física" de la estación: la válvula, el caudal y las fugas.
#   - Con el MONITOR habla por sockets: el Monitor pregunta STATUS cada segundo
#     y el Engine contesta OK o KO (fuga).
#   - Con la CENTRAL habla por Kafka:
#       * recibe órdenes (INICIAR / DETENER / DENEGADO) en el topic de órdenes de su estación
#       * manda eventos y telemetría (ARRANQUE, INICIADO, TELEMETRIA, FINALIZADO)
#       * si se pide un riego a mano con la tecla R, manda la petición al topic de peticiones
#
# Uso: python WM_WS_E.py <ip_kafka> <puerto_kafka> <ip_monitor> <puerto_monitor> <id_estacion> [caudal_l_min]
# ============================================================================

# Librerias
import os
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common import crypto, panel_mini
from common import kafka_utils as k
from common.protocol import ConnectionClosed, recv_message, send_message

# Si el monitor tarda mas de esto en manda status, se tiene en cuenta que se ha caido
TIMEOUT_MONITOR = float(os.environ.get("WM_TIMEOUT_MONITOR", 5))

# Segundos antes de volver a intentar conectar con el monitor
REINTENTO = float(os.environ.get("WM_REINTENTO", 3))

# Se comparten los estados entre los hilos
estado_actual = "OK"  # OK o KO. Es lo que contesta al status
regando = False  # Si esta a True, la valvula esta abierta
volumen_acumulado = 0.0  # litros regados en el riego actual
duracion_riego = 0  # segundos que dura el riego (Si esta a 0 es que no hay limite)
inicio_riego = 0.0  # momento en el que se abre la valvula
caudal_riego = 0.0
litros_riego = 0.0
monitor_ok = False  # True mientras conteste el monitor
clave = None  # clave que le pasa al monitor
parada_clima = None  # helada/lluvia mientras haya alerta de clima
arranque_pendiente = True  # primer evento al tener clave es el arranque
aviso = ""  # problema que nos cuenta el monitor
productor_kafka = None  # Productor de kafka


# Manda un evento a la central por el topic de telemetria
def evento(datos):

    # Sin clave no se puede cifrar, asi que no se manda nada a Kafka
    if not clave:
        print(f"Sin clave: no se puede avisar a la central ({datos.get('tipo')})")
        return

    # El id va dentro del mensaje: la Central lo usa para saber que estacion lo manda
    datos["id_ws"] = ST_ID  # Se agrega el id de la estacion
    # sellar cifra los datos con la clave y los mete en el sobre {id_ws, datos}; se publica en el topic de telemetria
    k.enviar(productor_kafka, k.T_TELEMETRIA, crypto.sellar(ST_ID, clave, datos))


# Cierra la valvula y avisa a la central con un FINALIZADO, si ya estaba cerrada, no hace nada, asi no se mandan duplicados.
# Motivos posibles: Fuga, Monitor que se ha caido , tiempo, parado en estacion y orden central
def cerrar_valvula(motivo):
    global regando
    # Si ya estaba cerrada no se hace nada: asi no se manda un FINALIZADO duplicado
    if not regando:
        return
    # Primero se marca como cerrada para que ningun otro hilo la cierre a la vez
    regando = False
    # Duracion real del riego, con un decimal
    duracion = round(time.time() - inicio_riego, 1)
    print(
        f"Valvula cerrada ({motivo}). {round(volumen_acumulado, 2)} L en {duracion} s"
    )
    # Avisa a la Central del final, con el motivo, los litros y los segundos
    evento(
        {
            "tipo": "FINALIZADO",
            "motivo": motivo,
            "volumen": round(volumen_acumulado, 2),
            "duracion_s": duracion,
        }
    )


def alternar_fuga():
    global estado_actual

    # Si estaba bien pasa a averiada: el Monitor lo vera en el siguiente STATUS y contestara KO
    if estado_actual == "OK":
        estado_actual = "KO"

        print("Se ha producido una fuga, se enviara el mensaje al monitor")
        # Una fuga corta el riego en curso
        cerrar_valvula("FUGA")
        return "Fuga simulada: la estacion pasara a rojo"

    # Si estaba averiada, se arregla: el siguiente STATUS contestara OK
    estado_actual = "OK"
    print("Fuga resuelta")
    return "Fuga resuelta"


def pedir_manual(segundos=0, caudal=0):
    # No se puede regar si hay averia o si el Monitor no contesta
    if estado_actual == "KO" or not monitor_ok:
        print("Estacion Averiada: no se puede regar")
        return "Estacion averiada o sin monitor, no se puede regar"

    # Sin clave no se puede cifrar el mensaje a la Central
    if not clave:
        return "Sin clave: la estacion esta fuera de servicio"

    # El riego manual no abre la valvula: pide permiso a la Central por Kafka, y ella decide (puede denegarlo)
    evento({"tipo": "PETICION_MANUAL", "duracion_s": segundos, "caudal": caudal})
    print("Peticion de riego enviada a la central")
    return "Peticion enviada a la Central"


def parar_en_estacion():
    # Solo se puede parar un riego que este en marcha
    if not regando:
        return "No esta regando"

    # El motivo PARADO_EN_ESTACION llega a la Central en el FINALIZADO
    cerrar_valvula("PARADO_EN_ESTACION")
    return "Se ha parado el riego"


# Hilo del teclado, para simular cosas en la estacion
def escuchar_teclado():

    # print sin variables: el f-string sobra, pero no cambia nada
    print("Pon F y pulsa ENTER para simular una fuga (otra vez F para arreglarla)")
    print(
        "R [segundos] [caudal] + ENTER: pedir un riego (sin segundos= sin limite) | P + ENTER: parar el riego"
    )

    while True:
        # Bucle del teclado: espera una linea, la pasa a mayusculas y quita espacios
        try:
            tecla = input().strip().upper()

        except EOFError:
            # Sin teclado (contenedor sin stdin) el hilo termina sin molestar
            # No hay teclado, el hilo termina sin molestar
            return

        # F alterna la fuga simulada
        if tecla == "F":
            alternar_fuga()

        elif tecla.startswith("R"):
            # 'R 30 10' -> ['R','30','10']
            partes = tecla.split()

            try:
                # Segundos y caudal son opcionales: si faltan se queda en 0 (sin limite / caudal de la estacion)
                segundos = int(partes[1]) if len(partes) > 1 else 0
                caudal = float(partes[2]) if len(partes) > 2 else 0

            # Si no son numeros se avisa y se vuelve a pedir otra tecla
            except ValueError:
                print("Uso: R [segundos] [caudal L/min]")
                continue

            pedir_manual(segundos, caudal)

        # P para el riego en curso
        elif tecla == "P":
            print(parar_en_estacion())


def estado_engine():
    # Diccionario con el estado actual: lo usa el panel web
    return {
        "estacion": ST_ID,
        "averia": "SI (KO)" if estado_actual == "KO" else "no",
        "clave": "si" if clave else "no",
        "aviso": aviso or "ninguno",
        "clima": parada_clima or "favorable",
        "monitor conectado": "si" if monitor_ok else "no",
        "regando": "si" if regando else "no",
        # Si esta regando se enseña el caudal del riego; si no, el caudal de la estacion
        "caudal L/min": caudal_riego if regando else CAUDAL,
        "litros": round(volumen_acumulado, 2),
    }


def boton_fuga(d):
    return alternar_fuga()


def boton_manual(d):
    # Del panel llegan textos (o vacios): 'or 0' evita que un campo vacio rompa el int/float
    return pedir_manual(int(d.get("segundos") or 0), float(d.get("caudal") or 0))


def boton_parar(d):
    return parar_en_estacion()


def cambiar_clave(nueva):
    global clave, arranque_pendiente

    # Si se queda sin clave durante un riego, se cierra antes de perderla: sin clave no se podria avisar a la Central
    if nueva is None and regando:
        cerrar_valvula("CLAVE REVOCADA")  # Sin clave no se podria avisar de nada

    # None = clave revocada; con None el engine queda fuera de servicio
    clave = nueva

    # El mensaje de arranque solo se manda la primera vez que se tiene clave
    if (
        clave and arranque_pendiente
    ):  # La primera vez que hay clave se va a mandar arranque
        arranque_pendiente = False

        evento({"tipo": "ARRANQUE"})

    print(
        "Clave recibida del monitor"
        if nueva
        else "Sin clave: estacion fuera de servicio"
    )


def cambiar_aviso(texto):
    global aviso
    # Solo se hace algo cuando el aviso cambia
    if texto == aviso:
        return

    # Se guarda el aviso y se imprime; texto vacio = comunicacion correcta
    aviso = texto
    print(texto or "Comunicacion con WM_Central correcta")

    # 'no comprensibles' viene del Monitor cuando la Central no entiende sus mensajes: se corta el riego por seguridad
    if "no comprensibles" in texto and regando:
        cerrar_valvula("CLAVE_ERRONEA")


# Conversacion con el monitor, el monitor cada segundo manda STATUS#id y el engina contestara con KO o OK
# SI el monitor no escribe en TIMEOUT_MONITOR segundos o se cierra la conexion, la estacion se considera averiada, se cierra la valvula y se sale del bucle
def escuchar_monitor(cliente_socket):
    global estado_actual, monitor_ok
    # Mientras sea True se sigue hablando con el Monitor
    connected = True
    # Si el Monitor no escribe en TIMEOUT_MONITOR segundos, recv_message lanza excepcion y se considera caido
    cliente_socket.settimeout(TIMEOUT_MONITOR)

    while connected:
        try:
            # Espera un mensaje del Monitor; todos los mensajes terminan en una respuesta
            msg = recv_message(cliente_socket)

            # El Monitor pasa la clave (o vacia si se ha revocado); [6:] quita 'CLAVE#'
            if msg.startswith("CLAVE#"):
                # msg[6:] or None: una cadena vacia se convierte en None, o sea 'sin clave'
                cambiar_clave(msg[6:] or None)
                send_message(cliente_socket, "OK")

            # Aviso con el problema que tiene el Monitor con la Central o el Registry
            elif msg.startswith("AVISO#"):
                cambiar_aviso(msg[6:])
                send_message(cliente_socket, "OK")

            # STATUS = latido del Monitor: se marca que el monitor esta vivo y se contesta OK o KO
            elif "STATUS" in msg:
                monitor_ok = True
                send_message(cliente_socket, estado_actual)

        # Timeout, conexion cerrada u otro error: el monitor se da por caido
        except (Exception, ConnectionClosed):
            print("Error al recibir mensaje del monitor. Estacion AVERIADA")
            monitor_ok = False
            # Con el Monitor caido se cierra la valvula (no se podria controlar el riego)
            cerrar_valvula("MONITOR_CAIDO")
            # Se sale del bucle y el hilo principal volvera a conectar
            connected = False


# Hilo que simula el agua, cada segundo, si hay riego y no hay fuga,
# si pasa la duracion pedida, se cierra la valvula
# si no, suma el volumen de ese segundo
# y manda una TELEMETRIA con el caudal y los litros acumulados
def productor(st_id):
    global volumen_acumulado
    # Cada segundo: simula el agua
    while True:
        # Solo avanza el riego si la valvula esta abierta y no hay fuga
        if regando and estado_actual == "OK":
            # Si se ha cumplido la duracion pedida, se cierra (0 = sin limite)
            if duracion_riego > 0 and (time.time() - inicio_riego) >= duracion_riego:
                cerrar_valvula("TIEMPO")

            # Cierre por litros: el FO ya no lo pide, pero la Central y el Engine lo conservan
            elif litros_riego > 0 and volumen_acumulado >= litros_riego:
                cerrar_valvula("LITROS")

            else:
                # Cada segundo suma caudal/60 litros (L/min -> L/s)
                volumen_acumulado += caudal_riego / 60
                # Y manda la telemetria con el caudal y los litros acumulados, cifrada
                evento(
                    {
                        "tipo": "TELEMETRIA",
                        "caudal": caudal_riego,
                        "volumen": round(volumen_acumulado, 2),
                    }
                )
        # Siempre un segundo entre vueltas, haya riego o no
        time.sleep(1)


# Hilo que escucha las ordenes de la central en el topic de ordenes de esta estacion
# El grupo de consumidores es fijo, asi que cuando se relanza el engine, no se repiten ordenes antiguas que se hayan leido
def consumidor(st_id):
    # Las variables que se modifican desde este hilo tienen que declararse global
    global \
        regando, \
        volumen_acumulado, \
        duracion_riego, \
        inicio_riego, \
        caudal_riego, \
        litros_riego, \
        parada_clima

    # Cada estacion tiene su propio topic de ordenes
    topic_ordenes = k.t_ordenes(st_id)
    # Se crea si no existe, para que el consumidor no falle si el Engine arranca antes que la Central
    k.crear_topics(KAFKA, [topic_ordenes])

    # Grupo de consumidores fijo (engine-<id>): al relanzar no se repiten las ordenes ya leidas
    consumidor = k.crear_consumidor(KAFKA, f"engine-{st_id}", [topic_ordenes])

    while True:
        # leer espera un poco y devuelve (topic, orden); si no llega nada, orden es None
        topic, orden = k.leer(consumidor)

        # Nada nuevo en el intervalo, asi que se sigue esperando
        if orden is None:
            continue

        try:
            # abrir descifra el campo "datos" del sobre con la clave actual y lo convierte de JSON a diccionario
            orden = crypto.abrir(clave, orden)

        # Sin clave o con clave distinta no se puede abrir: la orden se ignora (y no se corta nada aqui)
        except Exception:
            if clave:
                print("Mensajes con WM_Central no comprensibles: orden ignorada")

            else:
                print("Sin clave: orden ignorada")

            continue

        # La Central pide parar por clima: si hay riego se deja terminar, y despues la estacion queda fuera de servicio
        if orden.get("accion") == "PARADA_CLIMA":
            parada_clima = orden.get("motivo", "CLIMA")
            print(
                f"Parada por clima ({parada_clima}): "
                + ("se termina el riego en curso" if regando else "fuera de servicio")
            )

        # Clima favorable otra vez: vuelve a estar en servicio
        elif orden.get("accion") == "REANUDAR_CLIMA":
            parada_clima = None
            print("Clima favorable: la estacion vuelve a estar en servicio")

        # Si hay parada por clima, un INICIAR se rechaza con FINALIZADO y motivo CLIMA
        elif orden.get("accion") == "INICIAR" and parada_clima:
            evento(
                {
                    "tipo": "FINALIZADO",
                    "motivo": "CLIMA",
                    "volumen": 0.0,
                    "duracion_s": 0,
                }
            )

        # INICIAR y la estacion esta bien y parada, se abre la valvula y se avisa con INICIADO
        # Caso normal: sin fuga y sin riego en curso se abre la valvula
        elif orden.get("accion") == "INICIAR" and estado_actual == "OK" and not regando:
            volumen_acumulado = 0.0
            # duracion_s = 0 significa sin limite
            duracion_riego = int(orden.get("duracion_s", 0))
            # Si la orden no trae caudal se usa el de la estacion (CAUDAL)
            caudal_riego = float(orden.get("caudal") or 0) or CAUDAL
            # litros se lee por si la orden lo trae; 0 = sin limite
            litros_riego = float(orden.get("litros") or 0)
            inicio_riego = time.time()
            regando = True
            print(f"Valvula abierta a {caudal_riego:g} L/min")
            # Avisa a la Central de que ya esta regando, y de que operador es el riego
            evento({"tipo": "INICIADO", "id_operador": orden.get("id_operador")})

        # INICIAR pero hay averia o se estaba regando -> se responde con FINALIZADO
        # por AVERIA para que la central y el operario no se queden esperando
        # Cualquier otro INICIAR (averia o ya regando) se rechaza con FINALIZADO y motivo AVERIA
        elif orden.get("accion") == "INICIAR":
            evento(
                {
                    "tipo": "FINALIZADO",
                    "motivo": "AVERIA",
                    "volumen": 0.0,
                    "duracion_s": 0,
                }
            )

        # DETENER la Central o un operario a traves de ella, se pide cerrar la valvula
        elif orden.get("accion") == "DETENER":
            # El motivo viene en la orden (por ejemplo CLAVE_REVOCADA o PARADO_POR_OP3); si no, ORDEN_CENTRAL
            cerrar_valvula(orden.get("motivo", "ORDEN_CENTRAL"))

        # DENEGADO, la central rechazo el riego pedido con la tecla R
        elif orden.get("accion") == "DENEGADO":
            # La Central no deja regar (clima, averia, SIN CLAVE...): solo se enseña el motivo
            print(f"Riego denegado: {orden.get('motivo')}")


######################### MAIN ##########################

# Se necesitan 5 argumentos, o 6 si se pasa el caudal
if len(sys.argv) in (6, 7):
    IP_KAFKA = sys.argv[1]
    PUERTO_KAFKA = int(sys.argv[2])
    IP_MONITOR = sys.argv[3]
    PUERTO_MONITOR = int(sys.argv[4])
    ST_ID = sys.argv[5]
    CAUDAL = (
        float(sys.argv[6]) if len(sys.argv) == 7 else 10.0
    )  # litros por minuto (Son 10 por defecto)
    # Direccion de Kafka como 'ip:puerto'
    KAFKA = f"{IP_KAFKA}:{PUERTO_KAFKA}"

    # Avisa a la centaral de que el engine acaba de arrancar, si la central creia que habia un riego en curso,
    # asi se sabev que ese riego ya no sigue
    # Productor de Kafka: con el se publican los eventos y la telemetria
    productor_kafka = k.crear_productor(KAFKA)

    # Hilos en segundo plano (daemon): teclado, simulacion del agua y ordenes de la central
    # Tres hilos daemon: teclado, simulacion del agua y lectura de ordenes
    threading.Thread(target=escuchar_teclado, daemon=True).start()
    threading.Thread(target=productor, args=(ST_ID,), daemon=True).start()
    threading.Thread(target=consumidor, args=(ST_ID,), daemon=True).start()

    # Si hay WM_PANEL (puerto) se arranca el panel web con botones
    if os.environ.get("WM_PANEL"):
        panel_mini.arrancar(
            os.environ["WM_PANEL"],
            f"Engine {ST_ID}",
            estado_engine,
            [
                panel_mini.Accion(
                    "fuga", "Provocar / arreglar fuga", boton_fuga, peligro=True
                ),
                panel_mini.Accion(
                    "manual",
                    "Pedir riego manual",
                    boton_manual,
                    [
                        ("segundos", "Segundos (0 = sin límite)", "30"),
                        ("caudal", "Caudal L/min (vacío = el de la estación)", ""),
                    ],
                ),
                panel_mini.Accion("parar", "Parar riego", boton_parar, peligro=True),
            ],
        )

    # Direccion del Monitor al que se conecta este Engine (el Monitor hace de servidor)
    ADDR_MONITOR = (IP_MONITOR, PUERTO_MONITOR)

    # El hilo principal se encarga del monitor, se se cae o no existe, espera el REINTENTO segundos y intenta reconectar sin cerrar el engine
    # Bucle infinito: si el Monitor cae o no existe, se espera y se reconecta, sin cerrar el Engine
    while True:
        # Socket nuevo en cada intento
        client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            # Se conecta al Monitor
            client_socket.connect(ADDR_MONITOR)
            print(f"Establecida conexión en [{ADDR_MONITOR}]")

            # Se queda aqui hasta que se pierde la conexion
            escuchar_monitor(client_socket)

        # Cualquier error de conexion: se enseña y se reintenta
        except Exception as e:
            print(f"No se pudo conectar al monitor: {e}")

        # Cierra siempre el socket, haya ido bien o mal
        finally:
            client_socket.close()
            print("Conexión con el monitor cerrada.")

        # Pausa antes de volver a conectar
        time.sleep(REINTENTO)

else:
    print(
        "Uso: python WM_WS_E.py <ip_kafka> <puerto_kafka> <ip_monitor> <puerto_monitor> <id_estacion> [caudal_l_min]"
    )
