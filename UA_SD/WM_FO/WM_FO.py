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

import socket
import os
import sys
import threading
import time
import json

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
    estado = res.get("estado")
    st = res.get("id_ws", "?")

    if estado == "RECIBIDA":
        return f"{st}: la central ha recibido la peticion"

    if estado == "AUTORIZADO":
        return f"{st}: la central ha autorizado el riego"

    if estado == "DENEGADO":
        return f"{st}: la central ha denegado el riego ({res.get('motivo')})"

    if estado == "INICIADO":
        return f"{st}: la central ha iniciado el riego"

    if estado == "REGANDO":
        return f"{st}: regando a {res.get('caudal')} L/min, llevamos {res.get('volumen')} L"

    if estado == "INTERRUMPIDO":
        return f"{st}: riego interrumpido por la central ({res.get('motivo')}), llevaba {res.get('volumen')} L"

    if estado == "FINALIZADO":
        return f"{st}: riego finalizado ({res.get('motivo')}). {res.get('volumen_total')} L en {res.get('duracion_s')} s"

    return f"Mensaje de la central: {res}"


# Hilo que escucha las respuestas de la Central a este operador
# El grupo de consumidores es fijo (fo-<id>) y con solo_nuevos=False: si el
# operador se cae y se relanza, recibe tambien las respuestas que llegaron mientras estabacaido
def consumidor(id_operador):
    global riego_activo

    consumidor = k.crear_consumidor(
        KAFKA, f"fo-{id_operador}", [k.t_respuestas(id_operador)], solo_nuevos=False
    )

    print(f"[{id_operador}] Escuchando a la central")

    while True:
        topic, res = k.leer(consumidor)

        # Nada nuevo, se sigue esperando
        if res is None:
            continue

        st = res.get("id_ws", "?")
        frase = describir(res)
        mis_riegos[st] = frase

        # El riego ha terminado, ya se porque termino bien, por fuga o porque se ha denegado, y se libera al operador
        if (
            res.get("estado") != "REGANDO"
            or time.time() - ultimo_regando.get(st, 0) >= 5
        ):
            print(f"[{id_operador}] {frase}")

            if res.get("estado") == "REGANDO":
                ultimo_regando[st] = time.time()

        if res.get("estado") in ["FINALIZADO", "ERROR_FUGA", "DENEGADO"]:
            riego_activo = False


# Hilo que escucha la lista de estaciones que publica la central cada cierto tiempo
# Sirve para tener la lista actualizada ("ver") y detectar si la central se cae (Se pasa de TIEMPO_CENTRAL y no se recibe nada)
def escuchar_estados():
    global estaciones, central_caida
    consumidor = k.crear_consumidor(KAFKA, "fo-estados", [k.T_ESTADOS])
    ultimo = time.time()  # Momento del ultimo mensaje recibido de la central

    while True:
        topic, datos = k.leer(consumidor)
        if datos is not None:
            estaciones = datos["estaciones"]
            ultimo = time.time()

            # Si estaba caida y vuelve a llegar info, la Central ha vuelto
            if central_caida:
                central_caida = False
                print("WM_Central vuelve a estar disponible")

        # No llega nada y se pasa del tiempo permitda, central caida
        elif not central_caida and (time.time() - ultimo) > TIEMPO_CENTRAL:
            central_caida = True
            print("Imposible conectar con WM_Central")


# La audotoria pide la IP del operario, como por Kafka la Central no la ve, asi que la manda el propio FO
def ip_local():
    if os.environ.get("WM_IP"):
        return os.environ["WM_IP"]

    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]

    except OSError:
        return "127.0.0.1"  # Sin red, pongo la local en vez de que falle

    finally:
        s.close()


IP_LOCAL = ip_local()


# Manda una peticion de riego a la central. Si hay segundos =0 significa que no habra limite
# Devuelve false si no se pudo pedir (Se ha caido la central) para que quien la llame lo sepa
# Marca riego_activo a true, hasta que la central conteste con el final, y el operador se considerara ocupado
def pedir_riego(id_operador, id_ws, segundos, caudal=0, litros=0):
    global riego_activo

    if central_caida:
        print("Imposible conectar con WM_Central: no se pueden pedir riegos")
        return False

    peticion = {
        "id_operador": id_operador,
        "id_ws": id_ws,
        "duracion_s": segundos,
        "accion": "SOLICITAR",
        "caudal": caudal,
        "litros": litros,
        "ip": IP_LOCAL,
    }
    print(f"[{id_operador}] Solicitando riego: {peticion}")
    k.enviar(productor, k.T_PETICIONES, peticion)
    riego_activo = True
    return True


# Muestra la lista de estaciones y marca las disponibles, si la central esta caida, no se muestra nada, ya que la informacion seria antigua
def ver_estaciones():
    if central_caida:
        print("Imposible conectar con WM_Central")
        return

    for s in estaciones:
        marca = " <- disponible" if s["estado"] == "DISPONIBLE" else ""
        print(f" {s['id']:<6}{s['ubicacion']:<16}{s['estado']:<18}{marca}")


# Lee el fichero de servicios (formato: "ST1,5" = estación y segundos, una por línea)
# y los hace de uno en uno: pide el riego, espera a que termine y pasa al siguiente.
# Se ignoran las líneas vacías y las que empiezan por # (comentarios).
def procesar_fichero(id_operador, fichero):
    global riego_activo

    try:
        with open(fichero, "r") as f:
            lineas = f.readlines()

        for linea in lineas:
            linea = linea.strip()

            if not linea:
                continue

            if not linea or linea.startswith("#"):
                continue

            partes = linea.split(",")
            if len(partes) in (2, 3):
                caudal = float(partes[2].strip()) if len(partes) == 3 else 0

                if not pedir_riego(
                    id_operador, partes[0].strip(), int(partes[1].strip()), caudal
                ):
                    break

                # Esperar a que la Central avise del final (riego_activa a false) o a que se caiga la central (para que no se quede esperando)
                while riego_activo and not central_caida:
                    time.sleep(0.5)

                print(f"[{id_operador}] Servicio terminado.")
                time.sleep(4)  # Segundos de seguridad
        print(f"[{id_operador}] Todas las peticiones han sido procesadas")

    except FileNotFoundError:
        print(f"No hay fichero {fichero}")

    except Exception as e:
        print(f"Error en la petición: {e}")


# Menu
# pedir <estacion> [segundos] -> pide un riego, si no hay segundos, no hay limite
# para <estacion> -> pide a la central que pare el riego
# ver -> muestra las estaciones
# salir -> termina el operario
def menu(id_operador):
    print(
        "Ordenes: pedir <estacion> [segundos] [caudal] | litros <estacion> <litros> [caudal] | parar <estacion> | ver | salir"
    )

    while True:
        try:
            partes = input("FO> ").split()

        except EOFError:
            if os.environ.get("WM_PANEL"):
                while True:
                    time.sleep(3600)
            break

        if not partes:
            continue

        orden = partes[0].lower()

        if orden == "pedir" and len(partes) >= 2:
            try:
                segundos = int(partes[2]) if len(partes) > 2 else 0
                caudal = float(partes[3]) if len(partes) > 3 else 0

            except ValueError:
                print("Uso: pedir <estacion> [segundos] [caudal L/min]")
                continue
            pedir_riego(id_operador, partes[1], segundos, caudal)

        elif orden == "litros" and len(partes) >= 3:
            try:
                litros = float(partes[2])
                caudal = float(partes[3]) if len(partes) > 3 else 0

            except ValueError:
                print("Uso: litros <estacion> <litros> [caudal L/min]")
                continue
            pedir_riego(id_operador, partes[1], 0, caudal, litros)

        elif orden == "parar" and len(partes) == 2:
            # La parada tambien va a la Central, quer es la que ordena a la estacion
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
            print(f"[{id_operador}] Pidiendo parar el riego de {partes[1]}")

        elif orden == "ver":
            ver_estaciones()

        elif orden == "salir":
            break

        else:
            print(
                "Ordenes: pedir <estacion> [segundos] [caudal] | litros <estacion> <litros> [caudal] | parar <estacion> | ver | salir"
            )


# Funciones del panel


# Las estaciones que conoce el FO
def ids_estaciones():
    return [s["id"] for s in estaciones] or ["(ninguna)"]


def boton_pedir(d):

    if d.get("estacion") not in [s["id"] for s in estaciones]:
        return "La estacion no esta en la lista"

    if not pedir_riego(
        ID_OPERADOR,
        d["estacion"],
        int(d.get("segundos", 0) or 0),
        float(d.get("caudal", 0) or 0),
        float(d.get("litros", 0) or 0),
    ):
        return "Imposible conectar con WM_Central"

    return f"Peticion enviada para {d['estacion']}"


def boton_parar(d):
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
        "mis riegos": [
            {"estacion": st, "ultimo aviso": txt}
            for st, txt in list(mis_riegos.items())
        ]
        or "ninguno todavia",
        "estaciones": estaciones,
    }


######################### MAIN ##########################
if len(sys.argv) in (4, 5):
    IP_KAFKA = sys.argv[1]
    PUERTO_KAFKA = int(sys.argv[2])
    ID_OPERADOR = sys.argv[3]
    KAFKA = f"{IP_KAFKA}:{PUERTO_KAFKA}"

    # Se aseguran los topics que necesita el operario y se crea el productor
    k.crear_topics(KAFKA, [k.t_respuestas(ID_OPERADOR), k.T_ESTADOS, k.T_PETICIONES])
    productor = k.crear_productor(KAFKA)

    # Dos hilos en segundo plano (daemon) y respuestas de la central y lista de estaciones
    threading.Thread(target=consumidor, args=(ID_OPERADOR,), daemon=True).start()
    threading.Thread(target=escuchar_estados, daemon=True).start()
    time.sleep(
        1
    )  # margen para que los consumidores arranquen antes de pedir cualquier cosa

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
                        ("estacion", "Estacion", ids_estaciones),
                        ("segundos", "Segundos(0 -> Sin limite)", "30"),
                        ("caudal", "Caudal L/min (Vacio-> El de la estacion)", ""),
                        ("litros", "Litros(vacio -> sin limite)", ""),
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
    if len(sys.argv) == 5:
        procesar_fichero(ID_OPERADOR, sys.argv[4])
    menu(ID_OPERADOR)

else:
    print("Uso: python WM_FO.py <ip_kafka> <puerto_kafka> <id_operador> [fichero]")
