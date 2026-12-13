#########################################################################
# Lo que comparten todos los módulos de la Central: la BD, las estaciones en memoria y su candado,
# los mensajes del log y la conexión con Kafka. También la foto de las estaciones para los paneles.
# productor, SERVIDOR_KAFKA, CTX y aviso_clima se cambian después de arrancar: por eso los demás
# módulos las usan como estado.productor (si las importaran sueltas, se quedarían con el valor del principio).
#########################################################################

import os
import threading
import time

from common.database import Database
from common.modelo import Station
from common import registro

db = Database(os.environ.get("WM_DB", "wm_central.db")) #base de datos; la ruta se puede cambiar con la variable WM_DB
TIMEOUT_MONITOR = float(os.environ.get("WM_TIMEOUT_MONITOR", 10)) #segundos sin saber nada de un monitor para darlo por caido
estaciones = {} #todas las estaciones en memoria: {"ST1": Station, ...}
candado = threading.Lock() #solo un hilo puede tocar las estaciones a la vez
SERVIDOR_KAFKA = None #ip:puerto de kafka, se rellena en el main
productor = None #para enviar mensajes a kafka, se crea en el main
mensajes = [] #ultimos 50 mensajes, para enseñarlos en los paneles
CAUDAL_MAX = float(os.environ.get("WM_CAUDAL_MAX", 60)) #litros/minuto maximos que se pueden pedir
CERT = os.environ.get("WM_CERT", "certs/cert.pem") #certificado del servidor (publico, lo tienen los monitores)
CLAVE_TLS = os.environ.get("WM_CLAVE_TLS", "certs/clave.pem") #su clave privada (solo en la nube, nunca en git)
CTX = None #contexto TLS del servidor, se crea en el main
aviso_clima = "" #texto del error si WM_W no puede llegar a OpenWeather ("" = todo bien)


#########################################################################
# Carga de la BD las estaciones y los riegos que estaban a medias
# Se llama al arrancar la central: asi, aunque la central se caiga y vuelva, sigue
# conociendo todas las estaciones (salen en gris hasta que su monitor conecta)
# y recupera los riegos que estaban en marcha para poder cerrarlos bien
#########################################################################
def cargar_estaciones():
    for fila in db.get_stations(): #recorremos las estaciones guardadas
        est = Station(fila["id"], fila["location"], bool(fila["blocked"]))
        estaciones[fila["id"]] = est #la guardamos en memoria; sale desconectada hasta que conecte su monitor
        est.alerta_clima = db.alertas().get(fila["id"]) #si habia una alerta de clima sigue puesta
        log(f"Cargada desde la BD: {est.id} en {est.ubicacion} -> {est.estado()} (bloqueada={est.bloqueada})")
    for fila in db.get_active(): #riegos que estaban en marcha cuando se cayo la central
        est = estaciones.get(fila["station"])
        if est:
            est.riego = {"operador": fila["operator"], "duracion_s": fila["duration_s"], "inicio": fila["started_at"], "caudal": 0.0, "volumen": 0.0, "interrumpido": False} #lo volvemos a poner regando; caudal y litros nos los manda el engine
            log(f"Riego en curso recuperado de la BD: {est.id} ({fila['operator']}) ")                                                              


#########################################################################
# Para ordenar ST1, ST2 ... ST10 y no ST1, ST10, ST2
#########################################################################
def orden_natural(st_id):
    return(len(st_id), st_id) #primero por largo y luego por texto


#########################################################################
# Escribe un mensaje con la hora y lo guarda para los paneles
#########################################################################
def log(texto):
    hora = time.strftime("%H:%M:%S")
    print (f"[Central {hora}] {texto}", flush=True)
    mensajes.append(f"[{hora}] {texto}") #lo guardamos para enseñarlo en los paneles
    if len(mensajes) > 50: #solo nos quedamos con los 50 ultimos
        mensajes.pop(0) #quitamos el mas antiguo


#########################################################################
# Lista con el estado de todas las estaciones (para los paneles y los FO)
#########################################################################
def foto():
    lista = []
    with candado:
        for st_id in sorted(estaciones.keys(), key=orden_natural): #en orden: ST1, ST2...
            est = estaciones[st_id]
            fila = {"id": est.id, "ubicacion": est.ubicacion, "estado": est.estado(), #por defecto sin caudal ni litros
                    "caudal": 0.0, "volumen": 0.0, "operario": "", "activa": est.conectada,
                    "clave": not est.sin_clave and est.conectada, "alerta": est.alerta_clima or ""}
            if est.riego: #si esta regando, rellenamos los datos del riego
                fila["caudal"] = est.riego["caudal"]
                fila["volumen"] = round(est.riego["volumen"], 2)
                fila["operario"] = est.riego["operador"]
            lista.append(fila)
    ciudades = {c["id_ws"]: c["ciudad"] for c in db.lista_clima()} 
    for fila in lista: #lo que sabe el Registry (fuera del candado: es otra consulta a la BD)
        fila["ciudad"] = ciudades.get(fila["id"]) or "" 
        reg = registro.obtener(fila["id"])
        fila["registrada"] = reg is not None
        fila["token"] = texto_token(reg)
    return lista


#########################################################################
#como esta el token de una estacion, en texto para los paneles y el Front
#########################################################################
def texto_token(reg):
    if not reg or not reg["token_expira"]:
        return "sin token"
    if time.time() > reg["token_expira"]:
        return "caducado"
    return "válido hasta " + time.strftime("%H:%M:%S", time.gmtime(reg["token_expira"])) + " UTC"