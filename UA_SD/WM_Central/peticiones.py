#########################################################################
# Kafka con los FO (operarios): lee sus peticiones de riego y de parar (wm_peticiones_riego),
# las comprueba y les contesta cada paso por su topic de respuestas.
#########################################################################

import time

from common.modelo import DISPONIBLE
from common import kafka_utils as k
from common.audit import auditar

from estado import db, estaciones, candado, CAUDAL_MAX, log
import engines, estado #los otros módulos de la Central (se llaman como modulo.funcion)

#########################################################################
# Atiende una peticion de riego (o de parar) que llega por kafka
# Comprueba que el operario este dado de alta y que la estacion este disponible.
# Si todo va bien apunta el riego (en memoria y en la BD) y le manda al engine la
# orden de abrir la valvula; si no, se la deniega al que la pidio diciendo por que.
# Al operario se le va avisando de cada paso: RECIBIDA, AUTORIZADO o DENEGADO
#########################################################################
def procesar_peticion(p):
    op_id = p.get("id_operador") #quien la pide: un operario, MANUAL (desde el engine) o CENTRAL
    st_id = p.get("id_ws")
    ip = p.get("ip", "-") #el FO manda su IP dentro de la peticion (por Kafka la central no la ve)
    if p.get("accion") == "PARAR": #en vez de regar, quiere parar
        parar(st_id, op_id)
        return
    duracion = int(p.get("duracion_s", 0)) #segundos de riego; 0 es sin limite
    caudal = float(p.get("caudal") or 0) #Fase 0: L/min que pide el operario; 0 = el de la estacion
    litros = float(p.get("litros") or 0) #Fase 0: litros que quiere regar; 0 = sin limite de litros
    texto_duracion = f"{duracion} s" if duracion > 0 else "sin límite de tiempo"
    if caudal:
        texto_duracion += f", {caudal} L/min"
    if litros:
        texto_duracion += f", hasta {litros} L"
    log(f"Petición de {op_id}: regar {st_id} ({texto_duracion})")
    auditar("RIEGO_PEDIDO", op_id, ip, id_ws=st_id, duracion_s=duracion, caudal=caudal, litros=litros)
    notificar(op_id, st_id, {"estado": "RECIBIDA"}) #le decimos que la hemos recibido
    motivo = None #si al final tiene algo, la peticion se deniega
    with candado:
        est = estaciones.get(st_id)
        if op_id != "MANUAL" and op_id != "CENTRAL" and not db.operator_exists(op_id): #el operario tiene que estar dado de alta
            motivo = "operario no registrado"
        elif est is None:
            motivo = "la estación no existe"
        elif est.estado() != DISPONIBLE: #solo se riega si esta disponible
            motivo =f"la estación está {est.estado()}"
        elif duracion < 0 or litros < 0:
            motivo = "duracion no válida"
        elif caudal < 0 or caudal > CAUDAL_MAX:
            motivo = f"caudal no válido (entre 1 y {CAUDAL_MAX:g} L/min)"
        else: #todo bien: apuntamos el riego
            est.riego = {"operador": op_id, "duracion_s": duracion, "inicio": time.time(), "caudal": 0.0, "volumen": 0.0, "interrumpido": False}
            db.add_active(st_id, op_id, est.riego["inicio"], duracion) #y lo guardamos en la BD por si se cae la central
    if motivo: #denegada: avisamos y no seguimos
        if motivo.startswith("la estación está"): #el texto que pone de ejemplo la guia de correccion
            log(f"WS {st_id} no disponible: {motivo[17:]}. DENEGADA petición de {op_id}")
        else:
            log(f"DENEGADA petición de {op_id} en {st_id}: {motivo}")
        auditar("RIEGO_DENEGADO", op_id, ip, id_ws=st_id, motivo=motivo)
        notificar(op_id, st_id, {"estado": "DENEGADO", "motivo": motivo})
        return
    log(f"AUTORIZADO riego de {op_id} en {st_id}")
    notificar(op_id, st_id, {"estado": "AUTORIZADO"})
    engines.enviar_orden(st_id, {"accion": "INICIAR", "id_operador": op_id, "duracion_s": duracion,
                  "caudal": caudal, "litros": litros}) #le decimos al engine de esa estacion que abra la valvula (cifrado)


#########################################################################
# Para un riego
#########################################################################
def parar(st_id, quien):
    # Para un riego en marcha. Un operario solo puede parar el suyo
    with candado:
        est = estaciones.get(st_id)
        riego = est.riego if est else None #si la estacion no existe, como si no estuviera regando
    if riego is None: #no hay nada que parar
        log(f"{quien} quiere parar {st_id}, pero no está regando")
        notificar(quien, st_id, {"estado": "DENEGADO", "motivo": "la estación no está regando"})
        return
    if quien != "CENTRAL" and quien != riego["operador"]: #la central puede parar cualquiera, un operario solo el suyo
        log(f"{quien} quiere parar {st_id}, pero el riego es de {riego['operador']}")
        notificar(quien, st_id, {"estado": "DENEGADO", "motivo": "ese riego no es tuyo"})
        return
    log(f"{st_id}: {quien} para el riego")
    engines.enviar_orden(st_id, {"accion": "DETENER", "motivo": f"PARADO_POR_{quien}"}) #el engine cierra la valvula y nos manda el FINALIZADO


#########################################################################
# Hilo que lee las peticiones de riego de kafka
#########################################################################
def escuchar_peticiones():
    """Se ejecuta en un hilo: peticiones de riego. Solo las nuevas: si la central estaba caida no se admiten"""
    consumidor = k.crear_consumidor(estado.SERVIDOR_KAFKA, "central-peticiones", [k.T_PETICIONES]) #solo nuevas: las que llegaron con la central caida no se atienden
    while True:
        topic, datos = k.leer(consumidor) #esperamos hasta 1 segundo a que llegue algo
        if datos is None: #no ha llegado nada, volvemos a esperar
            continue
        try: #si una peticion viene mal, que no se pare el hilo
            procesar_peticion(datos)
        except Exception as e:
            log(f"Petición no válida {datos}: {e}")   # un mensaje malo no tumba el hilo


#########################################################################
# Avisa a quien pidio el riego
#########################################################################
def notificar(op_id, st_id, datos):
    datos["id_ws"]= st_id #siempre decimos de que estacion es
    if op_id == "CENTRAL": #riegos de la central: no hay operario al que avisar
        return

    if op_id == "MANUAL": #riegos pedidos desde el propio engine
        if datos["estado"]== "DENEGADO": #solo le avisamos si se lo denegamos, por su topic de ordenes
            engines.enviar_orden(st_id, {"accion": "DENEGADO", "motivo": datos["motivo"]})
        return
    k.enviar(estado.productor, k.t_respuestas(op_id), datos) #a un operario, por su topic de respuestas