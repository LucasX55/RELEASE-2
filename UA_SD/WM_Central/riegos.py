#########################################################################
# Kafka: las peticiones de riego de los operarios, los eventos de los engines
# y las órdenes a los engines.
#########################################################################

import time

from common.modelo import DISPONIBLE
from common import kafka_utils as k
from common import crypto
from common.audit import auditar

from estado import db, estaciones, candado, CAUDAL_MAX, log
import estado, monitores #los otros módulos de la Central (se llaman como modulo.funcion)

#########################################################################
# Atiende una peticion de riego o de parar que llega por kafka
# Comprueba que el operario este dado de alta y que la estacion este disponible.
# Si todo va bien apunta el riego en memoria y en la BD y le manda al engine la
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
    enviar_orden(st_id, {"accion": "INICIAR", "id_operador": op_id, "duracion_s": duracion,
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
    enviar_orden(st_id, {"accion": "DETENER", "motivo": f"PARADO_POR_{quien}"}) #el engine cierra la valvula y nos manda el FINALIZADO


#########################################################################
#manda una orden al engine de una estacion, cifrada con la clave de esa estacion
# En Kafka va un "sobre": {"id_ws": "ST1", "datos": "<base64 cifrado>"}. El id va en claro
# porque el que lo lee tiene que saber con que clave abrirlo. Sin clave no se manda nada
#########################################################################
def enviar_orden(st_id, datos):
    clave = db.clave_de(st_id)
    if not clave:
        log(f"No se puede mandar {datos.get('accion')} a {st_id}: no tiene clave")
        return False
    k.enviar(estado.productor, k.t_ordenes(st_id), crypto.sellar(st_id, clave, datos))
    return True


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
# Atiende lo que nos cuenta el engine sobre un riego
# El engine manda por kafka cuando abre la valvula (INICIADO), cada segundo el
# caudal y los litros (TELEMETRIA), cuando acaba (FINALIZADO) y cuando arranca
# (ARRANQUE). Con eso la central actualiza el panel y avisa al operario
#########################################################################
def procesar_evento(e):
    st_id = e.get("id_ws")
    tipo = e.get("tipo") #INICIADO, TELEMETRIA, FINALIZADO o ARRANQUE
    with candado:
        est = estaciones.get(st_id)
        if est is None or est.riego is None: #si ese riego ya lo hemos cerrado, lo ignoramos
            return   
        riego = est.riego
        if tipo == "TELEMETRIA": #actualizamos caudal y litros para los paneles
            riego["caudal"] = e.get("caudal", 0.0)
            riego["volumen"] = e.get("volumen", 0.0)
        op_id = riego["operador"] #a quien hay que avisar

    if tipo == "INICIADO": #el engine ya ha abierto la valvula
        log(f"{st_id}: electroválvula abierta, riego en marcha ({op_id})")
        auditar("RIEGO_INICIADO", op_id, "-", id_ws=st_id)
        notificar(op_id, st_id, {"estado": "INICIADO"})
    elif tipo == "TELEMETRIA": #cada segundo le contamos al operario cuanto lleva
        notificar(op_id, st_id, {"estado": "REGANDO", "caudal": e.get("caudal"), "volumen": e.get("volumen")})
    elif tipo == "FINALIZADO": #el riego ha terminado (por tiempo, parado, fuga...)
        finalizar_riego(st_id, e.get("motivo", "FIN"), e.get("volumen", 0.0), e.get("duracion_s", 0.0))
    elif tipo == "ARRANQUE": #el engine se ha reiniciado: ese riego ya no sigue, lo cerramos con lo ultimo que sabiamos
        finalizar_riego(st_id, "ENGINE_REINICIADO", round(riego["volumen"], 2), round(time.time() - riego["inicio"], 1))


#########################################################################
# Cierra un riego: lo guarda en el historico y avisa al operario
#########################################################################
def finalizar_riego(st_id, motivo, volumen, duracion):
    with candado:
        est = estaciones.get(st_id)
        if est is None or est.riego is None:
            return
        riego = est.riego
        est.riego = None #la estacion queda libre
    db.delete_active(st_id) #ya no esta en curso
    db.add_irrigation(st_id, riego["operador"], duracion, volumen, motivo) #lo apuntamos en el historico
    log(f"{st_id}: riego terminado ({motivo}). {volumen} L en {duracion} s")
    auditar("RIEGO_FINALIZADO", riego["operador"], "-", id_ws=st_id, motivo=motivo, litros=volumen, segundos=duracion)
    notificar(riego["operador"], st_id, {"estado": "FINALIZADO", "motivo": motivo, "volumen_total": volumen, "duracion_s": duracion}) #el resumen final, con litros y duracion


#########################################################################
# Hilo que lee los eventos de los engines
#########################################################################
def escuchar_eventos():
    """Se ejecuta en un hilo: eventos de los engines. Grupo fijo: al volver la central lee lo que llego mientras estaba caida"""
    consumidor = k.crear_consumidor(estado.SERVIDOR_KAFKA, "central-eventos", [k.T_TELEMETRIA], solo_nuevos=False) #grupo fijo: si la central se cae, al volver sigue donde lo dejo
    while True:
        topic, sobre = k.leer(consumidor)
        if sobre is None:
            continue
        st_id = sobre.get("id_ws", "?")
        clave = db.clave_de(st_id)
        try: #lo primero es abrir el sobre con la clave de esa estacion
            datos = crypto.abrir(clave, sobre)
        except Exception: #sin clave, clave mala o mensaje manipulado: se tira
            if clave: #tiene clave y no se abre: su clave no es la nuestra -> ERROR DE CLAVE (se avisa una vez)
                monitores.marcar_ilegible(st_id, "-", "kafka")
            else: #sin clave (revocada o desconocida): solo se audita
                auditar("MENSAJE_INVALIDO", st_id, "-", tema=k.T_TELEMETRIA)
            continue
        monitores.marcar_legible(st_id) #si estaba en ERROR DE CLAVE y esto se ha abierto, ya coinciden
        datos["id_ws"] = st_id #el id bueno es el del sobre (el que se ha usado para descifrar)
        try:
            if datos.get("tipo") == "PETICION_MANUAL": #el riego manual del engine (tecla R) ahora llega cifrado por aqui
                procesar_peticion({"id_operador": "MANUAL", "id_ws": st_id, "duracion_s": datos.get("duracion_s", 0),
                                   "caudal": datos.get("caudal", 0)})
            else:
                procesar_evento(datos)
        except Exception as e:
            log(f"Evento no válido {datos}: {e}")
            auditar("ERROR", "CENTRAL","-", donde="eventos", error=str(e))


#########################################################################
# Avisa a quien pidio el riego
#########################################################################
def notificar(op_id, st_id, datos):
    datos["id_ws"]= st_id #siempre decimos de que estacion es
    if op_id == "CENTRAL": #riegos de la central: no hay operario al que avisar
        return

    if op_id == "MANUAL": #riegos pedidos desde el propio engine
        if datos["estado"]== "DENEGADO": #solo le avisamos si se lo denegamos, por su topic de ordenes
            enviar_orden(st_id, {"accion": "DENEGADO", "motivo": datos["motivo"]})
        return
    k.enviar(estado.productor, k.t_respuestas(op_id), datos) #a un operario, por su topic de respuestas


#########################################################################
# Corta un riego por un problema (fuga o monitor caido) y avisa al operario
# No cierra el riego: le dice al engine que pare y es el engine el que manda
# el FINALIZADO con los litros reales. Ojo: no se puede llamar con el candado
# cogido, porque esta funcion tambien lo coge y se quedaria bloqueada
#########################################################################
def interrumpir(st_id, motivo):
    with candado:
        est = estaciones.get(st_id)
        if est is None or est.riego is None or est.riego["interrumpido"]: #sin riego, o ya interrumpido antes: no repetimos el aviso
            return
        est.riego["interrumpido"] = True #lo marcamos para no avisar dos veces
        riego = est.riego
    log (f"{st_id} : riego interrumpido ({motivo}). Llevaba {round(riego['volumen'],2)} L")
    enviar_orden(st_id, {"accion": "DETENER", "motivo": motivo}) #le decimos al engine que cierre
    notificar(riego["operador"], st_id, {"estado": "INTERRUMPIDO", "motivo": motivo, "volumen": round(riego["volumen"],2)}) #el riego no se cierra aqui: se cierra cuando llegue el FINALIZADO del engine