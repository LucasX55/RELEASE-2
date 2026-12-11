#########################################################################
# Kafka con los engines de las estaciones: les manda las órdenes en un sobre cifrado con la clave
# de la estación (wm_ordenes_<ID>) y lee lo que cuentan del riego (wm_telemetria).
#########################################################################

import time

from common import kafka_utils as k
from common import crypto
from common.audit import auditar

from estado import db, estaciones, candado, log
import estado, monitores, peticiones #los otros módulos de la Central (se llaman como modulo.funcion)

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
        peticiones.notificar(op_id, st_id, {"estado": "INICIADO"})
    elif tipo == "TELEMETRIA": #cada segundo le contamos al operario cuanto lleva
        peticiones.notificar(op_id, st_id, {"estado": "REGANDO", "caudal": e.get("caudal"), "volumen": e.get("volumen")})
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
    auditar("RIEGO_FIN", riego["operador"], "-", id_ws=st_id, motivo=motivo, litros=volumen, segundos=duracion)
    peticiones.notificar(riego["operador"], st_id, {"estado": "FINALIZADO", "motivo": motivo, "volumen_total": volumen, "duracion_s": duracion}) #el resumen final, con litros y duracion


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
                peticiones.procesar_peticion({"id_operador": "MANUAL", "id_ws": st_id, "duracion_s": datos.get("duracion_s", 0),
                                   "caudal": datos.get("caudal", 0)})
            else:
                procesar_evento(datos)
        except Exception as e:
            log(f"Evento no válido {datos}: {e}")
            auditar("ERROR", "CENTRAL", "-", donde="eventos", error=str(e))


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
    peticiones.notificar(riego["operador"], st_id, {"estado": "INTERRUMPIDO", "motivo": motivo, "volumen": round(riego["volumen"],2)}) #el riego no se cierra aqui: se cierra cuando llegue el FINALIZADO del engine