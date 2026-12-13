#########################################################################
# Las órdenes que se escriben en la consola de la Central o en su panel web
# (iniciar, parar, bloquear, activar, altas, borrar, restaurar...).
#########################################################################

import time

from common.audit import auditar

from estado import db, estaciones, candado, log, orden_natural
import clima, engines, peticiones #los otros módulos de la Central (se llaman como modulo.funcion)

AYUDA = ("Órdenes: iniciar <id|todas> [segundos] [caudal] | parar <id|todas> | bloquear <id|todas> | activar <id|todas> | "
         "alta <operario> [nombre] | altas <numero> | baja <operario> | borrar <estacion> | restaurar <estacion> | alerta <estacion> <HELADA|LLUVIA> [ºC] [ciudad] | cancelar <estacion>") #lo que se enseña cuando no se entiende una orden


#########################################################################
# Bloquea (fuera de servicio) o activa una estacion
#########################################################################
def bloquear(st_id, bloqueada):
    with candado:
        est = estaciones.get(st_id)
        if est is None:
            log(f"No existe la estación {st_id}")
            return
        est.bloqueada = bloqueada #True: fuera de servicio, False: vuelve a estar disponible
        regando = est.riego is not None #miramos si estaba regando antes de soltar el candado
    db.set_blocked(st_id, bloqueada) #lo guardamos para que siga igual si se reinicia la central
    auditar("BLOQUEO" if bloqueada else "DESBLOQUEO", "CENTRAL", "-", id_ws=st_id)
    if bloqueada:
        log(f"{st_id} BLOQUEADA (fuera de servicio)")
    else:
        log(f"{st_id} ACTIVADA")
    if bloqueada and regando: #si la bloqueamos mientras riega, el riego se corta
        engines.enviar_orden(st_id, {"accion": "DETENER", "motivo": "BLOQUEADA"})   


#########################################################################
# Ejecuta una orden escrita en el panel web o en la consola
# Ordenes: iniciar, parar, bloquear y activar (a una estacion o a todas), y alta/altas
# de operarios. Las dos interfaces llaman a esta misma funcion, asi hacen lo mismo
#########################################################################
def ejecutar_orden(linea):
    partes = linea.split() #separamos por espacios, ej: iniciar ST1 30 -> [iniciar, ST1, 30]
    ip = "-"
    if partes and partes[0].startswith("@"): #si empieza por @, es la IP de quien lo escribe (consola o panel web)
        ip = partes[0][1:]
        partes = partes[1:] #quitamos la IP de la lista de partes
    if len(partes) == 0: #linea vacia
        return
    orden = partes[0].lower() #da igual mayusculas o minusculas
    if orden == "alta" and len(partes) >= 2: #alta OP1 Lucas
        nombre = partes[1]
        if len(partes) > 2:
            nombre = " ".join(partes[2:])
        db.add_operator(partes[1], nombre)
        log(f"Operario {partes[1]} ({nombre}) dado de alta")
    elif orden == "altas" and len(partes) == 2 and partes[1].isdigit(): #altas 5: da de alta de OP1 a OP5
        for i in range(1, int(partes[1]) + 1):   # OP1, OP2, ... OPn
            db.add_operator(f"OP{i}", f"Operario {i}")
        log(f"Operarios OP1 a OP{partes[1]} dados de alta")
    elif orden == "baja" and len(partes) == 2: #Fase 0: quitar un operario
        db.delete_operator(partes[1])
        log(f"Operario {partes[1]} dado de baja")
    elif orden == "borrar" and len(partes) == 2: #Fase 0: quitar una estacion que ya no existe (solo si esta desconectada)
        borrar_estacion(partes[1])
    elif orden == "restaurar" and len(partes) == 2: #borrar la clave de una estacion (la deja fuera de servicio)
        restaurar_clave(partes[1], "CENTRAL")
    elif orden == "alerta" and len(partes) >= 3: #la usa API_Central: alerta ST1 HELADA [temperatura] [ciudad]
        resto, temp = partes[3:], None
        if resto and resto[0].lstrip("-").replace(".", "", 1).isdigit(): #si lo siguiente es un numero, es la temperatura
            temp, resto = float(resto[0]), resto[1:]
        clima.alerta_clima(partes[1], partes[2].upper(), temp, " ".join(resto) or None, ip)
    elif orden == "cancelar" and len(partes) == 2: #la usa API_Central: cancelar ST1
        clima.cancelar_alerta(partes[1], ip)
    elif orden == "clima_error": #la usa API_Central: WM_W no llega a OpenWeather
        clima.cambiar_aviso_clima(" ".join(partes[1:]) or "Imposible acceder al clima. Conexión con OpenWeather no disponible.", ip)
    elif orden == "clima_ok": #la usa API_Central: OpenWeather vuelve a contestar
        clima.cambiar_aviso_clima("", ip)
    elif orden in ("iniciar", "parar", "bloquear", "activar") and len(partes) >= 2: #ordenes que van a una estacion o a todas
        if partes[1].lower() == "todas": #hacemos la lista de estaciones a las que afecta
            with candado:
                ids = []
                for st_id in sorted(estaciones.keys(), key=orden_natural):
                    if orden != "parar" or estaciones[st_id].riego:   
                        ids.append(st_id)
        else:
            ids = [partes[1]] #solo una
        for st_id in ids:
            if orden == "bloquear":
                bloquear(st_id, True)
            elif orden == "activar":
                bloquear(st_id, False)
            elif orden == "parar":
                peticiones.parar(st_id, "CENTRAL")
            else: #iniciar: se hace como una peticion mas, con operario CENTRAL
                segundos = 0 #sin segundos es sin limite
                if len(partes) > 2 and partes[2].isdigit():
                    segundos = int(partes[2])
                caudal = 0 #sin caudal, el de la estacion
                if len(partes) > 3:
                    caudal = float(partes[3].replace(",", "."))
                peticiones.procesar_peticion({"id_operador": "CENTRAL", "id_ws": st_id, "duracion_s": segundos, "caudal": caudal})
    else: #orden que no entendemos: enseñamos la ayuda
        log(AYUDA)


#########################################################################
#restaurar claves (revocar). Se borra la clave de la estacion y queda fuera de servicio
# hasta que su monitor se vuelva a autenticar (opcion de su menu) y reciba una nueva.
# Si estaba regando: se le manda parar (con la clave vieja, la ultima vez que se usa) y el riego
# se cierra aqui, porque el FINALIZADO del engine ya no se podra descifrar
#########################################################################
def restaurar_clave(st_id, origen="CENTRAL", ip="-"):
    with candado:
        est = estaciones.get(st_id)
        if est is None:
            log(f"No existe la estación {st_id}")
            return
        est.sin_clave = True #a partir de aqui: SIN CLAVE (fuera de servicio) y al siguiente mensaje del monitor, REVOCADA
        riego = est.riego
    if riego:
        engines.enviar_orden(st_id, {"accion": "DETENER", "motivo": "CLAVE_REVOCADA"})
        engines.finalizar_riego(st_id, "CLAVE_REVOCADA", round(riego["volumen"], 2), round(time.time() - riego["inicio"], 1))
    db.borrar_clave(st_id)
    log(f"{st_id}: clave REVOCADA ({origen}). Queda fuera de servicio hasta que se vuelva a autenticar")
    auditar("CLAVE_REVOCADA", origen, ip, id_ws=st_id)


#########################################################################
# Fase 0: borra una estacion de la Central (memoria y BD)
# Solo si esta desconectada: una que esta conectada volveria a aparecer enseguida
#########################################################################
def borrar_estacion(st_id):
    with candado:
        est = estaciones.get(st_id)
        if est is None:
            log(f"No existe la estación {st_id}")
            return
        if est.conectada:
            log(f"No se borra {st_id}: está conectada (primero para su monitor)")
            return
        del estaciones[st_id]
    db.delete_station(st_id)
    log(f"Estación {st_id} borrada de la Central")


#########################################################################
# Hilo que lee ordenes escritas en la terminal de la central
# Cada linea se pasa a ejecutar_orden, igual que las del panel web
#########################################################################
def leer_consola():
    while True:
        try:
            linea = input() #espera a que se escriba una linea y se pulse Enter
        except EOFError:   #no hay teclado (por ejemplo, Docker sin -it): se deja de leer
            return
        if linea.strip(): #las lineas vacias no hacen nada
            ejecutar_orden(linea)