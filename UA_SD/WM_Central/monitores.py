#########################################################################
# Los sockets con los monitores de las estaciones (un hilo por monitor).
# TLS, autenticación con el token del Registry, renovación del token, mensajes cifrados
# con la clave de cada estación y el estado ERROR DE CLAVE.
#########################################################################

import socket
import ssl
import time

from common.protocol import recv_message, send_message, ConnectionClosed
from common.modelo import Station
from common import crypto, registro
from common.audit import auditar

from estado import db, TIMEOUT_MONITOR, estaciones, candado, log
import estado, engines #los otros módulos de la Central (se llaman como modulo.funcion)

#########################################################################
# Registra una estacion nueva o cambia su ubicacion si ya existia
#########################################################################
def registrar(st_id, ubicacion):
    with candado: #cogemos el candado para que ningun otro hilo toque las estaciones mientras
        est = estaciones.get(st_id)
        if est is None: #es nueva
            estaciones[st_id] = Station(st_id, ubicacion) #la creamos en memoria
            db.add_station(st_id, ubicacion) #y la guardamos en la BD
            log(f"Nueva estación registrada: {st_id} en {ubicacion}")
        elif est.ubicacion != ubicacion: #ya existia con otra ubicacion: no es un error, solo la cambiamos
            antes = est.ubicacion
            est.ubicacion = ubicacion
            db.set_location(st_id, ubicacion)
            log(f"{st_id} ya existía: ubicación cambiada de '{antes}' a '{ubicacion}'")
        else: #ya existia y en el mismo sitio: no cambia nada
            log(f"{st_id} ya existía en '{ubicacion}': se reutiliza")
    return "OK" #respuesta para el monitor


#########################################################################
#autenticacion de una estacion con el token que le dio el Registry
# Mensaje: AUTENTICAR#<id>#<token> (llega dentro del canal TLS, nunca en claro)
# 1. El Registry la tiene que haber dado de alta, el token tiene que coincidir con su hash y no puede estar caducado
# 2. No puede haber otra estacion conectada con el mismo id
# 3. Se le da su clave simetrica: la que ya tenia (asi una caida no rompe nada) o una nueva
# Devuelve (id, clave, respuesta); si se deniega, id y clave son None
#########################################################################
def autenticar(mensaje, ip):
    partes = mensaje.split("#")
    if len(partes) != 3 or partes[0] != "AUTENTICAR":
        auditar("AUTH_FAIL", "?", ip, motivo="mensaje de autenticacion mal formado")
        return None, None, "KO#DENEGADO"
    st_id, token = partes[1], partes[2]
    ubicacion, motivo = registro.verificar_token(st_id, token) #motivo: no registrada, token incorrecto o token caducado
    if ubicacion is None:
        log(f"Autenticación DENEGADA a {st_id} desde {ip}: {motivo}")
        auditar("AUTH_FAIL", st_id, ip, motivo=motivo)
        return None, None, "KO#TOKEN_CADUCADO" if motivo == "token caducado" else "KO#DENEGADO" #caducado: el monitor pide otro y repite
    with candado:
        est = estaciones.get(st_id)
        if est is not None and est.conectada: #ya hay un monitor conectado con ese id
            log(f"{st_id} ya existe y está conectada desde otra máquina: se rechaza la de {ip} (usa otro id)")
            auditar("AUTH_FAIL", st_id, ip, motivo="ya hay otra estacion conectada con ese id")
            return None, None, "KO#ya hay otra estacion conectada con ese id"
    registrar(st_id, ubicacion) #la ubicacion la manda el Registry, no el monitor: nueva o "ya existia, ubicacion cambiada"
    clave = db.clave_de(st_id) or db.guardar_clave(st_id, crypto.nueva_clave()) #la de siempre o una nueva si se revoco
    with candado:
        est = estaciones[st_id]
        est.conectada = True
        est.sin_clave = False
        est.ilegible = False #recibe la clave buena: lo que diga a partir de ahora se entendera
    log(f"Estación {st_id} autenticada desde {ip}: se le entrega su clave simétrica")
    auditar("AUTH_OK", st_id, ip, ubicacion=ubicacion)
    return st_id, clave, "OK#" + clave


#########################################################################
# Guia de correccion (tokens caducables): el monitor manda RENOVAR#id#token antes de que le
# caduque el suyo. Si el nuevo vale, se sigue sin cortar (un riego en marcha no se para).
# Devuelve (respuesta, hasta cuando vale el nuevo) o (KO, None) si no vale
#########################################################################
def renovar_token(st_id, token, ip):
    ubicacion, motivo = registro.verificar_token(st_id, token)
    if ubicacion is None:
        log(f"{st_id}: token nuevo RECHAZADO ({motivo})")
        auditar("TOKEN_RECHAZADO", st_id, ip, motivo=motivo)
        return ("KO#TOKEN_CADUCADO" if motivo == "token caducado" else "KO#DENEGADO"), None
    expira = registro.obtener(st_id)["token_expira"]
    log(f"{st_id}: token renovado, válido hasta las {time.strftime('%H:%M:%S', time.gmtime(expira))} UTC")
    auditar("TOKEN_RENOVADO", st_id, ip)
    return "OK", expira


#########################################################################
#todo lo que va por el socket despues de autenticarse va cifrado: C#<base64>
# Si no se puede descifrar (la clave de la estacion ya no es la nuestra) NO se corta: se marca la
# estacion como ERROR DE CLAVE y se devuelve None. En cuanto vuelva a llegar algo que se descifra,
# se recupera sola (guia de correccion: "el sistema se recuperara cuando las claves vuelvan a ser correctas")
#########################################################################
def recibir_cifrado(conn, st_id, clave, ip):
    mensaje = recv_message(conn)
    if not mensaje.startswith("C#"):
        auditar("MENSAJE_INVALIDO", st_id, ip, motivo="mensaje sin cifrar")
        raise ConnectionClosed("mensaje sin cifrar")
    try:
        texto = crypto.descifrar(clave, mensaje[2:])
    except crypto.ErrorCifrado:
        marcar_ilegible(st_id, ip, "socket")
        return None #None = no se ha entendido
    marcar_legible(st_id)
    return texto


#########################################################################
#la estacion habla con una clave que no es la nuestra (o al reves). Se avisa UNA vez
# (no en cada latido) y, si estaba regando, el riego se cierra aqui: su FINALIZADO no se podra leer
#########################################################################
def marcar_ilegible(st_id, ip, por):
    with candado:
        est = estaciones.get(st_id)
        if est is None or est.ilegible: #no existe o ya estaba avisado
            return
        est.ilegible = True
        riego = est.riego
    log(f"Imposible conectar con WS {st_id}. Mensajes no comprensibles ({por}): la clave no coincide")
    auditar("MENSAJE_ILEGIBLE", st_id, ip, via=por)
    if riego:
        engines.finalizar_riego(st_id, "CLAVE_ERRONEA", round(riego["volumen"], 2), round(time.time() - riego["inicio"], 1))


def marcar_legible(st_id):
    with candado:
        est = estaciones.get(st_id)
        if est is None or not est.ilegible: #lo normal: estaba bien y sigue bien
            return
        est.ilegible = False
    log(f"WS {st_id}: mensajes comprensibles otra vez (la clave vuelve a coincidir)")
    auditar("MENSAJES_RECUPERADOS", st_id, "-")


def enviar_cifrado(conn, st_id, clave, texto):
    send_message(conn, "C#" + crypto.cifrar(clave, texto))


#########################################################################
# Marca la estacion como desconectada cuando se cae su monitor
#########################################################################
def desconectar(st_id, ip="-"):
    if st_id is None: #el monitor se fue antes de autenticarse, no hay nada que hacer
        return
    with candado:
        est = estaciones.get(st_id)    
        if est is None:
            return
        est.conectada = False #pasa a gris
    log(f"Estacion {st_id} desconectada")
    auditar("ESTACION_CAIDA", st_id, ip)
    engines.interrumpir(st_id, "DESCONECTADA") #fuera del candado porque interrumpir tambien lo coge


#########################################################################
# Pone o quita la fuga de una estacion
#########################################################################
def cambiar_fuga(st_id, hay_fuga, ip="-"):
    with candado:
        est = estaciones.get(st_id)
        est.fuga = hay_fuga
        estado = est.estado() #calculamos el estado dentro del candado y lo usamos fuera
    if hay_fuga: #ya fuera del candado: si interrumpir se llamara dentro, se quedaria bloqueado para siempre
        log(f"FUGA/averia en estacion {st_id}. Estado {estado}")
        auditar("FUGA", st_id, ip)
        engines.interrumpir(st_id, "FUGA") #si estaba regando, el riego se corta en el momento
    else:
        log(f"Averia resuelta en estacion {st_id}. Estado {estado}")
        auditar("FUGA_RESUELTA", st_id, ip)
    return "OK"


#########################################################################
# Habla con un monitor hasta que se desconecte (un hilo por monitor)
#la conexion se envuelve en TLS, el primer mensaje es AUTENTICAR#id#token y despues
# todo va cifrado con la clave de la estacion (PING, FUGA, RESUELTA, UBICACION).
# Si la central le revoca la clave, al siguiente mensaje le contesta REVOCADA y corta.
# Si el monitor deja de mandar latidos o cierra la conexion, la estacion pasa a
# desconectada y, si estaba regando, el riego se corta
#########################################################################
def atender_monitor(conn,addr):
    """Se ejecuta en un hilo: atiendo a un cliente conectado"""
    ip = addr[0]
    try:
        conn = estado.CTX.wrap_socket(conn, server_side=True) #TLS; si el cliente no habla TLS, falla aqui
    except (ssl.SSLError, OSError) as e:
        auditar("TLS_FALLIDO", "?", ip, error=str(e)[:120])
        conn.close()
        return
    log(f"Conectado a {addr} (TLS)")
    conn.settimeout(TIMEOUT_MONITOR) #si en ese tiempo no llega nada, salta socket.timeout
    st_id = None #todavia no sabemos que estacion es
    try:
        st_id, clave, respuesta = autenticar(recv_message(conn), ip)
        send_message(conn, respuesta) #OK#<clave> o KO#...
        if st_id is None: #denegada: cerramos (el finally no desconecta nada porque st_id es None)
            return
        expira = registro.obtener(st_id)["token_expira"] #hasta cuando vale el token con el que ha entrado
        while True: #cada vuelta, un mensaje cifrado del monitor
            mensaje = recibir_cifrado(conn, st_id, clave, ip)
            if mensaje is None: #no se entiende: contestamos con nuestra clave (el monitor tampoco nos entendera y lo enseña)
                enviar_cifrado(conn, st_id, clave, "KO#ILEGIBLE")
                continue
            with candado:
                revocada = estaciones[st_id].sin_clave
            if revocada: #la central le ha quitado la clave: se lo decimos (con la clave vieja) y cortamos
                enviar_cifrado(conn, st_id, clave, "REVOCADA")
                break
            partes = mensaje.split("#") #separamos el tipo de los datos, ej: FUGA#ST1 -> [FUGA, ST1]
            if partes[0] not in ("PING", "RENOVAR"): #los PING no se escriben para no llenar el log; RENOVAR lleva el token
                log(f"Recibido de {st_id}: {mensaje}")
            if len(partes) < 2 or partes[1] != st_id: #el id del mensaje tiene que ser el suyo
                respuesta = "KO#id no coincide"
            elif partes[0] == "RENOVAR" and len(partes) == 3: #token nuevo del Registry sin cortar la conexion
                respuesta, nueva = renovar_token(st_id, partes[2], ip)
                expira = nueva or expira #si no vale, sigue contando el de antes
            elif time.time() > expira: #el token ha caducado estando conectada -> que se reconecte con otro
                log(f"{st_id}: su token ha CADUCADO estando conectada. Se corta para que se vuelva a autenticar con uno nuevo")
                auditar("TOKEN_CADUCADO", st_id, ip)
                enviar_cifrado(conn, st_id, clave, "KO#TOKEN_CADUCADO")
                engines.interrumpir(st_id, "TOKEN_CADUCADO") #si regaba, se corta con este motivo (no con DESCONECTADA)
                break
            elif partes[0] == "FUGA":
                respuesta = cambiar_fuga(st_id, True, ip)
            elif partes[0] == "RESUELTA": #la averia se ha arreglado
                respuesta = cambiar_fuga(st_id, False, ip)
            elif partes[0] == "UBICACION": #el monitor ha cambiado su ubicacion en el Registry: la leemos de alli
                datos = registro.obtener(st_id)
                respuesta = registrar(st_id, datos["ubicacion"]) if datos else "KO#no registrada"
            elif partes[0] == "PING": #latido: el monitor sigue vivo
                respuesta = "OK"
            else: #cualquier otra cosa no la entendemos
                respuesta = "KO#mensaje no valido"
            enviar_cifrado(conn, st_id, clave, respuesta) #siempre contestamos, el monitor se queda esperando la respuesta
    except socket.timeout: #no han llegado latidos a tiempo: el monitor se ha colgado
        log(f"{st_id}: no llegan latidos del monitor")
    except (ConnectionClosed, OSError) : #el monitor ha cerrado la conexion o se ha caido
        pass
    finally: #pase lo que pase, la estacion se queda desconectada
        desconectar(st_id, ip)
        conn.close()
        log(f"{addr} desconectado")