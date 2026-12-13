#########################################################################
# Las alertas de clima: llegan de WM_W a través de API_Central, que se las pasa a la Central
# como órdenes (alerta, cancelar, clima_error, clima_ok).
#########################################################################

from common.audit import auditar

from estado import db, estaciones, candado, log
import estado, engines #los otros módulos de la Central (se llaman como modulo.funcion)

#########################################################################
#alertas de clima. Las pide API_Central (cuando WM_W la avisa) con una orden de texto
# a /orden del panel, igual que un boton: "alerta ST1 HELADA -3.5 Yakutsk" o "cancelar ST1"
# Con alerta, si la estacion esta regando el riego acaba normal y despues pasa a FUERA DE SERVICIO (CLIMA ADVERSO)
#########################################################################
def alerta_clima(st_id, motivo, temp_c=None, ciudad=None, ip ="-"):
    with candado:
        est = estaciones.get(st_id)
        if est is None:
            log(f"Alerta de clima para {st_id}, que no existe")
            return
        est.alerta_clima = motivo #si esta regando, sigue REGANDO; al terminar pasa a FUERA DE SERVICIO (CLIMA ADVERSO)
    db.poner_alerta(st_id, motivo, ciudad, temp_c) #en la BD, para que sobreviva a un reinicio
    engines.enviar_orden(st_id, {"accion": "PARADA_CLIMA", "motivo": motivo})
    log(f"ALERTA de clima en {st_id} ({ciudad}): {motivo}, {temp_c} ºC")
    auditar("ALERTA_CLIMA", "WM_W", ip, id_ws=st_id, motivo=motivo, ciudad=ciudad, temp_c=temp_c)


def cancelar_alerta(st_id, ip="-"):
    with candado:
        est = estaciones.get(st_id)
        if est is None or est.alerta_clima is None: #no tenia alerta: no hay nada que cancelar (la API puede pedirlo dos veces)
            return
        est.alerta_clima = None
    db.quitar_alerta(st_id)
    engines.enviar_orden(st_id, {"accion": "REANUDAR_CLIMA"})
    log(f"Alerta de clima cancelada en {st_id}")
    auditar("ALERTA_CANCELADA", "WM_W", ip, id_ws=st_id)


#########################################################################
#WM_W avisa (por API_Central) de si puede consultar OpenWeather. Solo se escribe cuando cambia
#########################################################################
def cambiar_aviso_clima(texto, ip="-"):
    if texto == estado.aviso_clima:
        return
    estado.aviso_clima = texto
    if texto:
        log(texto)
        auditar("CLIMA_NO_DISPONIBLE", "WM_W", ip, error=texto)
    else:
        log("Conexión con OpenWeather restablecida: WM_W vuelve a consultar el clima")
        auditar("CLIMA_DISPONIBLE", "WM_W", ip)