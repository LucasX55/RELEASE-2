#########################################################################
# Lo que se enseña: el panel de la consola, los datos del panel web
# y el estado de las estaciones que se manda cada segundo a los FO.
#########################################################################

import sys
import time

from common.modelo import DISPONIBLE, REGANDO, FUGA, FUERA_DE_SERVICIO, DESCONECTADA, SIN_CLAVE, CLIMA, ERROR_CLAVE
from common import kafka_utils as k

from estado import db, mensajes, foto
import estado #los otros módulos de la Central (se llaman como modulo.funcion)

# Colores de la consola (codigos ANSI): fondo verde, verde parpadeando, rojo, naranja y gris
COLORES = {DISPONIBLE: "\033[30;42m", REGANDO: "\033[5;30;42m", FUGA: "\033[97;41m", FUERA_DE_SERVICIO: "\033[30;48;5;208m", DESCONECTADA: "\033[30;47m",
           SIN_CLAVE: "\033[97;45m", CLIMA: "\033[97;44m", ERROR_CLAVE: "\033[97;48;5;94m"} #morado sin clave, azul clima, marron error de clave
RESET = "\033[0m" #quita el color
NOMBRES = {DISPONIBLE: "Available", REGANDO: "Watering", FUGA: "Leak", FUERA_DE_SERVICIO: "Out of Service", DESCONECTADA: "Disconnected",
           SIN_CLAVE: "Out of Service (key)", CLIMA: "Out of Service (weather)", ERROR_CLAVE: "Out of Service (bad key)"} #como se llama cada estado en el panel, en ingles como pide la guia


#########################################################################
# todo lo que enseña el panel web (estaciones, operarios, historico y mensajes)
#########################################################################
def datos_panel():
    lista = foto()
    regando = {s["operario"]: s["id"] for s in lista if s["operario"]}
    operarios = [{"id": f["id"], "nombre": f["name"], "regando": regando.get(f["id"], "")} for f in db.get_operators()]
    historico = [dict(f) for f in db.last_irrigations(30)]
    return {"estaciones": lista, "operarios": operarios, "historico": historico, "mensajes": list(mensajes), "clima_error": estado.aviso_clima}  


#########################################################################
# Monta las lineas de la tabla del panel de consola
#########################################################################
def tabla_panel(lista, con_colores):
   
    lineas = [f"{'ID':<6}{'UBICACION':<16}{'ESTADO':^18}  {'L/MIN':>6}  {'LITROS':>7}  OPERARIO"] #cabecera; :<6 es alinear a la izquierda en 6 huecos y :^18 centrar en 18
    for s in lista:
        texto = f"{NOMBRES[s['estado']]:^18}" #nombre del estado, centrado
        if con_colores: #en la terminal le ponemos su color, en los logs no
            texto = COLORES[s["estado"]] + texto + RESET
        lineas.append(f"{s['id']:<6}{s['ubicacion'][:15]:<16}{texto}  {s['caudal']:>6.1f}  {s['volumen']:>7.1f}  {s['operario']}") #una fila por estacion
    return lineas


#########################################################################
# Pinta el panel en la terminal
#########################################################################
def dibujar_panel(lista):

    salida = ["\033[2J\033[H" + "WM_Central · estaciones de riego (escribe una orden y pulsa Enter, o usa el panel web)", ""] #\033[2J borra la pantalla y \033[H sube el cursor arriba
    salida += tabla_panel(lista, True)
    salida += ["", "Últimos mensajes:"] + mensajes #debajo, los ultimos mensajes
    print("\n".join(salida), flush=True)


#########################################################################
# Hilo que cada segundo actualiza el estado
# Guarda en la BD los cambios de estado, manda a todos los FO la lista de
# estaciones (asi ven cuales estan disponibles y saben si la central sigue viva)
# y repinta el panel de consola
#########################################################################
def bucle_estado():
    """Se ejecuta en un hilo: cada segundo guarda los cambios de estado en la BD, avisa a los FO y muestra el panel"""
    guardados = {} #ultimo estado que hemos guardado de cada estacion
    en_terminal = sys.stdout.isatty() #True en una terminal; False en los logs o en docker sin -t
    while True:
        lista = foto()
        cambios = False
        for s in lista:
            if guardados.get(s["id"]) != s["estado"]: #solo escribimos en la BD si ha cambiado
                db.set_status(s["id"], s["estado"])
                guardados[s["id"]] = s["estado"]
                cambios = True
        k.enviar(estado.productor, k.T_ESTADOS, {"estaciones": lista}) #se lo mandamos a los FO; si deja de llegar, saben que la central se ha caido
        if en_terminal: #en la terminal redibujamos cada segundo
            dibujar_panel(lista)
        elif cambios: #en los logs solo cuando cambia algo, para no llenarlos
            print("\n".join(tabla_panel(lista, False)), flush=True)
        time.sleep(1) #una vuelta por segundo