#########################################################################
# WM_Central: la central de riego. python WM_Central.py <puerto_sockets> <kafka_ip:puerto> [puerto_web]
# Este fichero solo arranca todo. El resto está repartido por temas:
#   estado.py     lo que comparten todos: estaciones, candado, BD, mensajes y la foto de las estaciones
#   monitores.py  los sockets con los monitores: TLS, autenticación con token, mensajes cifrados
#   peticiones.py Kafka con los FO: peticiones de riego y respuestas a los operarios
#   engines.py    Kafka con los engines: órdenes cifradas y eventos del riego (inicio, litros, fin)#   ordenes.py    las órdenes de la consola y del panel web (iniciar, bloquear, restaurar...)
#   clima.py      las alertas de clima que llegan de WM_W (por API_Central)
#   paneles.py    el panel de la consola, los datos del panel web y el estado que se manda a los FO
#########################################################################

import os
import socket
import threading
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')) #para que python encuentre la carpeta common, que esta un nivel arriba

from common import kafka_utils as k
from common import tls, registro
import panel_web

from estado import CERT, CLAVE_TLS, log, cargar_estaciones
import engines, estado, monitores, ordenes, paneles, peticiones #los otros módulos de la Central 
#########################################################################
# Principal
# Lee los argumentos, carga la BD, crea los topics de kafka, arranca un hilo para
# cada tarea (peticiones, eventos, estado, panel web y consola) y se queda
# esperando monitores: a cada uno que conecta le da su propio hilo
#########################################################################
def main ():
    if len(sys.argv) not in (3, 4): #el puerto web es opcional
        print("Uso: python WM_Central.py <puerto_sockets> <kafka_ip:puerto>[puerto_web]")
        return
    puerto = int(sys.argv[1])
    estado.SERVIDOR_KAFKA = sys.argv[2]
    if len(sys.argv) == 4:
        puerto_web = int(sys.argv[3])
    else:
        puerto_web = int(os.environ.get("PORT", 8080)) #si no nos lo pasan, el de la variable PORT o el 8080

    estado.CTX = tls.contexto_servidor(CERT, CLAVE_TLS) #si faltan los certificados, la central no arranca (y lo dice)
    registro.crear_tabla() #la tabla del Registry, por si la central arranca antes que el
    cargar_estaciones() #primero lo que habia en la BD

    k.crear_topics(estado.SERVIDOR_KAFKA, [k.T_PETICIONES, k.T_TELEMETRIA, k.T_ESTADOS]) #creamos los topics que usa la central (si ya existen no pasa nada)

    estado.productor = k.crear_productor(estado.SERVIDOR_KAFKA)

    threading.Thread(target=peticiones.escuchar_peticiones, daemon=True).start() #cada cosa en su hilo para que funcionen a la vez
    threading.Thread(target=engines.escuchar_eventos, daemon=True).start()
    threading.Thread(target=paneles.bucle_estado, daemon=True).start()
    log(f"Panel web en http://localhost:{puerto_web}")
    threading.Thread(target=panel_web.arrancar, args=(puerto_web, paneles.datos_panel, ordenes.ejecutar_orden), daemon=True).start() #al panel le pasamos las funciones (sin parentesis)
    threading.Thread(target=ordenes.leer_consola, daemon=True).start()
    
    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM) #socket TCP para los monitores
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) #para poder reiniciar la central sin esperar a que se libere el puerto
    servidor.bind(("0.0.0.0", puerto)) #0.0.0.0: acepta conexiones de cualquier ordenador
    servidor.listen()
    log(f" Escuchando en el puerto {puerto}")

    while True:
        conn, addr = servidor.accept() #esperamos a que conecte un monitor
        hilo = threading.Thread(target=monitores.atender_monitor, args=(conn, addr), daemon=True) #cada monitor en su propio hilo
        hilo.start()


if __name__ == "__main__":
    main()