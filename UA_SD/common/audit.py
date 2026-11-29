#Fichero del registro de auditoria, se apunta quien hace algo, desde donde lo hace y cuando lo hace.

import json
import os
import threading
from datetime import datetime, timezone


#Donde se escribe
_FICHERO = os.environ.get("WM_AUDITORIA", "auditoria.log")

#Candado para que no se mezclen las lineas de varios hilos
_lock = threading.Lock()


#Para cada evento tenemos, accion, actor, la ip de origen y el detalle por si acaso hay cualquier dato extra
def auditar(accion, actor, origen_ip="-",**detalle):
    linea={"ts":datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z"),"accion":accion,"actor":actor,"origen_ip":origen_ip,"detalle":detalle,}

    texto=json.dumps(linea,ensure_ascii=False) #no queremos que los acentos y la ñ se conviertan en formatos raros
    try: 
        with _lock:
            with open(_FICHERO,"a",encoding="utf-8") as f: #Con el "a" añadimos al final del fichero, no lo borramos
                f.write(texto+"\n")

    except OSError as e:
        print(f"[AUDITORIA] Error al escribir: {e}")
    print("[AUDITORIA] ", texto, flush=True)                #flush=True para que se vea en tiempo real 


#Devuelve los ultimos eventos (n) como lista de diccionarios, sirve apara que la API_Central pueda enseñarlos
def ultimos(n=50):
    try:
        with open(_FICHERO,  encoding="utf-8") as f:
            lineas=f.readlines()[-n:] #nos quedamos con las ultimas n lineas
    
    except FileNotFoundError:
        return [] #Si no existe el fichero devolvemos lista vacia

    eventos=[]

    for linea in lineas:
        try:
            eventos.append(json.loads(linea))

        except ValueError:
            pass #Si hay una linea a medio escribir, la ignoramos
        
    return eventos