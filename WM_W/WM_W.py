# Uso de la oficina meteorologica: python WM_W.py <url_api_central> [ciudades.txt]

from concurrent.futures import thread
import os
import sys
import threading
import time
import requests

PERIODO= float(os.environ.get("WM_PERIODO",4))          #Segundos entre las consultas
MAX_LLAMADAS=int(os.environ.get("WM_MAX_LLAMADAS",4))   
OWM_KEY = os.environ.get("WM_OWM_KEY", "")              #API de OpenWeather
API_KEY = os.environ.get("WM_API_KEY", "")              #Key para escribir en la API_Central
OWM_URL = os.environ.get("WM_OWM_URL", "https://api.openweathermap.org/data/2.5/weather")   
CERT= os.environ.get("WM_CERT", "certs/cert.pem")   #Certificado publico 
LLUVIA= {"Rain", "Drizzle", "Thunderstorm"}         #Tanto la lluvia, las tormentas y las lloviznas, cuentan como lluvia

ciudades={}             #id de la estacion -> te envia la ciudad
alerta={}               #id de estacion -> envia True si hay alerta confirmada
cache={}                #cache
lock=threading.Lock()   #El menu y el ciclo usan las ciudades a la vez
turno=0                 #Rotar las ciudades si hay mas del maximo de llamadas


#Lee ciudades.txt y lo cargara en "ciudades"
def carga_fichero(ruta):
    nuevas={}
    with open(ruta,encoding="utf-8") as f:
        for linea in f:
            linea= linea.strip()
            if linea and not linea.startswith("#") and "," in linea:
                st,ciudad=linea.split(",",1)        #Con el split parte solo por la primera coma, por lo que asi la ciudad puede llevar comas
                nuevas[st.strip()]=ciudad.strip()   

    with lock:  
        ciudades.clear()
        ciudades.update(nuevas)


#Llamada a OpenWeather, si falla devuelve None
def consultar(ciudad):
    try:
        #la libreria construye la URL y escapa espacios y tildes
        r=requests.get(OWM_URL,params={"q":ciudad, "appid": OWM_KEY}, timeout=3)
        if r.status_code != 200:
            #401 = clave no válida o no activa, 404 = ciudad no encontradam 429 = demasiadas llamadas
            print(f"[WM_W] OpenWeather {r.status_code} para '{ciudad}': {r.text[:80]}")
            return None
        j=r.json()
        return {"temp_c": round(j["main"]["temp"] - 273.15, 1), "condicion": j["weather"][0]["main"]} # Como OpenWeather nos da la temperatura en Kelvins hay que pasarla a *C

    except(requests.RequestException, KeyError, ValueError) as e:
        print(f"[WM_W] Error consultando '{ciudad}': {e}")
        return None


#Llamada REST a la API_Central, si sale bien devuelve true y en caso contrario Flase
def api(metodo,ruta,cuerpo=None):
    try:
        r=requests.request(metodo, API +ruta,json=cuerpo, headers={"X-API-Key":API_KEY},timeout=3,verify=CERT if API.startswith("https") else True,)

        if r.status_code >= 400:
            print(f"[WM_W] API_Central {metodo} {ruta} -> {r.status_code} {r.text[:80]}")

        return r.status_code < 400

    except requests.RequestException:
        print("[WM_W] Imposible conectar con la API_Central")
        return False


#Vuelta completa, se consulta OpenWeather y para cada estacion manda la lectura y avisa si ha cambiado el estado

    

#Menu por teclado 
def menu():
    print("Ordenes: ciudad <ST> <ciudad> | quitar <ST> | listar | salir")

    while True:
        try:
            p=input("WM_W> ").split(maxsplit=2) #Parte como mucho en tres, asi tenemos en cuenta casos con ciudades con mas de una palabra

        except EOFError:
            return

        if not p:
            continue
        o=p[0].lower()

        if o=="ciudad" and len(p)==3:
            with lock:
                ciudades[p[1]]= p[2]
            print(f"{p[1]} -> {p[2]}")

        elif o=="quitar" and len(p)==2:
            with lock:
                ciudades.pop(p[1], None)

        elif o=="listar":
            print(ciudades,alerta)

        elif o =="salir":
            return 


#Main
if __name__ == "__main__":
    if len(sys.argv) != (2,3):
        print("Uso: python WM_W.py <url_api_central> [ciudades.txt]")
        sys.exit(1)

    if not OWM_KEY:
        print("Falta la variable de la API ket de OpenWeather -> WM_OWM_KEY")
        sys.exit(1)

    API= sys.argv[1].rstrip("/") #URL de la API_Central

    threading.Thread(target=bucle, args=(sys.argv[2] if len(sys.argv) == 3 else None,), daemon=True).start()
    menu()