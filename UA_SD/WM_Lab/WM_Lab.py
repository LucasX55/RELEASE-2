#########################################################################
# WM_Lab: panel del PC del laboratorio (Fase 0)
# Se ejecuta en el propio PC (NO en docker) y maneja los contenedores con el comando docker:
#   - añadir estaciones y operarios con un boton, aunque el sistema ya este en marcha
#     (elige solo el siguiente numero libre mirando la Central y este PC)
#   - si una estacion ya existe, no da error de docker: cambia su ubicacion o la vuelve a levantar
#   - tirar (kill), parar, levantar y borrar cualquier contenedor: para las pruebas de caidas
#   - enlace al panel con botones de cada FO, Monitor y Engine
# Uso: python3 WM_Lab/WM_Lab.py <ip_central> [puerto_web]      (abre http://localhost:9000)
# Variables opcionales: WM_PUERTO_CENTRAL (5050), WM_PUERTO_KAFKA (9092), WM_PUERTO_WEB_CENTRAL (8080)
#########################################################################
import json
import os
import re
import subprocess
import sys
import urllib.request
import socket
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

CARPETA = os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)  # raiz del repo (donde esta el Dockerfile)
IMAGEN = "wm"
RED = "wm"
PUERTO_MONITOR = (
    6001  # puerto interno del monitor (cada contenedor tiene su red: puede repetirse)
)
PRIMER_PUERTO_PANEL = 20001  # los paneles de los contenedores se publican en 20001, 20002... (solo en este PC)
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,20}$")


# Ip del pc
def ip_pc():
    if os.environ.get("WM_IP"):
        return os.environ["WM_IP"]

    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]

    except OSError:
        return "127.0.0.1"

    finally:
        s.close()


def docker(*args):
    """Ejecuta un comando docker (lista de argumentos, sin shell) y devuelve (ok, texto)."""
    r = subprocess.run(["docker", *args], capture_output=True, text=True)
    return r.returncode == 0, (r.stdout + r.stderr).strip()


#########################################################################
# Lo que ya hay: contenedores de este PC (por sus etiquetas) y lo que sabe la Central
#########################################################################
def contenedores():
    ok, texto = docker(
        "ps", "-a", "--filter", "label=wm.tipo", "--format", "{{json .}}"
    )
    lista = []
    for linea in texto.splitlines() if ok else []:
        c = json.loads(linea)
        etiquetas = dict(
            e.split("=", 1) for e in c.get("Labels", "").split(",") if "=" in e
        )
        lista.append(
            {
                "nombre": c["Names"],
                "tipo": etiquetas.get("wm.tipo"),
                "id": etiquetas.get("wm.id"),
                "panel": etiquetas.get("wm.panel"),
                "estado": c["State"],
                "detalle": c["Status"],
            }
        )
    return sorted(
        lista,
        key=lambda c: (c["tipo"] != "fo", len(c["id"] or ""), c["id"] or "", c["tipo"]),
    )


def central():
    """Estaciones y operarios que conoce la Central (por su panel web). Si no responde, listas vacias."""
    try:
        with urllib.request.urlopen(f"http://{IP}:{PUERTO_WEB}/estado", timeout=3) as r:
            return json.load(r)
    except Exception:
        return {"estaciones": [], "operarios": []}


def orden_central(texto):
    req = urllib.request.Request(
        f"http://{IP}:{PUERTO_WEB}/orden", data=texto.encode(), method="POST"
    )
    urllib.request.urlopen(req, timeout=5)


def siguiente_numero(prefijo, ids):
    """Siguiente numero libre: ids = ["ST1", "ST7", "lucas"] -> 8"""
    numeros = [
        int(i[len(prefijo) :])
        for i in ids
        if i.upper().startswith(prefijo) and i[len(prefijo) :].isdigit()
    ]
    return max(numeros, default=0) + 1


def puerto_libre():
    usados = {int(c["panel"]) for c in contenedores() if c["panel"]}
    p = PRIMER_PUERTO_PANEL
    while p in usados:
        p += 1
    return p


def preparar():
    """Imagen y red de docker; solo se construye la imagen si no existe."""
    docker("network", "create", RED)
    if not docker("image", "inspect", IMAGEN)[0]:
        ok, texto = docker("build", "-t", IMAGEN, CARPETA)
        if not ok:
            raise RuntimeError("No se pudo construir la imagen: " + texto[-300:])


def lanzar(tipo, id_, comando, entorno=()):
    # Variables extra para el contenedor
    puerto = puerto_libre()
    nombre = f"{tipo}-{id_.lower()}"
    extra = []

    for variable in entorno:
        extra += ["-e", variable]

    ok, texto = docker(
        "run",
        "-dit",
        "--name",
        nombre,
        "--network",
        RED,
        "--label",
        f"wm.tipo={tipo}",
        "--label",
        f"wm.id={id_}",
        "--label",
        f"wm.panel={puerto}",
        "-e",
        "WM_PANEL=8000",
        *extra,
        "-p",
        f"127.0.0.1:{puerto}:8000",
        IMAGEN,
        *comando,
    )
    if not ok:
        raise RuntimeError(texto[-300:])
    return nombre


#########################################################################
# Acciones
#########################################################################
def estacion(id_, ubicacion, caudal, auto=True):
    """Lanza una estacion (monitor + engine). Si ya existe, no falla: explica que pasa."""
    if not ID_VALIDO.match(id_):
        return f"Id no válido: {id_}"
    locales = {c["nombre"]: c for c in contenedores()}
    monitor = locales.get(f"monitor-{id_.lower()}")
    if monitor:  # ya existe en este PC
        parados = [
            n
            for n in (monitor["nombre"], f"engine-{id_.lower()}")
            if n in locales and locales[n]["estado"] != "running"
        ]
        if parados:  # si alguna parte estaba caida, la levantamos
            docker("start", *parados)
            return f"{id_} ya existía en este PC: he vuelto a levantar {', '.join(parados)}"
        try:  # en marcha: solo cambiamos su ubicacion con su panel
            datos = json.dumps({"ubicacion": ubicacion}).encode()
            req = urllib.request.Request(
                f"http://127.0.0.1:{monitor['panel']}/accion/ubicacion",
                data=datos,
                method="POST",
            )
            return (
                f"{id_} ya existe en este PC: "
                + urllib.request.urlopen(req, timeout=5).read().decode()
            )
        except Exception as e:
            return f"{id_} ya existe en este PC, pero su panel no responde ({e})"
    en_central = {s["id"]: s for s in central()["estaciones"]}
    if id_ in en_central and en_central[id_]["estado"] != "DESCONECTADA":
        return f"{id_} ya existe y está conectada desde otro PC: elige otro id"
    preparar()
    lanzar(
        "monitor",
        id_,
        [
            "python",
            "WM_WS/WM_WS_M.py",
            str(PUERTO_MONITOR),
            IP,
            str(PUERTO_CENTRAL),
            id_,
            ubicacion,
            f"https://{IP}:{PUERTO_REGISTRY}",
        ],
        ["WM_AUTO=1"] if auto else [],
    )
    lanzar(
        "engine",
        id_,
        [
            "python",
            "WM_WS/WM_WS_E.py",
            IP,
            str(PUERTO_KAFKA),
            f"monitor-{id_.lower()}",
            str(PUERTO_MONITOR),
            id_,
            str(caudal),
        ],
    )
    if id_ in en_central:
        return f"{id_} ya existía en la Central (desconectada): vuelve a estar en marcha en '{ubicacion}'"
    return f"Lanzada {id_} en '{ubicacion}' a {caudal} L/min"


def estaciones(cuantas, ubicacion, caudal, auto=True):
    ids = [s["id"] for s in central()["estaciones"]] + [
        c["id"] for c in contenedores() if c["tipo"] == "monitor"
    ]
    n = siguiente_numero("ST", ids)
    return "\n".join(
        estacion(f"ST{i}", f"{ubicacion} {i}", caudal, auto)
        for i in range(n, n + cuantas)
    )


def operario(id_, nombre=""):
    if not ID_VALIDO.match(id_):
        return f"Id no válido: {id_}"
    locales = {c["nombre"]: c for c in contenedores()}
    fo = locales.get(f"fo-{id_.lower()}")
    if fo:
        if fo["estado"] != "running":
            docker("start", fo["nombre"])
            return f"{id_} ya existía en este PC: lo he vuelto a levantar"
        return f"{id_} ya está en marcha en este PC"
    orden_central(
        f"alta {id_} {nombre or id_}"
    )  # primero el alta en la Central (si ya estaba, no pasa nada)
    preparar()
    lanzar(
        "fo",
        id_,
        ["python", "WM_FO/WM_FO.py", IP, str(PUERTO_KAFKA), id_],
        [f"WM_IP={IP_PC}"],
    )
    return f"Operario {id_} dado de alta y lanzado"


def operarios(cuantos):
    ids = [o["id"] for o in central().get("operarios", [])] + [
        c["id"] for c in contenedores() if c["tipo"] == "fo"
    ]
    n = siguiente_numero("OP", ids)
    return "\n".join(operario(f"OP{i}", f"Operario {i}") for i in range(n, n + cuantos))


# Oficina meteorologica del ordenador, las variables se escriben en el panel y pasan al contenedor
def wm_w(clave_owm, clave_api):
    if any(c["tipo"] == "wmw" for c in contenedores()):
        return "WM_W ya esta lanzado en este PC: abrero desde la tabla"

    if not clave_owm or not clave_api:
        return "Hacen falta la API key de OpenWeather y la WM_API_KEY de API_Central"

    preparar()

    lanzar(
        "wmw",
        "W",
        ["python", "WM_W/WM_W.py", f"https://{IP}:{PUERTO_API}"],
        [f"WM_OWM_KEY={clave_owm}", f"WM_API_KEY={clave_api}"],
    )

    return "WM_W lanzado"


def contenedor(nombre, que):
    if nombre not in {c["nombre"] for c in contenedores()}:
        return "No existe ese contenedor"
    comandos = {
        "tirar": ["kill"],
        "parar": ["stop", "-t", "2"],
        "levantar": ["start"],
        "borrar": ["rm", "-f"],
    }
    ok, texto = docker(*comandos[que], nombre)
    return f"{nombre}: {que} -> {'hecho' if ok else texto}"


def borrar_todo():
    for c in contenedores():
        docker("rm", "-f", c["nombre"])
    return "Borrados todos los contenedores de WaterManagement de este PC"


def reconstruir():
    ok, texto = docker("build", "-t", IMAGEN, CARPETA)
    return (
        "Imagen reconstruida (los contenedores nuevos usarán el código nuevo)"
        if ok
        else texto[-400:]
    )


PAGINA = """<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>WM_Lab</title><style>
body{font-family:system-ui,sans-serif;margin:16px;background:#f4f6f8;color:#1d2330}h1{font-size:22px;margin:0 0 4px}
.caja{background:#fff;border:1px solid #d8dde3;border-radius:8px;padding:12px;margin-bottom:12px;overflow-x:auto}
.fila{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:6px 0}input{padding:5px;border:1px solid #b8c0c8;border-radius:5px;width:90px}
button{padding:6px 11px;border:0;border-radius:5px;background:#1f6feb;color:#fff;cursor:pointer;margin:1px}
button.gris{background:#6b7280}button.rojo{background:#c62828}button.naranja{background:#ef6c00}
table{border-collapse:collapse;width:100%}td,th{border-bottom:1px solid #e3e7eb;padding:5px 8px;text-align:left;font-size:14px;white-space:nowrap}
.running{color:#2e7d32;font-weight:600}.exited{color:#c62828;font-weight:600}#resp{white-space:pre-wrap;font-weight:600;min-height:1.2em}
</style></head><body>
<h1>WM_Lab · este PC</h1><p>Central: <a href="http://__IP__:__WEB__" target="_blank">http://__IP__:__WEB__</a></p>
<div class="caja"><b>Añadir</b>
<div class="fila">Estaciones <input id="n_st" value="2"> ubicación <input id="ubic" value="Jardin" style="width:110px"> caudal L/min <input id="caudal" value="10">
<button onclick="hacer('estaciones',{cuantas:v('n_st'),ubicacion:v('ubic'),caudal:v('caudal'),auto:c('auto')})">Añadir estaciones</button>
<label><input type="checkbox" id="auto" checked style="width:auto"> alta y autenticación automáticas</label></div>
<div class="fila">Estación concreta <input id="st_id" placeholder="ST3"> ubicación <input id="st_ubic" placeholder="Parque Norte" style="width:130px">
<button onclick="hacer('estacion',{id:v('st_id'),ubicacion:v('st_ubic'),caudal:v('caudal'),auto:c('auto')})">Lanzar / cambiar ubicación</button></div>
<div class="fila">Operarios <input id="n_op" value="2"> <button onclick="hacer('operarios',{cuantos:v('n_op')})">Añadir operarios</button>
 o uno concreto <input id="op_id" placeholder="lucas"> <button onclick="hacer('operario',{id:v('op_id')})">Añadir</button></div>
<div class="fila">WM_W (solo en el PC 1) · API key OpenWeather <input id="k_owm" type="password" style="width:150px">
 WM_API_KEY <input id="k_api" type="password" style="width:150px">
 <button onclick="hacer('wmw',{owm:v('k_owm'),api:v('k_api')})">Lanzar WM_W</button></div>
<div id="resp"></div></div>
<div class="caja"><b>Contenedores de este PC</b>
<div class="fila"><button class="gris" onclick="hacer('reconstruir',{})">Reconstruir imagen</button>
<button class="rojo" onclick="if(confirm('¿Borrar todos los contenedores de este PC?'))hacer('borrar_todo',{})">Borrar todo</button></div>
<table><thead><tr><th>Contenedor</th><th>Estado</th><th>Panel</th><th>Caídas y recuperación</th></tr></thead><tbody id="lista"></tbody></table></div>
<script>
function v(id){return document.getElementById(id).value.trim()}
function c(id){return document.getElementById(id).checked}
function esc(t){return String(t??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]))}
async function hacer(que,datos){document.getElementById("resp").textContent="...";
 const r=await fetch("accion/"+que,{method:"POST",body:JSON.stringify(datos)});document.getElementById("resp").textContent=await r.text();lista();}
function b(t,n,q,c){return "<button class='"+(c||"")+"' onclick=\\"hacer('contenedor',{nombre:'"+n+"',que:'"+q+"'})\\">"+t+"</button>"}
async function lista(){const l=await (await fetch("lista")).json();
 document.getElementById("lista").innerHTML=l.map(c=>{const n=esc(c.nombre);return "<tr><td>"+n+"</td><td class='"+esc(c.estado)+"'>"+esc(c.detalle)+"</td><td>"+
 (c.estado=="running"&&c.panel?"<a target='_blank' href='http://localhost:"+esc(c.panel)+"'>abrir panel</a>":"")+"</td><td>"+
 b("Tirar (kill)",n,"tirar","rojo")+b("Parar",n,"parar","naranja")+b("Levantar",n,"levantar")+b("Borrar",n,"borrar","gris")+"</td></tr>"}).join("")||"<tr><td colspan=4><i>Nada lanzado en este PC</i></td></tr>";}
setInterval(lista,2000);lista();
</script></body></html>"""


class Manejador(BaseHTTPRequestHandler):
    def _responder(self, codigo, cuerpo, tipo="text/plain; charset=utf-8"):
        datos = cuerpo.encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", tipo)
        self.send_header("Content-Length", str(len(datos)))
        self.end_headers()
        self.wfile.write(datos)

    def do_GET(self):
        if self.path == "/lista":
            return self._responder(200, json.dumps(contenedores()), "application/json")
        pagina = PAGINA.replace("__IP__", IP).replace("__WEB__", str(PUERTO_WEB))
        self._responder(200, pagina, "text/html; charset=utf-8")

    def do_POST(self):
        que = self.path.rsplit("/", 1)[-1]
        d = json.loads(
            self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}"
        )
        try:
            if que == "estaciones":
                texto = estaciones(
                    int(d["cuantas"]),
                    d.get("ubicacion") or "Jardin",
                    float(d.get("caudal") or 10),
                    d.get("auto", True),
                )
            elif que == "estacion":
                texto = estacion(
                    d["id"],
                    d.get("ubicacion") or f"Jardin {d['id']}",
                    float(d.get("caudal") or 10),
                    d.get("auto", True),
                )
            elif que == "operarios":
                texto = operarios(int(d["cuantos"]))
            elif que == "operario":
                texto = operario(d["id"])

            elif que == "wmw":
                texto = wm_w(d.get("owm", "").strip(), d.get("api", "").strip())

            elif que == "contenedor":
                texto = contenedor(d["nombre"], d["que"])
            elif que == "borrar_todo":
                texto = borrar_todo()
            elif que == "reconstruir":
                texto = reconstruir()
            else:
                texto = "Acción desconocida"
        except Exception as e:
            texto = f"Error: {e}"
        self._responder(200, texto)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        print("Uso: python3 WM_Lab/WM_Lab.py <ip_central> [puerto_web]")
        sys.exit(1)
    IP = sys.argv[1]
    PUERTO = int(sys.argv[2]) if len(sys.argv) == 3 else 9000
    PUERTO_CENTRAL = int(os.environ.get("WM_PUERTO_CENTRAL", 5050))
    PUERTO_KAFKA = int(os.environ.get("WM_PUERTO_KAFKA", 9092))
    PUERTO_WEB = int(os.environ.get("WM_PUERTO_WEB_CENTRAL", 8080))
    PUERTO_REGISTRY = int(os.environ.get("WM_PUERTO_REGISTRY", 5000))
    PUERTO_API = int(os.environ.get("WM_PUERTO_API", 5001))
    IP_PC = ip_pc()

    print(f"WM_Lab en http://localhost:{PUERTO}  (Central {IP})")
    ThreadingHTTPServer(("127.0.0.1", PUERTO), Manejador).serve_forever()
