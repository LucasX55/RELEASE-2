# Panel web mini para FO, ENgine y Monitor


import json
import sys
import threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

mensajes = []  # Son las ultimas lineas escritas por el modulo
_candado = (
    threading.Lock()
)  # Hay que protegerlo ya que varias hilos imprimen al mismo tiempo

# Copia de la salida


class _Copia:
    def __init__(self, original):
        self.original = original
        self.trozo = ""

    def write(self, mensaje):
        self.original.write(mensaje)
        with _candado:
            self.trozo += mensaje
            while "\n" in self.trozo:
                linea, self.trozo = self.trozo.split("\n", 1)

                if linea.strip():
                    mensajes.append(linea)
                    if len(mensajes) > 60:
                        mensajes.pop(0)
        return len(mensaje)

    def flush(self):
        self.original.flush()

    def isatty(self):
        return self.original.isatty()


PAGINA = """<!doctype html><html lang="es"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>__TITULO__</title>
<style>
body{font-family:system-ui,sans-serif;margin:16px;background:#f4f6f8;color:#1d2330}
h1{font-size:20px;margin:0 0 12px}
.caja{background:#fff;border:1px solid #d8dde3;border-radius:8px;padding:12px;margin-bottom:12px}
table{border-collapse:collapse;width:100%}td,th{border-bottom:1px solid #e3e7eb;padding:5px 8px;text-align:left;font-size:14px}
form{display:flex;flex-wrap:wrap;gap:8px;align-items:end;margin:6px 0}
label{display:flex;flex-direction:column;font-size:12px;color:#556}
input,select{padding:6px;border:1px solid #b8c0c8;border-radius:5px;min-width:90px}
button{padding:7px 14px;border:0;border-radius:5px;background:#1f6feb;color:#fff;cursor:pointer}
button.peligro{background:#c62828}#respuesta{font-weight:600;margin:6px 0;min-height:1.2em}
#log{background:#14181f;color:#dfe6ee;font:12px monospace;white-space:pre-wrap;padding:8px;border-radius:6px;max-height:260px;overflow:auto}
.DISPONIBLE{background:#c8e6c9}.REGANDO{background:#a5d6a7;animation:p 1s infinite}.FUGA{background:#ef9a9a}
.FUERA{background:#ffcc80}.DESCONECTADA{background:#e0e0e0}@keyframes p{50%{opacity:.45}}
</style></head><body>
<h1>__TITULO__</h1>
<div class="caja"><b>Estado</b><div id="estado">cargando...</div></div>
<div class="caja"><b>Acciones</b><div id="acciones"></div><div id="respuesta"></div></div>
<div class="caja"><b>Mensajes</b><div id="log"></div></div>
<script>
function esc(t){return String(t??"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]))}
function tabla(v){
  if(Array.isArray(v)){ if(!v.length) return "<i>nada</i>";
    const cols=Object.keys(v[0]); let h="<table><tr>"+cols.map(c=>"<th>"+esc(c)+"</th>").join("")+"</tr>";
    for(const f of v){const cl=String(f.estado||"").split(" ")[0]; h+="<tr class='"+cl+"'>"+cols.map(c=>"<td>"+esc(f[c])+"</td>").join("")+"</tr>";}
    return h+"</table>";}
  let h="<table>"; for(const k in v){ const x=v[k]; h+="<tr><th>"+esc(k)+"</th><td>"+(typeof x==="object"&&x!==null?tabla(x):esc(x))+"</td></tr>";} return h+"</table>";}
let pintado=false;
async function refrescar(){
  try{ const d=await (await fetch("datos")).json();
    document.getElementById("estado").innerHTML=tabla(d.estado);
    const log=document.getElementById("log"); const abajo=log.scrollTop+log.clientHeight>=log.scrollHeight-5;
    log.textContent=d.mensajes.join("\\n"); if(abajo) log.scrollTop=log.scrollHeight;
    if(!pintado){pintar(d.acciones);pintado=true;} else {opciones(d.acciones);}
  }catch(e){document.getElementById("estado").innerHTML="<b style='color:#c62828'>El módulo no responde</b>";}
}
function pintar(acciones){
  const cont=document.getElementById("acciones"); cont.innerHTML="";
  for(const a of acciones){
    const f=document.createElement("form"); f.dataset.id=a.id;
    for(const c of a.campos){
      const l=document.createElement("label"); l.textContent=c.texto;
      const e=c.opciones?document.createElement("select"):document.createElement("input");
      e.name=c.nombre; if(!c.opciones){e.value=c.defecto??""; e.placeholder=c.ayuda??"";}
      l.appendChild(e); f.appendChild(l);}
    const b=document.createElement("button"); b.textContent=a.texto; if(a.peligro) b.className="peligro"; f.appendChild(b);
    f.onsubmit=async ev=>{ev.preventDefault(); const datos={}; for(const e of f.elements){ if(e.name) datos[e.name]=e.value; }
      const r=await fetch("accion/"+a.id,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(datos)});
      document.getElementById("respuesta").textContent=await r.text(); refrescar();};
    cont.appendChild(f);}
  opciones(acciones);
}
function opciones(acciones){
  for(const a of acciones) for(const c of a.campos) if(c.opciones){
    const e=document.querySelector("form[data-id='"+a.id+"'] [name='"+c.nombre+"']"); const antes=e.value;
    e.innerHTML=c.opciones.map(o=>"<option>"+esc(o)+"</option>").join(""); if(c.opciones.includes(antes)) e.value=antes;}
}
setInterval(refrescar,1000); refrescar();
</script></body></html>"""


# clase accion (Basicamente es un boton con sus campos)
class Accion:
    def __init__(self, id, texto, funcion, campos=(), peligro=False):
        self.id, self.texto, self.funcion, self.campos, self.peligro = (
            id,
            texto,
            funcion,
            campos,
            peligro,
        )

    def describir(self):
        lista = []
        for c in self.campos:
            nombre, texto, extra = (list(c) + [""])[:3]
            campo = {"nombre": nombre, "texto": texto}

            if callable(extra):
                campo["opciones"] = list(extra())

            else:
                campo["defecto"] = extra

            lista.append(campo)

        return {
            "id": self.id,
            "texto": self.texto,
            "campos": lista,
            "peligro": self.peligro,
        }


# Arranca el panel en un hilo aparte y copia la salida del modulo


def arrancar(puerto, titulo, estado, acciones):
    sys.stdout = _Copia(sys.stdout)
    por_id = {
        a.id: a for a in acciones
    }  # Esto nos sirve para encontrar la accion por su id dentro de la URL

    class Manejador(BaseHTTPRequestHandler):
        def _responder(self, codigo, cuerpo, tipo):
            datos = cuerpo.encode("utf-8")
            self.send_response(codigo)
            self.send_header("Content-Type", tipo)
            self.send_header("Content-Length", str(len(datos)))
            self.end_headers()
            self.wfile.write(datos)

        def do_GET(self):
            if self.path == "/datos":
                try:
                    actual = estado()

                except Exception as e:
                    actual = {"error": str(e)}

                with _candado:
                    lineas = list(mensajes)

                cuerpo = json.dumps(
                    {
                        "estado": actual,
                        "mensajes": lineas,
                        "acciones": [a.describir() for a in acciones],
                    }
                )

                self._responder(200, cuerpo, "application/json")

            else:
                self._responder(
                    200,
                    PAGINA.replace("__TITULO__", titulo),
                    "text/html; charset=utf-8",
                )

        def do_POST(self):
            accion = por_id.get(self.path.rsplit("/", 1)[-1])

            if accion is None:
                return self._responder(
                    404, "Accion no encontrada", "text/plain; charset=utf-8"
                )

            largo = int(self.headers.get("Content-Length", 0))

            try:
                datos = json.loads(self.rfile.read(largo) or b"{}")
                texto = accion.funcion(datos) or "Hecho"

            except Exception as e:
                texto = f"Error: {e}"

            self._responder(200, texto, "text/plain; charset=utf-8")

        def log_message(self, *args):
            pass

    serv = ThreadingHTTPServer(("0.0.0.0", int(puerto)), Manejador)
    threading.Thread(target=serv.serve_forever, daemon=True).start()

    print(f"Panel con botones en http://localhost:{puerto}")
