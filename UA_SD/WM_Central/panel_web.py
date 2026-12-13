import json #para pasar los datos a texto JSON, que es lo que entiende el navegador
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler #servidor web sencillo que ya viene con python

#########################################################################
# Panel web de la Central, ahora con botones (Fase 0)
# La pagina pide los datos cada segundo a /estado y los pinta: estaciones (con un boton por accion
# en cada fila), operarios, historico de riegos y mensajes. Cada boton manda a /orden la MISMA
# orden de texto que se podria escribir en la consola ("iniciar ST1 30 15", "bloquear ST2"...):
# asi la Central sigue teniendo una sola funcion, ejecutar_orden, para la consola y para la web.
# Si la central no contesta, enseña en rojo "Imposible conectar con WM_Central" hasta que vuelve.
#########################################################################
PAGINA = """<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>WM_Central</title>
<style>
  body { font-family: system-ui, sans-serif; margin: 16px; background: #f4f6f8; color: #1d2330; }
  h1 { font-size: 22px; margin: 0 0 8px; } h2 { font-size: 16px; margin: 0 0 8px; }
  .caja { background: #fff; border: 1px solid #d8dde3; border-radius: 8px; padding: 12px; margin-bottom: 12px; overflow-x: auto; }
  table { border-collapse: collapse; width: 100%; }
  th, td { border-bottom: 1px solid #e3e7eb; padding: 5px 8px; text-align: left; font-size: 14px; white-space: nowrap; }
  .DISPONIBLE { background: #4caf50; color: #fff; }
  .REGANDO { background: #4caf50; color: #fff; animation: parpadeo 1s infinite; }
  .FUGA { background: #e53935; color: white; }
  .FUERA { background: #fb8c00; }
  .DESCONECTADA { background: #9e9e9e; color: #fff; }
  .SIN { background: #8e24aa; color: #fff; } .CLIMA { background: #1e88e5; color: #fff; }
  .ERROR { background: #6d4c41; color: #fff; }
  @keyframes parpadeo { 50% { opacity: 0.35; } }
  button { padding: 5px 10px; border: 0; border-radius: 5px; background: #1f6feb; color: #fff; cursor: pointer; margin: 1px; }
  button.gris { background: #6b7280; } button.rojo { background: #c62828; } button.naranja { background: #ef6c00; }
  input { padding: 5px; border: 1px solid #b8c0c8; border-radius: 5px; width: 80px; }
  .fila { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; margin: 4px 0; }
  #mensajes { background: #14181f; color: #dfe6ee; padding: 10px; white-space: pre-wrap; font: 12px monospace; max-height: 260px; overflow: auto; border-radius: 6px; }
  #aviso { color: #e53935; font-weight: bold; }
</style>
</head>
<body>
<h1>WM_Central</h1>
<p id="aviso"></p>

<div class="caja">
  <h2>Riego</h2>
  <div class="fila">
    Segundos <input id="seg" value="30" title="0 = sin límite">
    Caudal L/min <input id="caudal" value="" placeholder="el de la estación">
    <button onclick="todas('iniciar')">Regar todas</button>
    <button class="gris" onclick="todas('parar')">Parar todas</button>
    <button class="naranja" onclick="todas('bloquear')">Bloquear todas</button>
    <button onclick="todas('activar')">Activar todas</button>
  </div>
  <table>
    <thead><tr><th>ID</th><th>Ubicación</th><th>Estado</th><th>Registro</th><th>Token</th><th>Clave</th><th>Clima</th><th>L/min</th><th>Litros</th><th>Operario</th><th>Acciones</th></tr></thead>
    <tbody id="filas"></tbody>
  </table>
</div>

<div class="caja">
  <h2>Operarios</h2>
  <div class="fila">
    <button onclick="nuevoOperario()">Añadir el siguiente operario</button>
    ID <input id="op_id" placeholder="OP7"> Nombre <input id="op_nombre" placeholder="Lucas" style="width:120px">
    <button onclick="altaOperario()">Dar de alta</button>
  </div>
  <table><thead><tr><th>ID</th><th>Nombre</th><th>Regando en</th><th></th></tr></thead><tbody id="operarios"></tbody></table>
</div>

<div class="caja">
  <h2>Histórico de riegos (últimos 30)</h2>
  <table><thead><tr><th>#</th><th>Estación</th><th>Quién</th><th>Inicio (UTC)</th><th>Segundos</th><th>Litros</th><th>Motivo</th></tr></thead>
  <tbody id="historico"></tbody></table>
</div>

<div class="caja">
  <h2>Mensajes</h2>
  <form id="formulario" class="fila">
    <input id="orden" style="width:420px" placeholder="orden a mano: iniciar ST1 30 15 / borrar ST9 / baja OP3">
    <button>Enviar orden</button>
  </form>
  <div id="mensajes"></div>
</div>

<script>
const NOMBRES = {"DISPONIBLE": "Disponible (Available)", "REGANDO": "Regando (Watering)", "FUGA": "Fuga (Leak)",
                 "FUERA DE SERVICIO": "Out of Service", "DESCONECTADA": "Desconectada (Disconnected)",
                 "SIN CLAVE": "Sin clave (Out of Service)", "FUERA DE SERVICIO (CLIMA ADVERSO)": "Clima adverso (Out of Service)",
                 "ERROR DE CLAVE": "Error de clave (Out of Service)"};
let datos = {estaciones: [], operarios: []};
function esc(t) { return String(t ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
async function orden(texto) { await fetch("orden", { method: "POST", body: texto }); refrescar(); }
function riego() { const s = document.getElementById("seg").value.trim() || "0"; const c = document.getElementById("caudal").value.trim(); return s + (c ? " " + c : ""); }
function todas(o) { orden(o == "iniciar" ? "iniciar todas " + riego() : o + " todas"); }
function boton(texto, ord, clase) { return "<button class='" + (clase || "") + "' onclick=\\"orden('" + ord + "')\\">" + texto + "</button>"; }
function nuevoOperario() {
  let n = 0; for (const o of datos.operarios) { const m = /^OP(\\d+)$/.exec(o.id); if (m) n = Math.max(n, +m[1]); }
  orden("alta OP" + (n + 1) + " Operario " + (n + 1));
}
function altaOperario() {
  const id = document.getElementById("op_id").value.trim(); if (!id) return;
  orden("alta " + id + " " + document.getElementById("op_nombre").value.trim());
  document.getElementById("op_id").value = ""; document.getElementById("op_nombre").value = "";
}
async function refrescar() {
  try {
    datos = await (await fetch("estado")).json();
    document.getElementById("aviso").textContent = datos.clima_error || "";   // si WM_W no llega a OpenWeather, se ve arriba en rojo
  } catch (e) {
    document.getElementById("aviso").textContent = "Imposible conectar con WM_Central";
    return;
  }
  let html = "";
  for (const s of datos.estaciones) {
    const clase = s.estado.includes("CLIMA") ? "CLIMA" : s.estado.split(" ")[0]; //el de clima tambien empieza por FUERA, pero va en azul
    const id = esc(s.id);
    let acciones = "<button onclick=\\"orden('iniciar " + id + " ' + riego())\\">Regar</button>" + boton("Parar", "parar " + id, "gris");
    acciones += s.estado == "FUERA DE SERVICIO" ? boton("Activar", "activar " + id) : boton("Bloquear", "bloquear " + id, "naranja");
    if (s.clave) acciones += boton("Restaurar claves", "restaurar " + id, "rojo");
    if (s.estado == "DESCONECTADA") acciones += boton("Borrar", "borrar " + id, "rojo");
    html += "<tr><td>" + id + "</td><td>" + esc(s.ubicacion + (s.ciudad ? " / " + s.ciudad : "")) + "</td><td class='" + clase + "'>" + NOMBRES[s.estado] +
            "</td><td>" + (s.registrada ? "sí" : "no") + "</td><td>" + esc(s.token) + "</td><td>" + (s.clave ? "sí" : "no") + "</td><td>" + esc(s.alerta) + "</td><td>" + s.caudal + "</td><td>" + s.volumen + "</td><td>" + esc(s.operario) + "</td><td>" + acciones + "</td></tr>";
  }
  document.getElementById("filas").innerHTML = html || "<tr><td colspan=11><i>Aún no hay estaciones</i></td></tr>";
  document.getElementById("operarios").innerHTML = datos.operarios.map(o =>
    "<tr><td>" + esc(o.id) + "</td><td>" + esc(o.nombre) + "</td><td>" + esc(o.regando) + "</td><td>" + boton("Dar de baja", "baja " + esc(o.id), "rojo") + "</td></tr>").join("")
    || "<tr><td colspan=4><i>Ninguno dado de alta</i></td></tr>";
  document.getElementById("historico").innerHTML = datos.historico.map(r =>
    "<tr><td>" + r.id + "</td><td>" + esc(r.station) + "</td><td>" + esc(r.operator) + "</td><td>" + esc(r.started_at) + "</td><td>" + r.duration_s +
    "</td><td>" + r.volume_l + "</td><td>" + esc(r.reason) + "</td></tr>").join("");
  const caja = document.getElementById("mensajes");
  const abajo = caja.scrollTop + caja.clientHeight >= caja.scrollHeight - 5;
  caja.textContent = datos.mensajes.join("\\n");
  if (abajo) caja.scrollTop = caja.scrollHeight;
}
document.getElementById("formulario").onsubmit = async function (e) {
  e.preventDefault();
  const campo = document.getElementById("orden");
  await orden(campo.value);
  campo.value = "";
};
setInterval(refrescar, 1000);
refrescar();
</script>
</body>
</html>"""


# Lo que el panel necesita de la Central. Se rellena en arrancar()
datos = None            # funcion que devuelve estaciones, operarios, historico y mensajes
ejecutar_orden = None   # funcion que ejecuta una orden escrita en la web


#########################################################################
# Responde a lo que pide el navegador
# GET /estado: estaciones, operarios, historico y mensajes, en JSON
# GET cualquier otra cosa: la pagina
# POST /orden: una orden (la manda un boton o el cuadro de texto), que ejecuta la central
#########################################################################
class PanelWeb(BaseHTTPRequestHandler):
    def do_GET(self): #el navegador pide algo
        if self.path == "/estado": #el javascript de la pagina pide el estado cada segundo
            cuerpo = json.dumps(datos()).encode("utf-8")
            tipo = "application/json"
        else: #cualquier otra ruta: le damos la pagina
            cuerpo = PAGINA.encode("utf-8")
            tipo = "text/html; charset=utf-8"
        self.send_response(200) #200: todo bien
        self.send_header("Content-Type", tipo) #le decimos si le mandamos JSON o HTML
        self.end_headers()
        self.wfile.write(cuerpo)

    def do_POST(self): #el navegador nos manda algo: una orden
        if self.path == "/orden":
            largo = int(self.headers.get("Content-Length", 0)) #cuantos bytes ocupa la orden
            try:
                ejecutar_orden(self.rfile.read(largo).decode("utf-8")) #leemos la orden y la ejecuta la central
            except Exception as e: #una orden mal escrita (por ejemplo un caudal que no es numero) no tumba el panel
                print(f"Orden no válida: {e}", flush=True)
        self.send_response(204) #204: hecho, no hay nada que devolver
        self.end_headers()

    def log_message(self, *args):
        pass   # para que el servidor web no escriba una linea por cada peticion


#########################################################################
# Arranca el panel web con lo que le pasa la central
# La central le da sus funciones datos_panel y ejecutar_orden; asi el panel no necesita
# importar la central y no se mezclan los dos archivos
#########################################################################
def arrancar(puerto, funcion_datos, funcion_orden):
    """Se ejecuta en un hilo: guarda lo que le pasa la Central y sirve la pagina"""
    global datos, ejecutar_orden #para guardarlas en las variables de arriba
    datos = funcion_datos
    ejecutar_orden = funcion_orden
    ThreadingHTTPServer(("0.0.0.0", puerto), PanelWeb).serve_forever() #cada peticion del navegador en su propio hilo