"""API_Central: API REST de la Central (HTTPS). La consumen el Front (lecturas) y WM_W (alertas).

Lecturas (GET, libres):
  /api/v1/estaciones          estado de todas las WS (registro, activa, token, clave, alerta, riego)
  /api/v1/estaciones/<id>     una WS
  /api/v1/operarios           operarios dados de alta y en qué estación riegan
  /api/v1/riegos              riegos en curso
  /api/v1/historico?n=30      últimos riegos terminados
  /api/v1/clima               última lectura de WM_W por estación
  /api/v1/eventos?n=20        últimas líneas de la auditoría
  /api/v1/mensajes            últimos mensajes de la Central y el error de OpenWeather (si lo hay)
Escrituras (exigen la cabecera X-API-Key):
  PUT    /api/v1/clima/<id>          WM_W guarda su lectura
  PUT    /api/v1/alertas/<id>        WM_W avisa de helada o lluvia   -> orden "alerta ST1 HELADA ..." a la Central
  DELETE /api/v1/alertas/<id>        WM_W cancela la alerta          -> orden "cancelar ST1"
  PUT    /api/v1/openweather         WM_W avisa de si OpenWeather contesta -> orden "clima_error ..." o "clima_ok"

Por qué la API no cambia nada directamente: la Central es la UNICA que cambia estados. La API le
manda la orden a /orden de su panel, igual que un boton (red interna de docker). Si la Central no
responde, la API contesta 503 y WM_W lo vuelve a intentar en su siguiente vuelta (4 s).
Las lecturas en vivo se piden al mismo panel (/estado).

Uso:     python WM_API_Central.py <puerto>
Entorno: WM_API_KEY (obligatoria), WM_CENTRAL_WEB (http://central:8080), WM_DB, WM_AUDITORIA,
         WM_CERT / WM_CLAVE_TLS (certificado del servidor; sin ellos va en HTTP, solo para pruebas)
"""
import hmac
import json
import os
import sys
import urllib.request

from flask import Flask, jsonify, request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from common import audit
from common.database import Database

app = Flask(__name__)
API_KEY = os.environ.get("WM_API_KEY", "")
CENTRAL_WEB = os.environ.get("WM_CENTRAL_WEB", "http://central:8080").rstrip("/")
db = Database(os.environ.get("WM_DB", "wm_central.db"))


def central():
    """Estado en vivo de la Central (lo mismo que ve su panel). None si no responde."""
    try:
        with urllib.request.urlopen(CENTRAL_WEB + "/estado", timeout=2) as r:
            return json.load(r)
    except Exception:
        return None



def sin_central():
    return jsonify(error="Imposible conectar con WM_Central"), 503



def protegido():
    """Escrituras: exige X-API-Key correcta. compare_digest compara en tiempo constante."""
    if not API_KEY or not hmac.compare_digest(request.headers.get("X-API-Key", ""), API_KEY):
        audit.auditar("API_AUTH_FAIL", "?", request.remote_addr, ruta=request.path, metodo=request.method)
        return jsonify(error="API key no válida"), 401
    return None



def orden_central(texto):
    """Manda una orden de texto a la Central (la misma que un boton de su panel). True si la recibe."""
    texto = f"@{request.remote_addr} {texto}"
    try:
        peticion = urllib.request.Request(CENTRAL_WEB + "/orden", data=texto.encode(), method="POST")
        urllib.request.urlopen(peticion, timeout=2).close()
        return True
    except Exception:
        return False


def existe(id_ws):
    """True/False si la estación existe; None si la Central no responde."""
    c = central()
    return None if c is None else any(s["id"] == id_ws for s in c["estaciones"])



def numero(texto, defecto, maximo=200):
    try:
        return max(1, min(int(texto), maximo))
    except (TypeError, ValueError):
        return defecto


# ------------------------------- lecturas -------------------------------
@app.get("/api/v1/estaciones")
def estaciones():
    c = central()
    return jsonify(c["estaciones"]) if c else sin_central()


@app.get("/api/v1/estaciones/<id_ws>")
def estacion(id_ws):
    c = central()
    if not c:
        return sin_central()
    
    e = [s for s in c["estaciones"] if s["id"] == id_ws]
    return (jsonify(e[0]), 200) if e else (jsonify(error="no existe esa estación"), 404)


@app.get("/api/v1/operarios")
def operarios():
    c = central()
    return jsonify(c["operarios"]) if c else sin_central()


@app.get("/api/v1/riegos")
def riegos():
    c = central()
    if not c:
        return sin_central()
    return jsonify([{"id_ws": s["id"], "id_operador": s["operario"], "caudal": s["caudal"], "volumen": s["volumen"]} 
                    for s in c["estaciones"] if s["operario"]])


@app.get("/api/v1/historico")
def historico():
    return jsonify([dict(f) for f in db.last_irrigations(numero(request.args.get("n"), 30))])


@app.get("/api/v1/clima")
def clima():
    return jsonify(db.lista_clima())


@app.get("/api/v1/eventos")
def eventos():
    return jsonify(audit.ultimos(numero(request.args.get("n"), 20)))


@app.get("/api/v1/mensajes")
def get_mensajes():
    c = central()
    return jsonify(mensajes=c["mensajes"], clima_error=c.get("clima_error", "")) if c else sin_central()


# ------------------------------- escrituras -------------------------------
@app.put("/api/v1/clima/<id_ws>")
def put_clima(id_ws):
    error = protegido()
    if error:
        return error
    d = request.get_json(silent=True) or {}
    db.guardar_clima(id_ws, d.get("ciudad"), d.get("temp_c"), d.get("condicion"), d.get("alerta"))
    if d.get("alerta") is False: #el clima es bueno; si la Central aun tiene alerta en esa WS (WM_W se reinicio y no se acuerda), se cancela
        c = central()

        if c and any(s["id"] == id_ws and s["alerta"] for s in c["estaciones"]):

            orden_central(f"cancelar {id_ws}")

    return jsonify(ok=True)


@app.put("/api/v1/alertas/<id_ws>")
def put_alerta(id_ws):
    error = protegido()
    if error:
        return error
    
    d = request.get_json(silent=True) or {}

    if d.get("motivo") not in ("HELADA", "LLUVIA"):
        return jsonify(error="motivo tiene que ser HELADA o LLUVIA"), 400
    
    hay = existe(id_ws)
    if hay is None:
        return sin_central()
    
    if not hay:
        
        return jsonify(error="no existe esa estación"), 404
    
    ciudad = str(d.get("ciudad") or "").replace("\n", " ")
    temp = d.get("temp_c")
    temp = "" if not isinstance(temp, (int, float)) else str(temp)
    if not orden_central(f"alerta {id_ws} {d['motivo']} {temp} {ciudad}".strip()):
        return sin_central()
    
    return jsonify(ok=True, id_ws=id_ws, motivo=d["motivo"])


@app.delete("/api/v1/alertas/<id_ws>")
def del_alerta(id_ws):
    error = protegido()
    if error:
        return error
    hay = existe(id_ws)

    if hay is None:
        return sin_central()
    if not hay: #cancelar algo que ya no existe también es "hecho" (si diera 404, WM_W reintentaría para siempre)
        return jsonify(ok=True, id_ws=id_ws)
    
    if not orden_central(f"cancelar {id_ws}"):
        return sin_central()
    
    return jsonify(ok=True, id_ws=id_ws)


@app.put("/api/v1/openweather")
def put_openweather():
    error = protegido()
    if error:
        return error
    
    d = request.get_json(silent=True) or {}
    if not isinstance(d.get("disponible"), bool):

        return jsonify(error="falta disponible (true/false)"), 400
    
    texto = "clima_ok" if d["disponible"] else "clima_error " + str(d.get("error") or "").replace("\n", " ")
    if not orden_central(texto.strip()):

        return sin_central()
    
    return jsonify(ok=True, disponible=d["disponible"])


if __name__ == "__main__":
    if len(sys.argv) != 2:

        print("Uso: python WM_API_Central.py <puerto>")

        sys.exit(1)
    if not API_KEY:

        print("Falta la variable WM_API_KEY")

        sys.exit(1)
        
    cert, clave = os.environ.get("WM_CERT", "certs/cert.pem"), os.environ.get("WM_CLAVE_TLS", "certs/clave.pem")
    tls = (cert, clave) if os.path.exists(cert) and os.path.exists(clave) else None
    print(f"API_Central en {'https' if tls else 'http (SIN TLS: solo para pruebas)'}://0.0.0.0:{sys.argv[1]}")
    app.run(host="0.0.0.0", port=int(sys.argv[1]), ssl_context=tls, threaded=True)
