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
    try:
        with urllib.request.urlopen(CENTRAL_WEB + "/estado", timeout=2) as r:
            return json.load(r)
    except Exception:
        return None



def sin_central():
    return jsonify(error="Imposible conectar con WM_Central"), 503



def protegido():
    if not API_KEY or not hmac.compare_digest(request.headers.get("X-API-Key", ""), API_KEY):
        audit.auditar("API_AUTH_FAIL", "?", request.remote_addr, ruta=request.path, metodo=request.method)
        return jsonify(error="API key no válida"), 401
    return None



def orden_central(texto):
    try:
        peticion = urllib.request.Request(CENTRAL_WEB + "/orden", data=texto.encode(), method="POST")
        urllib.request.urlopen(peticion, timeout=2).close()
        return True
    except Exception:
        return False


def existe(id_ws):
    c = central()
    return None if c is None else any(s["id"] == id_ws for s in c["estaciones"])



def numero(texto, defecto, maximo=200):
    try:
        return max(1, min(int(texto), maximo))
    except (TypeError, ValueError):
        return defecto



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
    
    return jsonify([{"id_ws": s["id"], "id_operador": s["operario"], "caudal": s["caudal"], "volumen": s["volumen"]} for s in c["estaciones"] if s["operario"]])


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



@app.put("/api/v1/clima/<id_ws>")
def put_clima(id_ws):
    error = protegido()
    if error:
        return error
    d = request.get_json(silent=True) or {}
    db.guardar_clima(id_ws, d.get("ciudad"), d.get("temp_c"), d.get("condicion"), d.get("alerta"))

    if d.get("alerta") is False: 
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
    
    if not hay: 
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
