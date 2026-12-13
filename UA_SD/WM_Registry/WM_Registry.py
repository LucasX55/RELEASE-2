# Una estacionm se da de alta, o hace una consulta o cambia de ubicacion o se da de baja, y todo eso se hace hablando con esta API.
# En el alta va a recibir su credencial, que la central comprueba despues de autenticarla

# python WM_Registry.py <puerto> <cert.pem> <clave_pem>


import os
import re
import secrets
import sys

from flask import Flask, jsonify, request

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
)  # Para que pueda importar los modulos de common aunque no estemos en ese directorio
from common import registro
from common.audit import auditar

app = Flask(__name__)

# Asegurar el id para que solo pueda tener letras, numeros, - y _ y no se permiten # por el protocolo socket
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,16}$")


# IP desde la que llega la peticion
def ip_cliente():
    return request.remote_addr or "-"


# Respuesta de error en JSON con el codigo HTTP
def error(codigo, mensaje):
    return jsonify({"error": mensaje}), codigo


# Saca la credencial de Athorization: Bearer < >
def credencial_de_la_cabecera():
    # Authorization llega como 'Bearer <credencial>': se corta el prefijo (7 caracteres) o se devuelve vacio
    cabecera = request.headers.get("Authorization", "")
    return cabecera[7:] if cabecera.startswith("Bearer ") else ""


# Comprueba que la estacion existe y que la credencial le pertenece, si todo va bien devuelve NONE
def autorizar(id_ws):
    # Si el id no esta en la BD -> 404, y no se mira la credencial
    if registro.obtener(id_ws) is None:
        return error(404, "estacion no registrada")

    # verificar compara el hash de la credencial recibida con el guardado; si no coincide -> 401 y se audita
    if registro.verificar(id_ws, credencial_de_la_cabecera()) is None:
        auditar("REGISTRY_AUTH_FAIL", id_ws, ip_cliente(), metodo=request.method)
        return error(401, "credencial no valida")
    return None


# Dar de alta
@app.post("/api/v1/estaciones")
def alta():
    # Lee el JSON del cuerpo; si no es JSON valido (silent=True) se queda en {} y falla la validacion de abajo
    datos = request.get_json(silent=True) or {}
    # str() para que un id numerico o nulo no rompa el match de la expresion regular
    id_ws = str(datos.get("id", ""))
    ubicacion = str(datos.get("ubicacion", "")).strip()

    # Valida id (regex), ubicacion (1-60 caracteres) y que no tenga '#', que es el separador del protocolo por socket
    if not ID_VALIDO.match(id_ws) or not (0 < len(ubicacion) <= 60) or "#" in ubicacion:
        return error(
            400,
            "id (letras,numeros, - y _, max 16) y ubicacion (1-60 caracteres, sin '#') obligatorios",
        )

    # Credencial aleatoria de 32 bytes (64 hex). Solo se devuelve aqui, en el alta; en la BD solo se guarda su hash
    credencial = secrets.token_hex(32)

    # alta devuelve False si el id ya existe -> 409 y se audita el intento
    if not registro.alta(id_ws, ubicacion, credencial):
        auditar("REGISTRO_DUPLICADO", id_ws, ip_cliente())
        return error(409, "esa estacion esta registrada")

    # El primer token se emite ya en el alta para que la estacion pueda autenticarse sin pedirlo otra vez
    token, valido_s = registro.nuevo_token(id_ws)
    auditar("REGISTRO", id_ws, ip_cliente(), ubicacion=ubicacion)
    # 201 Created con la credencial (secreta, solo esta vez), el token y cuantos segundos vale
    return jsonify(
        {
            "id": id_ws,
            "ubicacion": ubicacion,
            "credencial": credencial,
            "token": token,
            "valido_s": valido_s,
        }
    ), 201


@app.post("/api/v1/estaciones/<id_ws>/token")
def token(id_ws):
    # Cada ruta con <id_ws> empieza por autorizar: o devuelve un error o None
    fallo = autorizar(id_ws)

    # fallo es una respuesta de error ya construida (404/401): se devuelve tal cual
    if fallo:
        return fallo

    # Renovacion: emite un token nuevo con la credencial valida (la autenticacion ya se hizo en autorizar)
    tok, valido_s = registro.nuevo_token(id_ws)
    auditar("TOKEN_EMITIDO", id_ws, ip_cliente(), valido_s=valido_s)

    return jsonify({"id": id_ws, "token": tok, "valido_s": valido_s}), 201


@app.get("/api/v1/estaciones/<id_ws>")
def consulta(id_ws):
    # Consulta: solo si la credencial es suya; devuelve los datos de la estacion
    fallo = autorizar(id_ws)
    return fallo if fallo else jsonify(registro.obtener(id_ws))


@app.put("/api/v1/estaciones/<id_ws>")
def cambia(id_ws):
    fallo = autorizar(id_ws)
    if fallo:
        return fallo

    # Misma validacion que en el alta, pero solo de la ubicacion
    ubicacion = str((request.get_json(silent=True) or {}).get("ubicacion", "")).strip()
    if not (0 < len(ubicacion) <= 60) or "#" in ubicacion:
        return error(400, "ubicacion no valida")

    # Cambia la ubicacion en la BD y lo deja en la auditoria
    registro.cambiar_ubicacion(id_ws, ubicacion)
    auditar("REGISTRY_UBICACION", id_ws, ip_cliente(), ubicacion=ubicacion)
    return jsonify(registro.obtener(id_ws))


# Dar de baja
@app.delete("/api/v1/estaciones/<id_ws>")
def baja(id_ws):
    fallo = autorizar(id_ws)
    if fallo:
        return fallo
    # Borra la estacion y sus datos del Registry
    registro.baja(id_ws)
    auditar("BAJA", id_ws, ip_cliente())
    return jsonify({"id": id_ws, "baja": True})


# Main
if __name__ == "__main__":
    # Se necesitan exactamente 3 argumentos: puerto, certificado y clave privada
    if len(sys.argv) != 4:
        print("Uso: python WM_Registry.py <puerto> <cert.pem> <clave.pem>")
        sys.exit(1)
    # Crea la tabla de estaciones si no existe todavia
    registro.crear_tabla()
    # host 0.0.0.0 para que escuche tambien fuera del contenedor; ssl_context = HTTPS con el certificado y la clave
    app.run(
        host="0.0.0.0", port=int(sys.argv[1]), ssl_context=(sys.argv[2], sys.argv[3])
    )
