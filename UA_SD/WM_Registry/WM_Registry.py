#Una estacionm se da de alta, o hace una consulta o cambia de ubicacion o se da de baja, y todo eso se hace hablando con esta API. 
# En el alta va a recibir su credencial, que la central comprueba despues de autenticarla

# python WM_Registry.py <puerto> <cert.pem> <clave_pem>


import os
import re
import secrets
import sys

from flask import Flask, request, jsonify

sys.path.insert(0, os.path.join(os.path.abspath(__file__), "..")) #Para que pueda importar los modulos de common aunque no estemos en ese directorio
from common import registro
from common.audit import auditar

app=Flask(__name__)

#Asegurar el id para que solo pueda tener letras, numeros, - y _ y no se permiten # por el protocolo socket
ID_VALIDO=re.compile(r"^[A-Za-z0-9_-]{1,16}$")

#IP desde la que llega la peticion
def ip_cliente():
    return request.remote.addr or "-"

#Respuesta de error en JSON con el codigo HTTP
def error(codigo,mensaje):
    return jsonify({"error": mensaje}), codigo

#Saca la credencial de Athorization: Bearer < >
def credencial_de_la_cabecera():
    cabecera= request.headers.get("Authorization", "")
    return cabecera[7:] if cabecera.startswith("Bearer ") else "" 

