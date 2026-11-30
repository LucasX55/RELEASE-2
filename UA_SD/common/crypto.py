"""Cifrado simétrico de WaterManagement R2 (Fernet, de la librería cryptography).

Por qué Fernet: por dentro es AES (cifrado simétrico) + HMAC-SHA256 (un código de
autenticación de mensajes, MAC). El AES oculta el mensaje y el HMAC detecta si alguien
lo ha cambiado por el camino: un MITM no puede tocar un byte sin que falle el descifrado.
La librería genera sola el vector aleatorio de cada mensaje y lo devuelve todo en base64.
Cada estación tiene SU clave: un mensaje cifrado para ST1 no se puede abrir con la de ST2.
"""
import json

from cryptography.fernet import Fernet, InvalidToken


class ErrorCifrado(Exception):
    """Clave incorrecta, mensaje manipulado o formato roto."""


def nueva_clave():
    """Clave nueva en base64 (texto): se guarda en la BD y viaja en el mensaje OK#<clave>."""
    return Fernet.generate_key().decode()


def cifrar(clave, texto):
    """texto (str) -> texto cifrado (str en base64)."""
    return Fernet(clave).encrypt(texto.encode()).decode()


def descifrar(clave, cifrado):
    """texto cifrado -> texto. Lanza ErrorCifrado si la clave no es la buena o el mensaje se ha tocado."""
    try:
        return Fernet(clave).decrypt(cifrado.encode()).decode()
    except (InvalidToken, ValueError, TypeError, AttributeError) as e:
        raise ErrorCifrado(f"mensaje no válido: {type(e).__name__}")


# ---------- Atajos para Kafka: el mensaje es un dict -> "sobre" ----------
# El sobre lleva el id EN CLARO (la Central necesita saber con qué clave abrirlo) y los datos cifrados.
def sellar(id_ws, clave, datos):
    return {"id_ws": id_ws, "datos": cifrar(clave, json.dumps(datos))}


def abrir(clave, sobre):
    return json.loads(descifrar(clave, sobre["datos"]))
