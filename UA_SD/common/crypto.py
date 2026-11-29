"""Cifrado simétrico de WaterManagement R2 (AES-256-GCM).

Por qué AES-GCM: es cifrado AUTENTICADO. Además de ocultar el mensaje, detecta si
alguien lo modifica por el camino (el MITM no puede alterar un byte sin que falle
el descifrado). Un AES-CBC "a pelo" solo cifra y no detecta manipulación.
Cada mensaje usa un nonce aleatorio de 12 bytes (nunca se repite con la misma clave).
El id de la estación va como dato asociado (AAD): un mensaje de ST1 no vale para ST2.
"""
import base64
import json
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


class ErrorCifrado(Exception):
    """Clave incorrecta, mensaje manipulado o formato roto."""


def nueva_clave():
    """Clave de 256 bits en base64 (se guarda y viaja como texto)."""
    return base64.b64encode(AESGCM.generate_key(bit_length=256)).decode()


def cifrar(clave_b64, texto, aad=""):
    """texto (str) -> base64(nonce + cifrado + etiqueta)."""
    nonce = os.urandom(12)
    cifrado = AESGCM(base64.b64decode(clave_b64)).encrypt(nonce, texto.encode(), aad.encode())
    return base64.b64encode(nonce + cifrado).decode()


def descifrar(clave_b64, blob, aad=""):
    """base64(...) -> texto (str). Lanza ErrorCifrado si algo no cuadra."""
    try:
        crudo = base64.b64decode(blob)
        return AESGCM(base64.b64decode(clave_b64)).decrypt(crudo[:12], crudo[12:], aad.encode()).decode()
    except (InvalidTag, ValueError, TypeError) as e:
        raise ErrorCifrado(f"mensaje no válido: {type(e).__name__}")


# ---------- Atajos para Kafka: el mensaje es un dict -> "sobre" ----------
# El sobre lleva el id EN CLARO (Central necesita saber qué clave usar) y los datos cifrados.
def sellar(id_ws, clave_b64, datos):
    return {"id_ws": id_ws, "datos": cifrar(clave_b64, json.dumps(datos), aad=id_ws)}


def abrir(clave_b64, sobre):
    return json.loads(descifrar(clave_b64, sobre["datos"], aad=sobre["id_ws"]))