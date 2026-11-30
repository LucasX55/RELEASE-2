"""TLS con certificado autofirmado. El cliente 'fija' (pin) el certificado del servidor:
solo confía en ESE fichero .pem, así que un MITM con otro certificado es rechazado.

Generar un certificado (una vez por servidor, con la IP/nombre real en el SAN):
  openssl req -x509 -newkey rsa:2048 -nodes -days 365 -keyout clave.pem -out cert.pem \
      -subj "/CN=wm-central" -addext "subjectAltName=IP:3.218.31.175,DNS:localhost,IP:127.0.0.1"
"""
import ssl


def contexto_servidor(cert, clave):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(cert, clave)
    return ctx


def contexto_cliente(cert_servidor):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_verify_locations(cert_servidor)   # solo confía en este certificado
    ctx.check_hostname = False                 # el pin del certificado ya identifica al servidor
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx