#!/bin/bash
# Genera el certificado autofirmado de la nube (una vez). Lo usan Central (socket TLS), Registry y API (HTTPS).
# Uso: ./certs/generar.sh <ip_publica>        ejemplo: ./certs/generar.sh 3.218.31.175
# cert.pem  -> PUBLICO: se sube a git y va dentro de la imagen (los monitores y WM_W lo usan para fiarse)
# clave.pem -> PRIVADA: solo en la maquina de la nube. Nunca a git, nunca al zip.
IP=${1:?Uso: $0 <ip_publica>}

# Se trabaja en la carpeta del script, para que cert.pem y clave.pem queden en certs/
cd "$(dirname "$0")"

# Certificado autofirmado de 2048 bits, sin contraseña (-nodes), valido 365 dias.
# subjectAltName: vale para la IP publica, localhost y los nombres internos de docker (central, api, registry); sin esto el cliente rechazaria la conexion
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -keyout clave.pem -out cert.pem \
  -subj "/CN=watermanagement" -addext "subjectAltName=IP:$IP,IP:127.0.0.1,DNS:localhost,DNS:central,DNS:api,DNS:registry"

# Solo el propietario puede leer la clave privada
chmod 600 clave.pem
echo "Hecho: cert.pem (publico) y clave.pem (privada) para $IP"
