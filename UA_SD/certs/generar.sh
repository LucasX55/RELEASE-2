
IP=${1:?Uso: $0 <ip_publica>}
cd "$(dirname "$0")"
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -keyout clave.pem -out cert.pem \
  -subj "/CN=watermanagement" -addext "subjectAltName=IP:$IP,IP:127.0.0.1,DNS:localhost,DNS:central,DNS:api,DNS:registry"
chmod 600 clave.pem
echo "Hecho: cert.pem (publico) y clave.pem (privada) para $IP"
