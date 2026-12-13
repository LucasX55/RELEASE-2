# WaterManagement · Sistemas Distribuidos 2026/27
Simulación de una red de estaciones de riego controlada por una central. Release 2: seguridad y API REST.

## Estructura
| Carpeta / archivo | Qué hay |
|-------------------|---------|
| `WM_Central/`     | Central: sockets TLS con los monitores, autenticación con token, cifrado, base de datos SQLite, Kafka y panel web |
| `WM_Registry/`    | Registry: API REST (HTTPS) donde se dan de alta las estaciones y se piden los tokens |
| `WM_API/`         | API_Central: API REST (HTTPS) con el estado del sistema; las escrituras llevan `X-API-Key` |
| `WM_WS/`          | Estación de riego: Monitor (`WM_WS_M.py`) y Engine (`WM_WS_E.py`), y scripts para lanzar varias |
| `WM_FO/`          | Aplicación del operario (`WM_FO.py`), fichero de servicios de ejemplo y scripts para lanzar varios |
| `WM_W/`           | Oficina meteorológica: consulta OpenWeather y avisa de heladas y lluvia |
| `WM_Front/`       | Panel web en Node (`server.js` y `public/index.html`) que lee la API |
| `WM_Lab/`         | Panel de laboratorio para lanzar y probar los módulos con botones |
| `common/`         | Código compartido: protocolo de tramas, cifrado Fernet, TLS, Registry, auditoría, base de datos, estados y Kafka |
| `certs/`          | `generar.sh` crea el certificado autofirmado (la clave privada `clave.pem` no se sube a git) |
| `arrancar.sh`     | Lanza en un PC estaciones y operarios contra la Central con un solo comando |
| `prompts/`        | Prompts de IA usados durante el desarrollo |
| `PROTOCOLO.md`    | Mensajes de sockets, Kafka y REST, argumentos y parámetros |
| `Nombres.txt`     | Autores |

## Arranque rápido (Central en la nube)
La Central, el Registry, la API, el Front y Kafka están desplegados en una máquina EC2 de AWS (IP `3.218.31.175`) con `docker compose`.
Arrancan solos al encender la máquina (`restart: unless-stopped`).

- Panel web de la Central: **http://3.218.31.175:8080**
- Front (Node): **http://3.218.31.175:3000**
- En cada PC que vaya a tener estaciones y operarios (con Docker abierto):

```
./arrancar.sh <estaciones> <operarios>        # ejemplo: ./arrancar.sh 3 3
```

El script espera a que respondan los puertos 5050, 9092, 8080, 5000 y 5001, elige solo los números (el primer PC coge ST1.. y OP1..,
el siguiente sigue donde acabó el anterior), da de alta a los operarios y lanza todo. Las estaciones se dan de alta solas
en el Registry. Se lanza en un PC y luego en el otro, no a la vez. Para recoger: `./WM_FO/parar_operarios.sh; ./WM_WS/parar_estaciones.sh`.

Usar un operario: desde el panel de WM_Lab en **http://localhost:9000** (lo abre `arrancar.sh`). Si lo prefieres, por consola: `docker attach fo-op1` (salir sin cerrarlo: Ctrl+P y Ctrl+Q; en Git Bash de Windows, `winpty` delante).

Si desde una red concreta no se llega a AWS, probad con otra (por ejemplo, datos del móvil).

## Seguridad en pocas líneas
- Cada estación se da de alta en el Registry y recibe una **credencial**; con ella pide un **token** que caduca (`WM_TOKEN_MIN`, 20 min).
- El Monitor entra en la Central con `AUTENTICAR#id#token` por un socket **TLS** y recibe una **clave Fernet** propia de la estación.
- Todo lo que va después (sockets y Kafka) va **cifrado** con esa clave. El token se renueva solo al 80 % de su vida.
- Cada acción importante queda en `auditoria.log` con su IP, y la API la publica en `/eventos`.
- El detalle está en `PROTOCOLO.md` y en la memoria.

## Lanzar cada módulo a mano
```
python WM_Registry/WM_Registry.py <puerto> <cert.pem> <clave.pem>
python WM_Central/WM_Central.py <puerto_sockets> <kafka_ip:puerto> [puerto_web]
python WM_WS/WM_WS_M.py <puerto_escolta> <ip_central> <puerto_central> <id_estacion> <ubicacion> [url_registry]
python WM_WS/WM_WS_E.py <ip_kafka> <puerto_kafka> <ip_monitor> <puerto_monitor> <id_estacion> [caudal_l_min]
python WM_FO/WM_FO.py <ip_kafka> <puerto_kafka> <id_operador> [fichero]
WM_OWM_KEY=<clave> WM_API_KEY=<clave> python WM_W/WM_W.py <url_api_central> [ciudades.txt]
NODE_EXTRA_CA_CERTS=certs/cert.pem node WM_Front/server.js [puerto] [url_api]
```

`WM_OWM_KEY` es la clave de OpenWeather y `WM_API_KEY` la de escritura de la API: no están en el código ni en el repositorio.
`NODE_EXTRA_CA_CERTS` hace que Node confíe en el certificado autofirmado de la API.

Ningún valor está fijo en el código: puertos, IPs, IDs, ubicación y caudal van por argumento, y los tiempos
(latidos, timeouts, reintentos, vida del token) por variables de entorno. La lista completa está en `PROTOCOLO.md`.

## Certificado
```
cd certs && ./generar.sh <ip_publica>
```

Crea `cert.pem` (público, va en el repositorio y lo usan todos los clientes) y `clave.pem` (privada, solo en la máquina de la nube, nunca a git).

## Docker sin la nube (Central en un PC)

```
cd certs && ./generar.sh localhost && cd ..                                   # certificado (la clave no va a git)
IP_KAFKA=<ip_de_este_pc> WM_API_KEY=<secreto> docker compose up -d --build    # Kafka + Central + Registry + API + Front
docker build -t wm .                                                          # una imagen para todos los módulos
./WM_WS/lanzar_estaciones.sh <cuantas> <ip_central> <puerto> <kafka> [primera] [caudal]
./WM_FO/lanzar_operarios.sh <cuantos> <kafka> [fichero] [primero]
```

Antes de lanzar operarios hay que darlos de alta: `altas <N>` en el panel web.

## Despliegue en AWS (una vez)
1. AWS Academy Learner Lab → Start Lab → EC2: instancia Ubuntu 24.04 (t3.small) con IP elástica.
2. Grupo de seguridad, reglas de entrada TCP: 22, 3000, 5000, 5001, 5050, 8080 y 9092 desde `0.0.0.0/0`.
3. Por `ssh`: instalar Docker y clonar el repositorio. Después, desde `UA_SD`:
   - `bash certs/generar.sh <ip_elastica>` (crea `cert.pem` y `clave.pem`; la clave no va a git)
   - crear un fichero `.env` con `WM_API_KEY=<secreto>` (no va a git)
   - `sudo IP_KAFKA=<ip_elastica> docker compose up -d --build`

Al cambiar el código de la Central: `git pull` en la máquina y repetir el `docker compose up -d --build`.
