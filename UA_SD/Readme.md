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
| `certs/`          | `generar.sh` crea el certificado autofirmado; `cert.pem` (público) está en el repositorio |
| `arrancar.sh`     | Lanza en un PC estaciones y operarios contra la Central con un solo comando |
| `prompts/`        | Prompts de IA usados durante el desarrollo |
| `PROTOCOLO.md`    | Mensajes de sockets, Kafka y REST, argumentos y parámetros |
| `Nombres.txt`     | Autores |

## Dónde corre cada cosa
| Máquina | Qué corre | Puertos |
|---------|-----------|---------|
| Nube (EC2 de AWS, `3.218.31.175`) | Kafka, WM_Central, WM_Registry, API_Central y Front (`docker compose`) | 9092, 5050, 8080, 5000, 5001, 3000 |
| PC 1 del laboratorio | Operarios (WM_FO) y WM_W | 9000 (WM_Lab) |
| PC 2 del laboratorio | Estaciones (Monitor y Engine) | 9000 (WM_Lab) |

## Requisitos
- **Nube:** Ubuntu con Docker y el plugin `docker compose` (ver «Despliegue en AWS»).
- **PCs del laboratorio:** Docker (Docker Desktop en Windows, abierto antes de empezar), Git Bash en Windows y Python 3
  (solo para el panel WM_Lab, que usa la librería estándar; en Windows, al instalarlo marcar «Add python.exe to PATH»).
- No hace falta instalar las librerías de Python en los PCs: todo corre dentro de la imagen de Docker.

## Paso a paso para la corrección
**1. Nube (antes de empezar).** Arrancar el laboratorio de AWS. Los contenedores se levantan solos (`restart: unless-stopped`).
Comprobar que cargan:
- Panel de la Central: **http://3.218.31.175:8080**
- Front: **http://3.218.31.175:3000**
- API: `https://3.218.31.175:5001/api/v1/estaciones` (el navegador avisa del certificado autofirmado; es normal)

Si algo no está en marcha, en la EC2: `cd ~/RELEASE-2/UA_SD && sudo IP_KAFKA=3.218.31.175 docker compose up -d`.

**2. PC 2 (estaciones).** Con Docker abierto, en Git Bash y desde `UA_SD`:
```
./arrancar.sh <estaciones> 0         # ejemplo: ./arrancar.sh 2 0  -> ST1 y ST2
```
Las estaciones se dan de alta solas en el Registry, piden su token y se autentican en la Central.

**3. PC 1 (operarios y WM_W).** Con Docker abierto, en Git Bash y desde `UA_SD`:
```
./arrancar.sh 0 <operarios>          # ejemplo: ./arrancar.sh 0 2  -> OP1 y OP2
```
Después, en WM_Lab (**http://localhost:9000**), rellenar la clave de OpenWeather y la `WM_API_KEY` y pulsar
«Lanzar WM_W». En su panel se asigna una ciudad a cada estación.

`arrancar.sh` construye la imagen, espera a que respondan los puertos de la nube (5050, 9092, 8080, 5000 y 5001), elige solo
los números libres (el primer PC coge ST1.. y OP1..; el siguiente sigue donde acabó el anterior) y abre WM_Lab. Se lanza
en un PC y luego en el otro, no a la vez. Con un solo PC, `./arrancar.sh 2 2` lanza las dos cosas.

**4. Usar el sistema.** Todo se hace desde paneles web:
| Panel | Dónde | Para qué |
|-------|-------|----------|
| WM_Lab | `http://localhost:9000` en cada PC | Añadir estaciones u operarios, lanzar WM_W, y tirar, parar o levantar cada contenedor |
| Monitor de una estación | «abrir panel» en WM_Lab | Alta y baja en el Registry, autenticar, cambiar ubicación y las pruebas de clave y de token |
| Operario | «abrir panel» en WM_Lab | Pedir y parar riegos |
| WM_W | «abrir panel» en WM_Lab | Asignar ciudades a las estaciones |
| Central | `http://3.218.31.175:8080` | Regar, parar, bloquear, restaurar claves, operarios e histórico |
| Front | `http://3.218.31.175:3000` | Estado de todo el sistema, clima, alertas, errores y auditoría (solo lectura) |

Por consola también se puede: `docker attach fo-op1` (salir sin cerrarlo con Ctrl+P y Ctrl+Q; en Git Bash, `winpty` delante).

**5. Recoger.** «Borrar todo» en WM_Lab, o `./WM_FO/parar_operarios.sh; ./WM_WS/parar_estaciones.sh`.

Si desde una red concreta no se llega a AWS, probad con otra (por ejemplo, datos del móvil).

## Comandos útiles en la nube (desde `~/RELEASE-2/UA_SD`)
```
sudo docker compose ps                                         # estado de los 5 contenedores
sudo docker compose logs -f central                            # mensajes de la Central (o registry, api, front)
sudo docker compose stop registry / start registry             # tirar y levantar un módulo (pruebas de resiliencia)
sudo WM_TOKEN_MIN=1 IP_KAFKA=3.218.31.175 docker compose up -d registry   # tokens de 1 minuto para probar la caducidad
sudo IP_KAFKA=3.218.31.175 docker compose up -d registry       # volver a 20 minutos
sudo docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
     --topic wm_ordenes_ST1 --from-beginning --max-messages 1  # ver que las órdenes van cifradas
sudo docker exec central tail -n 20 /data/auditoria.log        # auditoría
sudo docker compose down -v && sudo IP_KAFKA=3.218.31.175 docker compose up -d   # empezar con la base de datos vacía
```

## Seguridad en pocas líneas
- Cada estación se da de alta en el Registry y recibe una **credencial**; con ella pide un **token** que caduca (`WM_TOKEN_MIN`, 20 min).
- El Monitor entra en la Central con `AUTENTICAR#id#token` por un socket **TLS** y recibe una **clave Fernet** propia de la estación.
- Todo lo que va después (sockets y Kafka) va **cifrado** con esa clave. El token se renueva solo al 80 % de su vida.
- Cada acción importante queda en `auditoria.log` con fecha, quién, IP, acción y detalle, y la API la publica en `/eventos`.
- El detalle está en `PROTOCOLO.md` y en la memoria.

## Lanzar cada módulo con Docker, uno a uno
Es lo que hacen por dentro `arrancar.sh`, WM_Lab y los scripts, pero escrito módulo a módulo. Todo desde `UA_SD`.
`<ip_nube>` es `3.218.31.175` (o la IP del PC donde esté la Central).

**Nube: Kafka, Central, Registry, API y Front (`docker-compose.yml`)**
```
sudo IP_KAFKA=<ip_nube> docker compose up -d --build            # los 5 a la vez (lee WM_API_KEY del fichero .env)
sudo IP_KAFKA=<ip_nube> docker compose up -d broker             # solo Kafka (KRaft, puerto 9092)
sudo IP_KAFKA=<ip_nube> docker compose up -d central            # WM_Central: sockets 5050 y panel web 8080
sudo IP_KAFKA=<ip_nube> docker compose up -d registry           # WM_Registry: HTTPS 5000 (WM_TOKEN_MIN=1 delante para tokens de 1 min)
sudo IP_KAFKA=<ip_nube> docker compose up -d api                # API_Central: HTTPS 5001
sudo IP_KAFKA=<ip_nube> docker compose up -d front              # Front: HTTP 3000
sudo docker compose stop <servicio> / start <servicio> / restart <servicio>
sudo docker compose logs -f <servicio>
sudo docker attach central                                       # consola de la Central (salir: Ctrl+P y Ctrl+Q)
```
Lo que ejecuta cada servicio dentro de su contenedor:
```
central:  python WM_Central/WM_Central.py 5050 broker:29092   (CMD del Dockerfile con PUERTO_SOCKETS y KAFKA; panel web en 8080)
registry: python WM_Registry/WM_Registry.py 5000 certs/cert.pem certs/clave.pem
api:      python WM_API/WM_API_Central.py 5001          (WM_API_KEY, WM_CENTRAL_WEB=http://central:8080)
front:    node server.js 3000 https://api:5001 /app/certs/cert.pem   (NODE_EXTRA_CA_CERTS=/app/certs/cert.pem)
```

**PCs del laboratorio: imagen y red (una vez)**
```
docker build -t wm .                     # una imagen con todo el código y cert.pem
docker network create wm                 # red para que cada Engine encuentre a su Monitor por el nombre
```

**Estación (Monitor + Engine), en el PC 2**
```
docker run -dit --name monitor-st1 --network wm -e WM_AUTO=1 wm \
  python WM_WS/WM_WS_M.py 6001 <ip_nube> 5050 ST1 "Jardin 1" https://<ip_nube>:5000
docker run -dit --name engine-st1 --network wm wm \
  python WM_WS/WM_WS_E.py <ip_nube> 9092 monitor-st1 6001 ST1 10
```
`WM_AUTO=1` hace el alta en el Registry y la autenticación solas. Sin él, se hacen desde el menú del Monitor
(`docker attach monitor-st1`: 1 alta, 3 autenticar, 6 y 7 prueba de clave, 8 dejar caducar el token).
Para tener también su panel web: añadir `-e WM_PANEL=8000 -p 127.0.0.1:20001:8000` y abrir `http://localhost:20001`.

**Operario (WM_FO), en el PC 1**
```
docker run -dit --name fo-op1 -e WM_IP=<ip_de_este_pc> wm python WM_FO/WM_FO.py <ip_nube> 9092 OP1
docker run -dit --name fo-op2 wm python WM_FO/WM_FO.py <ip_nube> 9092 OP2 WM_FO/servicios.txt   # pide los riegos del fichero
docker attach fo-op1                     # órdenes: pedir ST1 30 [caudal] | parar ST1 | ver | salir
```
Antes hay que darlo de alta en la Central: `alta OP1 Lucas` (o `altas 2`) en el panel web o en su consola.

**WM_W, en el PC 1**
```
docker run -dit --name wmw-w -e WM_OWM_KEY=<clave_openweather> -e WM_API_KEY=<clave_api> wm \
  python WM_W/WM_W.py https://<ip_nube>:5001
docker attach wmw-w                      # órdenes: ciudad ST1 Madrid | quitar ST1 | listar | salir
```

**Panel del laboratorio (WM_Lab) y scripts**
```
./arrancar.sh <estaciones> <operarios>                       # imagen + WM_Lab + lo que se pida (WM_IP=<ip> delante para otra Central)
python WM_Lab/WM_Lab.py <ip_nube> [puerto]                   # solo el panel, en http://localhost:9000
./WM_WS/lanzar_estaciones.sh <cuantas> <ip_nube> 5050 <ip_nube>:9092 [primera] [caudal]
./WM_WS/parar_estaciones.sh
./WM_FO/lanzar_operarios.sh <cuantos> <ip_nube>:9092 [fichero] [primero]
./WM_FO/parar_operarios.sh
bash certs/generar.sh <ip_nube>                              # certificado (solo en la nube)
```

**Ver qué hay en marcha en un PC**
```
docker ps -a                                                 # contenedores
docker logs -f monitor-st1                                   # mensajes de cualquiera de ellos
docker stop engine-st1 / docker start engine-st1             # tirar y levantar (pruebas de resiliencia)
docker rm -f monitor-st1 engine-st1                          # borrar
```

## Lanzar cada módulo sin Docker (solo para depurar)
Desde `UA_SD`, con las librerías instaladas (`pip install -r requirements.txt`) y Node 18 o superior para el Front:
```
python WM_Registry/WM_Registry.py <puerto> <cert.pem> <clave.pem>
python WM_Central/WM_Central.py <puerto_sockets> <kafka_ip:puerto> [puerto_web]
WM_API_KEY=<clave> WM_CENTRAL_WEB=http://<ip_central>:<puerto_web> python WM_API/WM_API_Central.py <puerto>
python WM_WS/WM_WS_M.py <puerto_escucha> <ip_central> <puerto_central> <id_estacion> <ubicacion> [url_registry]
python WM_WS/WM_WS_E.py <ip_kafka> <puerto_kafka> <ip_monitor> <puerto_monitor> <id_estacion> [caudal_l_min]
python WM_FO/WM_FO.py <ip_kafka> <puerto_kafka> <id_operador> [fichero]
WM_OWM_KEY=<clave> WM_API_KEY=<clave> python WM_W/WM_W.py <url_api_central> [ciudades.txt]
NODE_EXTRA_CA_CERTS=certs/cert.pem node WM_Front/server.js [puerto] [url_api]
python WM_Lab/WM_Lab.py <ip_central> [puerto_panel]
```

`WM_OWM_KEY` es la clave de OpenWeather y `WM_API_KEY` la de escritura de la API: no están en el código ni en el repositorio.
`NODE_EXTRA_CA_CERTS` hace que Node confíe en el certificado autofirmado de la API.

Ningún valor está fijo en el código: puertos, IPs, IDs, ubicación y caudal van por argumento, y los tiempos
(latidos, timeouts, reintentos, vida del token) por variables de entorno. La lista completa está en `PROTOCOLO.md`.

## Certificado
```
bash certs/generar.sh <ip_publica>
```
Crea `cert.pem` (público, va en el repositorio y dentro de la imagen; lo usan todos los clientes) y `clave.pem`
(privada, solo en la máquina de la nube, nunca a git). Si cambia la IP de la nube hay que generarlo otra vez, subir el
`cert.pem` nuevo y reconstruir la imagen en los PCs (los clientes HTTPS comprueban que la IP esté en el certificado).

## Docker sin la nube (todo en un PC)
```
bash certs/generar.sh <ip_de_este_pc>                                         # certificado (la clave no va a git)
echo "WM_API_KEY=<secreto>" > .env                                            # clave de la API (no va a git)
IP_KAFKA=<ip_de_este_pc> docker compose up -d --build                         # Kafka + Central + Registry + API + Front
./arrancar.sh <estaciones> <operarios>                                        # con WM_IP=<ip_de_este_pc> delante si no es la de la nube
```
Sin WM_Lab: `docker build -t wm .`, dar de alta a los operarios (`altas <N>` en el panel de la Central) y lanzar
`./WM_WS/lanzar_estaciones.sh <cuantas> <ip_central> <puerto> <kafka> [primera] [caudal]` y
`./WM_FO/lanzar_operarios.sh <cuantos> <kafka> [fichero] [primero]`.

## Despliegue en AWS (una vez)
1. AWS Academy Learner Lab → Start Lab → EC2: instancia Ubuntu 24.04 (t3.small) con IP elástica.
2. Grupo de seguridad, reglas de entrada TCP desde `0.0.0.0/0`: 22, 3000, 5000, 5001, 5050, 8080 y 9092.
3. Entrar por EC2 Instance Connect (botón «Connect» en la consola) o por `ssh -i labsuser.pem ubuntu@<ip_elastica>`.
4. Instalar Docker:
   ```
   sudo apt update && sudo apt install -y docker.io docker-compose-v2 git
   ```
5. Clonar y arrancar:
   ```
   git clone https://github.com/LucasX55/RELEASE-2.git && cd RELEASE-2/UA_SD
   bash certs/generar.sh <ip_elastica>                         # cert.pem y clave.pem
   echo "WM_API_KEY=<secreto>" > .env                          # clave de escritura de la API (no va a git)
   sudo IP_KAFKA=<ip_elastica> docker compose up -d --build
   ```
6. Subir el `cert.pem` generado al repositorio (`cat certs/cert.pem`, copiarlo y hacer commit desde un PC) para que
   los PCs del laboratorio lo tengan dentro de la imagen.

Al cambiar el código: `git pull` en la máquina y repetir `sudo IP_KAFKA=<ip_elastica> docker compose up -d --build`.