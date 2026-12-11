# Protocolo WaterManagement

## 1. Sockets (Monitor ↔ Central, Engine ↔ Monitor)

Todas las tramas van empaquetadas con `common/protocol.py`: `<STX>DATOS<ETX><LRC>`,
donde LRC es el XOR byte a byte de DATOS. Quien recibe responde `ACK` (0x06) si el LRC
cuadra o `NACK` (0x15) si no; el emisor reintenta hasta 3 veces.
Campos separados por `#`. En cada socket solo pregunta un lado y el otro responde.

El socket Monitor ↔ Central va dentro de **TLS** (TLS 1.2 o superior, certificado fijado `certs/cert.pem`).
Tras `AUTENTICAR`, todo va cifrado con **Fernet** y la clave de la estación: `C#<Fernet(texto)>`.
Un mensaje sin `C#` se rechaza (`MENSAJE_INVALIDO`) y se cierra la conexión.

| Quién → quién | Mensaje | Respuesta | Cuándo |
|---|---|---|---|
| Monitor → Central | `AUTENTICAR#id#token` (sin cifrar, dentro de TLS) | `OK#<clave>` / `KO#DENEGADO` / `KO#TOKEN_CADUCADO` / `KO#…ya hay otra estacion conectada…` | Al arrancar y al reconectar |
| Monitor → Central | `C#<Fernet(PING#id)>` | `C#<Fernet(OK)>` / `C#<Fernet(REVOCADA)>` | Cada `WM_LATIDO` segundos (2 por defecto) |
| Monitor → Central | `C#<Fernet(FUGA#id)>` | `C#<Fernet(OK)>` | El Engine responde KO o deja de responder |
| Monitor → Central | `C#<Fernet(RESUELTA#id)>` | `C#<Fernet(OK)>` | El Engine vuelve a responder OK |
| Monitor → Central | `C#<Fernet(RENOVAR#id#token)>` | `C#<Fernet(OK)>` / `KO#TOKEN_CADUCADO` | Al 80 % de la vida del token |
| Monitor → Central | `C#<Fernet(UBICACION#id)>` | `C#<Fernet(OK)>` | Tras cambiar la ubicación en el Registry (la Central la lee de allí) |
| Monitor → Engine | `STATUS#id` | `OK` / `KO` | Cada segundo |
| Monitor → Engine | `CLAVE#<clave>` (vacía si se pierde) | `OK` | Al recibir o perder la clave (local, sin cifrar) |
| Monitor → Engine | `AVISO#<texto>` | `OK` | Problema con la Central o el Registry |

- Central da una estación por desconectada si pasan `WM_TIMEOUT_MONITOR` segundos (10) sin recibir nada de su Monitor.
- El Monitor empieza en avería (manda `FUGA` al autenticarse) hasta que su Engine contesta `OK`.
- El Engine responde `KO` mientras tiene una avería. Si pasa `WM_TIMEOUT_MONITOR` segundos (5) sin `STATUS`, cierra la válvula (`MONITOR_CAIDO`).

## 2. Kafka

Todos los mensajes son JSON.

Los topics de la estación van en un **sobre cifrado** con la clave de esa estación:
`{"id_ws": "ST1", "datos": "<Fernet(JSON)>"}`. El `id_ws` va en claro porque la Central necesita saber con qué clave abrirlo.
Si el mensaje no se puede descifrar, se descarta y la estación pasa a `ERROR DE CLAVE`.

| Topic                    | Quién escribe → quién lee | Contenido |
|--------------------------|---------------------------|-----------|
| `wm_peticiones_riego`    | FO → Central (sin cifrar) | Regar: `{"id_operador": "OP1", "id_ws": "ST1", "duracion_s": 30}` (0 = sin límite) · Parar: `{"accion": "PARAR", "id_operador": "OP1", "id_ws": "ST1"}` |
| `wm_ordenes_<ID_WS>`     | Central → Engine (sobre cifrado) | `{"accion": "INICIAR", "id_operador": "OP1", "duracion_s": 30}` · `{"accion": "DETENER", "motivo": "FUGA"}` · `{"accion": "DENEGADO", "motivo": "..."}` · `{"accion": "PARADA_CLIMA", "motivo": "HELADA"}` · `{"accion": "REANUDAR_CLIMA"}` |
| `wm_telemetria`          | Engine → Central (sobre cifrado) | `{"tipo": "ARRANQUE", "id_ws": "ST1"}` · `{"tipo": "INICIADO", "id_ws": "ST1", "id_operador": "OP1"}` · `{"tipo": "TELEMETRIA", "id_ws": "ST1", "caudal": 10.0, "volumen": 0.33}` · `{"tipo": "FINALIZADO", "id_ws": "ST1", "motivo": "TIEMPO", "volumen": 5.0, "duracion_s": 30.2}` · `{"tipo": "PETICION_MANUAL", "duracion_s": 30, "caudal": 10.0}` (riego manual con la tecla `R`) |
| `wm_respuestas_<ID_OP>`  | Central → un FO           | `{"estado": "RECIBIDA" \| "AUTORIZADO" \| "DENEGADO" \| "INICIADO" \| "REGANDO" \| "INTERRUMPIDO" \| "FINALIZADO", "id_ws": "ST1", ...}` |
| `wm_estado_estaciones`   | Central → todos los FO    | `{"estaciones": [{"id": "ST1", "ubicacion": "Jardin 1", "estado": "DISPONIBLE", "caudal": 0.0, "volumen": 0.0, "operario": ""}]}` (cada segundo) |

Grupos de consumidores:

| Quién lee | Topic | Grupo | Por qué |
|-----------|-------|-------|---------|
| Central   | `wm_peticiones_riego` | nuevo en cada arranque, `latest` | Con Central caída no se admiten peticiones |
| Central   | `wm_telemetria` | fijo (`central-eventos`) | Al volver, Central procesa lo que pasó mientras estaba caída |
| Engine    | `wm_ordenes_<ID>` | nuevo en cada arranque, `latest` | Un Engine reiniciado no debe ejecutar órdenes viejas |
| FO        | `wm_respuestas_<ID>` | fijo (`fo-<ID>`) | Al volver, el FO ve el resultado de su servicio |
| FO        | `wm_estado_estaciones` | nuevo en cada arranque, `latest` | Solo interesa el estado actual |

- `id_operador` especial: `MANUAL` (tecla `R` en el Engine, que llega por `wm_telemetria` como `PETICION_MANUAL`) y `CENTRAL` (orden de Central). El FO añade `"accion": "SOLICITAR"` a sus peticiones; la Central solo mira si es `PARAR`.
- `REGANDO` lleva `caudal` y `volumen`; `DENEGADO` lleva `motivo`; `INTERRUMPIDO` lleva `motivo` y `volumen`;
  `FINALIZADO` lleva `motivo`, `volumen_total` y `duracion_s`.
- Motivos de fin: `TIEMPO`, `PARADO_EN_ESTACION`, `PARADO_POR_<operario>`, `PARADO_POR_CENTRAL`, `BLOQUEADA`, `FUGA`,
  `DESCONECTADA`, `MONITOR_CAIDO`, `AVERIA`, `ENGINE_REINICIADO`, `CLAVE_REVOCADA`, `CLAVE_ERRONEA`, `CLIMA`.

## 3. Registry (HTTPS :5000)

Credencial en `Authorization: Bearer <credencial>`.

| Método | Ruta | Qué hace |
|---|---|---|
| POST | `/api/v1/estaciones` | Alta (devuelve la credencial; 409 si existe) |
| POST | `/api/v1/estaciones/<id>/token` | Token nuevo, `valido_s` segundos (`WM_TOKEN_MIN`, 20 min) |
| GET / PUT / DELETE | `/api/v1/estaciones/<id>` | Consulta, cambio de ubicación, baja |

## 4. API_Central (HTTPS :5001)

GET libres. PUT y DELETE con cabecera `X-API-Key`.
Rutas: `/estaciones`, `/estaciones/<id>`, `/operarios`, `/riegos`, `/historico?n=`, `/clima`, `/eventos?n=`, `/mensajes`,
`PUT /clima/<id>`, `PUT|DELETE /alertas/<id>`, `PUT /openweather`.
Detalle en la memoria, sección 7.

## 5. Fichero de servicios del FO

Una línea por servicio: `ESTACION,SEGUNDOS`. Las líneas vacías y las que empiezan por `#` se ignoran.

## 6. Argumentos y parámetros

| Programa      | Argumentos |
|---------------|------------|
| `WM_Central`  | `<puerto_sockets> <kafka_ip:puerto> [puerto_web]` |
| `WM_Registry` | `<puerto> <cert.pem> <clave.pem>` (HTTPS) |
| `WM_WS_M`     | `<puerto_escolta> <ip_central> <puerto_central> <id_estacion> <ubicacion> [url_registry]` |
| `WM_WS_E`     | `<ip_kafka> <puerto_kafka> <ip_monitor> <puerto_monitor> <id_estacion> [caudal_l_min]` (10 por defecto) |
| `WM_FO`       | `<ip_kafka> <puerto_kafka> <id_operador> [fichero]` |
| `WM_W`        | `<url_api_central> [ciudades.txt]` |
| `WM_Front`    | `node server.js [puerto] [url_api]` (3000 y `https://localhost:5001` por defecto) |
| `lanzar_estaciones.sh` | `<cuantas> <ip_central> <puerto_central> <kafka_ip:puerto> [primera] [caudal]` |
| `lanzar_operarios.sh`  | `<cuantos> <kafka_ip:puerto> [fichero] [primero]` |
| `arrancar.sh`          | `<estaciones> <operarios>` (IP de la Central dentro del script o en `WM_IP`; numeración automática, operarios ≤ estaciones) |

Variables de entorno (opcionales):
- Central: `WM_DB`, `PORT`, `WM_TIMEOUT_MONITOR`, `WM_AUDITORIA`, `WM_CERT`, `WM_CLAVE_TLS`.
- Registry: `WM_TOKEN_MIN` (minutos de vida del token, 20 por defecto), `WM_DB`, `WM_AUDITORIA`.
- Monitor: `WM_TIMEOUT_ENGINE`, `WM_TIMEOUT_CENTRAL`, `WM_LATIDO`, `WM_REINTENTO`, `WM_AUTO` (1 = alta sin preguntar), `WM_DATOS` (carpeta de `cred_<ID>.json`), `WM_CERT`.
- Engine: `WM_TIMEOUT_MONITOR`, `WM_REINTENTO`.
- FO: `WM_TIEMPO_CENTRAL`, `WM_IP`.
- WM_W: `WM_OWM_KEY` (obligatoria), `WM_API_KEY`, `WM_PERIODO` (4 s), `WM_MAX_LLAMADAS` (4), `WM_CERT`, `WM_PANEL`.
- Front: `NODE_EXTRA_CA_CERTS` (certificado de la API).
