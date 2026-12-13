# Prompts de IA usados

Herramienta: Claude. Lo usamos sobre todo como tutor: para que nos explicara conceptos, revisara el
código que íbamos escribiendo, encontrara errores y propusiera correcciones, y para guiarnos en las pruebas.

- **Sockets, Kafka y lógica de la práctica (Central, Monitor, Engine, FO):** la IA nos daba explicaciones y código
  de ejemplo en el que basarnos, no la práctica hecha para copiar. El código lo escribimos nosotros a partir de eso;
  después la IA lo revisaba, nos señalaba fallos y proponía cambios concretos (líneas o fragmentos) que revisamos y
  aplicamos nosotros.
- **Despliegue y herramientas (Dockerfile, docker-compose, scripts `.sh`, `arrancar.sh`, pasos de AWS):** esto sí
  lo generó en buena parte la IA; nosotros lo adaptamos, lo probamos y corregimos lo que fallaba.
- **Pruebas:** la IA nos preparó guías de pruebas (en un PC, con Docker y con dos PCs) y nos ayudó a interpretar
  cada error que salía; las pruebas las hicimos nosotros en nuestros equipos, en el laboratorio y contra AWS.
- **Documentación y estudio:** la IA nos ayudó a redactar `Readme.md` y `PROTOCOLO.md`, a comentar el código y nos
  preparó páginas de estudio para entender a fondo lo que hace cada parte y entender la parte del otro.

### 1. Aprender y montar la práctica
- Partíamos casi de cero en sockets y Kafka, sin saber Docker y con poco Python → explicaciones desde lo básico antes de cada bloque.
- 2026-10-04 · "Queremos hacer la práctica nosotros paso a paso para saber montarla; guíame" → explicación de sockets TCP, tramas STX/DATOS/ETX/LRC con ACK/NACK, SQLite y cómo dividir la Central en bloques.
- 2026-10-05 · "Revisa todo con el enunciado por si acaso" → lista de cosas que faltaban o no cuadraban con el enunciado.
- 2026-10-13 · "Crea una guía explicativa paso a paso dividida por partes" → reparto del trabajo por módulos (Central y common; Monitor, Engine y FO) y orden de desarrollo.
- 2026-10-18 · "Queremos hacer lo que nos piden ni más ni menos, revisa nuestro código extra o inútil fuera" → decidimos quitar el token de autenticación de las estaciones y dejar en la Central solo el panel web como interfaz de órdenes.
- 2026-10-19 · "Nos acaban de pasar la guía de corrección, vamos a ajustar nuestro código a ella" → repaso punto por punto: sin valores fijos, N estaciones y operarios, riego con tiempo o sin límite, caídas, consola y panel web.

### 2. Revisión de la Central (sockets, Kafka, BD)
- "Te pasamos el código y nos dices si hay algo mal" → errores encontrados en nuestro código y cómo arreglarlos:
  la firma de `crear_consumidor` en `kafka_utils` (añadir `solo_nuevos`), un bloqueo (deadlock) en `cambiar_fuga`
  por llamar a `interrumpir` dentro del candado, una errata en la clave `id_operador`, los hilos que faltaban por
  arrancar en `main`, la ubicación al registrar y un bucle mal indentado en `cargar_estaciones`.
- "Antes de hacer esos cambios en kafka utils nos sale un error" / "solo nos salen estos" → configurar el intérprete y el entorno virtual en VS Code.
- "Ahora solo queda este error de Kafka con el grupo" → explicación de los grupos de consumidores de Kafka (grupo fijo frente a grupo nuevo con `latest`) y qué topic usa cada uno.
- "¿Lo ves todo bien?" → segunda revisión del código ya corregido.
- Separar el panel web en `panel_web.py` → cómo mover el servidor HTTP a su propio archivo sin cambiar lo que hace.

### 3. Revisión del Monitor, Engine y FO
- "Revisa lo que pasa en este error con `daemon`" → revisión del Monitor; se encontró que faltaba `daemon=True` en el hilo del Monitor.

### 4. Entender nuestro código
- "Estamos pensando en comentar el código… te dejamos a ti la tarea, que siga como nosotros explicamos las cosas… solo quiero comentarios, no tocar nada del código" → comentarios en nuestro estilo, sin cambiar el código.
- "Queremos entender en profundidad qué hace nuestro código… créame un HTML completo, explícalo para alguien que no sabe mucho del tema" → la IA generó una página de estudio ("Cómo funciona la Central") que fue la principal herramienta para entender la práctica. La fuimos ampliando con varios prompts:
  - "Repasa si con esto podemos aprender de 0 a 100" → revisó qué faltaba para alguien que empieza de cero y añadió las ideas base (Python, sockets, hilos, Kafka, JSON, BD) antes de entrar en nuestro código.
  - "Genera imágenes y vídeos auxiliares para hacer de guía, como un seguimiento de las órdenes" → añadió animaciones de las tramas y el LRC, los hilos con el candado, los grupos de Kafka, un riego completo y las caídas.
  - Cada apartado explica una parte de nuestro código con fragmentos reales, ejemplos de lo que sale por pantalla y qué pasaría si cambiara una línea. Con eso resolvimos la mayoría de nuestras dudas sobre sockets, Kafka e hilos, y entendimos los fallos que la IA había encontrado en la revisión (por ejemplo, por qué se bloqueaba `cambiar_fuga`).
  - Incluye preguntas que nos pueden hacer en la corrección y ejercicios para trazar nosotros solos qué pasa en cada caso.
  - También nos sirvió para seguir programando: al entender cómo funcionaban el protocolo y los consumidores de Kafka, pudimos corregir y completar nosotros partes de la Central.

  Preguntas que responde cada apartado:
  - **Ideas base**
    - A0 · ¿Qué Python necesitamos saber para entender el código (diccionarios, funciones, `with`, excepciones)?
    - A1 · ¿Qué es un sistema distribuido?
    - A2 · ¿Qué es un socket y cómo se conectan y se mandan datos dos programas?
    - A3 · ¿Qué es un hilo y por qué la Central necesita varios?
    - A4 · ¿Para qué sirve el candado (`Lock`) y qué es un deadlock?
    - A5 · ¿Cómo funciona Kafka: topics, productores, consumidores y grupos?
    - A6 · ¿Qué es JSON y por qué lo usamos en los mensajes?
    - A7 · ¿Para qué sirve la base de datos y por qué sobrevive a una caída?
    - A8 · ¿Qué hacen el Monitor, el Engine y el FO?
  - **Nuestro código, archivo por archivo**
    - B1 · ¿Cómo viaja un mensaje por el socket (STX/ETX, LRC, ACK/NACK)?
    - B2 · ¿Qué estados puede tener una estación y cuándo cambia de uno a otro?
    - B3 · ¿Qué guarda la base de datos de la Central?
    - B4 · ¿Qué hacen las funciones de `kafka_utils.py`?
    - B5 · ¿Qué pasa cuando arranca la Central y qué hilos lanza?
    - B6 · ¿Cómo se registra y se autentica un Monitor, y para qué son los latidos?
    - B7 · ¿Qué hace la Central cuando hay una fuga o una avería?
    - B8 · ¿Qué pasa si se cae un Monitor?
    - B9 · ¿Qué hace la Central con una petición de riego?
    - B10 · ¿Qué cuenta el Engine durante el riego y qué hace la Central con eso?
    - B11 · ¿Cómo funcionan parar, bloquear y las órdenes del panel?
    - B12 · ¿Cómo funcionan el panel de consola y el panel web?
    - B13 · ¿Qué hace la Central cuando vuelve después de una caída?
  - **Todo junto**
    - C1 · ¿Qué pasa, paso a paso, en un riego completo?
    - C2 · ¿Qué pasa cuando se cae cada pieza?
    - C3 · ¿Qué nos pueden preguntar en la corrección?
    - C4 · ¿Dónde puede correr la Central: en local, en Docker y en la nube?
    - C5 · ¿Sé trazar nosotros solos lo que pasa en cada caso? (ejercicios)
    - C6 · ¿Qué significa cada término? (glosario)

### 5. Prompts en los que la IA generó código
- 2026-10-13 · "Crea una guía paso a paso dividida por partes con el código necesario" → guía por bloques con código de ejemplo para cada parte, que usamos como base para escribir el nuestro.
- Código repetitivo o mecánico → la IA generó partes que se repetían o eran de plantilla y que luego adaptamos:
  - las funciones parecidas entre sí de la Central (las respuestas a cada mensaje del Monitor, los avisos al operario con cada estado del riego);
  - las funciones de `kafka_utils.py` (crear topics, productor, consumidor) a partir de los ejemplos del tutorial de Kafka;
  - la lectura de argumentos y variables de entorno de cada programa;
  - el HTML y CSS del panel web y la tabla de colores del panel de consola;
  - los mensajes de log y de error.
- Separar el panel web → la IA escribió `panel_web.py` moviendo el servidor HTTP que ya tenía la Central.
- Corrección de errores → cuando algo fallaba al probar, la IA nos devolvía la función corregida y nosotros la comparábamos con la nuestra antes de cambiarla.

### 6. Pruebas
- "¿Abro Windows o Ubuntu?" / "guíame desde ahí para hacer todas las pruebas" / "hazme la guía de nuevo para probar la práctica desde dos ordenadores diferentes" → guía de pruebas y ficheros de comandos para Ubuntu y Windows.
- Errores al probar (`ModuleNotFoundError`, `ipconfig` no encontrado, permisos de los `.sh`, nombre del compose…) → explicación de cada error y cómo resolverlo.
- "¿Nos pueden pedir un número concreto de máquinas de riego?" → cómo se parametriza el número de estaciones.
- "¿Podemos modificar el caudal?" / "¿pueden ser dinámicos?" → el caudal va por parámetro en cada estación.

### 7. Docker y despliegue
- "Vamos a pasar a Docker" → Dockerfile, docker-compose (Kafka + Central) y scripts para lanzar N estaciones y operarios.
- "Vamos con lo de Railway, explícamelo todo" → Railway tenía los registros cerrados; alternativa con AWS Academy (EC2, IP elástica, grupo de seguridad).
- "¿Se puede con AWS o es muy difícil?" y todo el proceso → despliegue paso a paso y diagnóstico de por qué las estaciones no conectaban (la red de la universidad bloquea los puertos 5050 y 9092).
- "¿Cómo pruebo con dos PCs diferentes?" → pruebas distribuidas con la Central en AWS.
- "Llegan los mensajes pero no de la Central al operario" → explicación (topic recién creado) y solución reiniciando el FO.
- "¿Hay alguna forma de automatizar más el lanzamiento?" / "que el único parámetro sea el número de estaciones o de operarios" → script `arrancar.sh` y `restart: unless-stopped` en el compose.

### 8. Documentación
- Actualizar `PROTOCOLO.md` y `Readme.md`, y preparar el guion de la corrección.
- Ayudar a comentar gran parte de la Central, la BD y el panel web por su gran volumen de líneas (principalmente líneas auxiliares).


## Release 2 (seguridad y API REST)

### 9. Planificación y reparto
- 2026-12-06 · "Qué se puede hacer de la R2 sin esperar a Lucas" → paquete con las tareas de nuestro lado (Registry, Monitor, Engine, FO, WM_Lab) en orden, con el cambio exacto de cada fichero, cómo probarlo y qué pedir a Lucas. En la R1 decidimos quitar el token de las estaciones; en la R2 el enunciado lo pide y se añade.
- 2026-12-08 · "Contrato de la API_Central: ¿lo hacemos así?" → la IA propuso un contrato de API sin haber visto la que ya tenía la Central. Al ver la de Lucas se retiró y adoptamos la existente (GET libres, escrituras con `X-API-Key`, `/mensajes` con `clima_error`). El único cambio acordado fue que `DELETE /alertas/<id>` devuelve 200 siempre.
- Varias veces · "Dame la tabla de lo hecho y lo que falta" → tablas con tiempos de lo hecho y pendiente por cada uno, para repartir los días.

### 10. Seguridad: Registry, tokens, TLS y Fernet
- "Explícame por bloques el Monitor con Registry, token y cifrado" → explicación de cada bloque (alta, credencial, token que caduca, `RENOVAR` al 80 %, `KO#TOKEN_CADUCADO`, `ERROR DE CLAVE`) antes de escribirlo. El código lo escribimos nosotros; la IA lo revisó con correcciones línea a línea.
- "Fernet o AES-GCM" → Fernet es AES-128-CBC con HMAC-SHA256 y nuestro `common/crypto.py` no admite `aad`. Lo usamos tal cual y lo anotamos como limitación en la memoria.
- Errores corregidos al revisar el Engine: el `ARRANQUE` quedaba fuera del `if`, un `if` que debía ser `elif`, un `continue` que faltaba y un `ARRANQUE` sobrante en `main`.
- Para comprobar todo esto sin la Central real, la IA preparó una Central simulada con TLS y Fernet, un Kafka falso y el Registry real (solo para probar; no está en el repositorio).

### 11. WM_W (clima)
- "Qué falta de WM_W" → rotación de ciudades por el límite de 60 llamadas por minuto, cancelar la alerta si la estación pierde la ciudad, sincronizar las alertas al arrancar, `PUT /openweather` solo cuando cambia, y el panel con `panel_mini`.
- Errores corregidos al revisar nuestro código: un `return` dentro del `with` en `estado_wmw`; imports que el editor añadió solo (`curses`, `enum.verify`, `socket.timeout`); un `return` con un solo valor donde `consultar` devolvía dos (el diccionario se desempaquetaba en sus claves); el texto de `SIN_CLIMA`; y el programa terminaba en Docker al no tener teclado.
- La clave de OpenWeather apareció en unas capturas; la regeneramos y solo se pasa por `WM_OWM_KEY`.

### 12. Front en Node
- "Cómo hacemos el Front" → diseño: servidor Node sin librerías que hace de proxy solo de los GET (sin CORS y sin que la clave llegue al navegador), y página que consulta cada 2 segundos y pasa todo el texto por `esc()`.
- "Esto dónde va" / errores de PowerShell → ejecutar `node` desde la carpeta del fichero y que Node rechaza el certificado autofirmado hasta usar `NODE_EXTRA_CA_CERTS`.
- Para probar la página sin la API de Lucas, la IA escribió una API falsa con la forma de las respuestas reales (`mock_api.js`, solo para pruebas, no está en el repositorio). El `server.js` y el `index.html` los escribimos nosotros por bloques; la IA los revisó.

### 13. Despliegue y pruebas
- Revisión de las ramas de Lucas (`Lucas`, `main`, `Jaime`) → la Central ya traía token y cifrado, pero faltaban la API en `WM_API/`, `WM_W/` y `certs/cert.pem` en el Dockerfile y los servicios del Registry y la API en el compose.
- `arrancar.sh`: añadir los puertos 5000 y 5001 a la espera.
- Guía de pruebas de la R2 (token, clave, clima, API, caídas y dos PCs). Ejecutamos nosotros las de token, clave, alerta de clima, API protegida, caída de Monitor, Engine y FO, dos PCs y token caducado.

### 14. Documentación
- `PROTOCOLO.md` y `Readme.md` de la R2: la IA propuso el texto y las tablas a partir del código; los revisamos y pegamos nosotros.
- Revisión de la práctica contra el documento de revisión: la IA repasó el código y los entregables punto por punto y señaló lo que faltaba o no cuadraba; cada cambio lo aplicamos y probamos nosotros.
- Comentarios del código: la IA añadió comentarios línea a línea dentro de las funciones que solo tenían comentario arriba (Registry, Monitor, Engine, WM_W, FO, WM_Lab, el `index.html` del Front, `arrancar.sh` y `generar.sh`). Solo se insertaron líneas de comentario, sin tocar el código ni los comentarios que ya había, y se comprobó que el código no cambió.
- Memoria de la R2: la IA reorganizó la memoria con la estructura de la R1 y la rellenó con las pruebas y capturas que hicimos nosotros.


### 15. Central, API y despliegue de la R2 (Lucas)
Las partes centrales (cifrado y TLS, autenticación con token, revocación, auditoría y API_Central) las hicimos mano a mano con la IA: le preguntábamos cómo enfocar cada cambio, nos proponía matices de código con su explicación y nosotros lo teníamos en cuenta para integrarlo en nuestra Central, lo adaptábamos y lo probábamos. Las decisiones de diseño, la integración, el despliegue y las pruebas son nuestras, consultándole cuando teníamos dudas.
- "¿Cómo afrontamos la R2 en mi parte (Central, common y API)? ¿Por dónde empiezo y en qué orden?" → plan por pasos: primero el cifrado y el TLS en `common`, después la autenticación con token, Kafka cifrado y revocación, la auditoría, la API y, al final, la BD y la nube. Cada paso explica qué hace, por qué y cómo probarlo.


**Contrato de la API con Jaime**
- "Mi compañero me ha dicho esto, ¿qué opinamos? ¿No teníamos uno ya?" → la Central ya tenía su API definida; decidimos quedarnos con ella.
- "Según la práctica, ¿qué deberíamos hacer? ¿Nos estaríamos complicando la vida?" / "Tampoco está en lo que pide la guía de corrección, ¿no?" → revisamos juntos el enunciado y la guía de corrección, también lo que piden de forma indirecta.
- "¿Tenemos que hacer eso seguro? ¿Tienen razón?" → solo aceptamos que `DELETE /alertas` devuelva 200 siempre. Propusimos el nombre «FUERA DE SERVICIO (CLIMA ADVERSO)» para el estado nuevo.

**Cifrado, TLS y autenticación con token**
- "¿Cómo debería entrar el Monitor en la Central ahora que hay Registry? ¿Le doy la credencial o el token?" → token del Registry por un socket TLS y, si vale, la Central entrega una clave simétrica propia de la estación. Lo implementamos mano a mano con la IA.
- "¿Para qué ciframos con Fernet si ya hay TLS?" → TLS protege el canal y el token; Fernet, cada mensaje con la clave de su estación, también por Kafka.
- "¿Cómo deberíamos cifrar los mensajes entre la Central y las estaciones? ¿Qué algoritmo usamos y dónde guardamos las claves?" → Fernet (AES + HMAC) con una clave por estación guardada en la BD, nunca en el código.
- "¿Cómo ponemos TLS en el socket sin tener un dominio?" → certificado autofirmado con la IP en el SAN, que el cliente fija.
- "¿Cómo hacemos que el token caduque sin cortar los riegos?" → renovación al 80 % por la misma conexión con `RENOVAR`, y `KO#TOKEN_CADUCADO` si no se ha renovado.

**Kafka cifrado, revocación y auditoría**
- "¿Está todo bien en mi rama hasta aquí?" → la IA encontró que `desconectar` y `cambiar_fuga` se llamaban con la IP antes de aceptarla (TypeError) y que faltaban los estados nuevos en `COLORES`. Lo corregimos.
- Adaptamos los comentarios del código a nuestra manera de escribirlos y cambiamos el evento de fin de riego a `RIEGO_FINALIZADO`, que se entiende mejor en la auditoría.
- "¿Mi compañero necesita algo de mi parte con urgencia o vamos más o menos a la par?"
- "¿Cómo ciframos lo que va por Kafka si cada estación tiene su clave?" → un sobre con el `id_ws` en claro y los datos cifrados.
- "¿Cómo debería funcionar «restaurar claves» y qué pasa si la estación está regando?" → SIN CLAVE, se corta el riego y la estación vuelve con una clave nueva al autenticarse.
- "¿Cómo detectamos que la clave no coincide en un extremo?" → ERROR DE CLAVE cuando un mensaje no se descifra, sin cortar la conexión, para que se recupere sola.
- "¿Cómo planteamos el registro de auditoría para que cumpla lo que pide el enunciado?" → una línea JSON por evento con fecha, quién, IP, acción y detalle, en un fichero compartido que la API publica.


**Dividir la Central en módulos**
- "La Central está quedando muy grande, ¿sería interesante separarla por módulos? ¿Entra dentro de lo legal con las prácticas?" → la idea fue nuestra: con un fichero de 800 líneas, en la corrección nos costaría encontrar cada parte. La IA confirmó que no lo prohíben ni el enunciado ni la guía de corrección.
- El reparto lo hicimos mano a mano con la IA, que propuso los ficheros de cada módulo: `estado` (lo compartido), `monitores` (sockets TLS), `ordenes` (consola y panel), `clima` (alertas), `paneles` (lo que se enseña) y `WM_Central.py` solo para el arranque. Nos explicó la regla de usar `estado.X` para las variables que cambian al arrancar. Lo integramos y probamos nosotros (`py_compile` y arrancando la Central) y lo subimos en nuestros commits.
- "Ya dividida, ¿debería partirla más?" / "¿Riegos podríamos dividirlo un poco más?" → separamos `riegos` en `peticiones` (con los FO) y `engines` (con los Engine), que eran dos conversaciones de Kafka distintas.
- "¿No me recomiendas dividir monitores?" → se quedó entero: es una sola conversación (el socket de cada Monitor).

**API_Central y despliegue en la nube**
- "Aparte de la API y la nube, ¿qué nos falta?" / "Ya vamos a probar, ¿no?" → al revisar main antes de desplegar, la IA encontró el nombre del certificado mal escrito en el `Dockerfile`, que el Front no aceptaba el certificado autofirmado (`NODE_EXTRA_CA_CERTS`) y que faltaba `.env` en el `.gitignore`. Lo arreglamos nosotros.
- "En AWS aún tengo lo de la práctica anterior, ¿lo pongo dentro o creo uno nuevo?" / "Tengo `generar.sh` pero no `cert.pem` subido, ¿no?" → desplegamos nosotros la R2 en la EC2: limpiar la R1, clonar, generar el certificado y la clave de la API, y abrir los puertos.
- "La clave larga, ¿de dónde la saco?" / "¿Y la de OpenWeather?" → las dos en variables de entorno, nunca en el repositorio.
- "¿Cómo deberíamos plantear la API_Central: dentro de la Central o como proceso aparte?" → proceso aparte, que lee el estado de la Central y le manda órdenes, para que solo la Central cambie estados.
- "¿Cómo protegemos las escrituras de la API sin complicarlo?" → cabecera `X-API-Key` comparada con `hmac.compare_digest`; las lecturas, libres.
- "¿Qué pasa con la API si se cae la Central?" → responde 503, y lo que viene de la BD sigue funcionando.
- "¿Cómo desplegamos la R2 en AWS sin subir secretos al repositorio?" → `cert.pem` en git; `clave.pem` y `.env` solo en la EC2; todo con `docker compose`.

**Pruebas**
- Hicimos las pruebas contra la nube y consultamos a la IA cada resultado que no entendíamos: alta y token, riego cifrado (en Kafka solo se ve `id_ws` y `gAAAA…`), revocar y volver a autenticar, clave distinta en un extremo, alerta de clima con riego en marcha, API sin clave (401) y caída de un Monitor.
- "¿A qué segundo se renueva el token si es al 80 %?" → a los 960 s de 1200; lo comprobamos en la Central.
- "Si lo piden, ¿tenemos que arreglarlo?" → la auditoría ya tenía la IP de la WS y del FO; añadimos también la de WM_W.
- "Al final no hace falta pedir litros, ¿no?" → decidimos quitarlo del FO.
- "¿Qué nos queda para que esté todo limpio para entregar?" / "¿El README está bien o se ha quedado corto como en la práctica anterior?" → lo ampliamos con el paso a paso y los comandos de Docker de todos los módulos.

**Estudio**
- "Explícame de cero a experto cómo era el código y cómo es ahora, para poder comprender todo lo que ha hecho mi compañero" → la IA preparó una página de estudio con el mapa del sistema, el código línea a línea.

**Dudas que nos resolvió la IA**
Con explicaciones y vídeos cortos de cada parte:
- Kafka: ¿por qué el FO no recibía las respuestas hasta hacer `docker restart`? ¿Qué es la asignación de particiones? ¿`latest` o `earliest`?
- Central: ¿cuándo se reutiliza y cuándo se rechaza una estación con un id repetido? ¿Por qué el caudal lo valida la Central? ¿Por qué no se borra una estación conectada?
- Panel y laboratorio: ¿cómo hace un botón lo mismo que una orden de consola? ¿Cómo añade WM_Lab estaciones con todo en marcha? ¿Por qué `arrancar.sh` espera a los puertos de la nube?
- Certificados y Kafka: ¿dónde se genera el certificado y por qué solo se sube `cert.pem`? ¿Qué va cifrado por Kafka y qué no?
- Cifrado: ¿qué aporta el HMAC además del AES? ¿Qué significa fijar un certificado autofirmado?
- Autenticación: ¿qué diferencia hay entre credencial, token y clave simétrica? ¿Cómo comprueba la Central el token sin llamar al Registry? ¿Qué pasa si caduca con la estación conectada?
- Revocación: ¿por qué el sobre lleva el `id_ws` en claro? ¿Qué pasa al revocar una clave en mitad de un riego? ¿Y si la clave cambia solo en un extremo?
- Auditoría: ¿qué lleva cada evento y por qué una línea JSON?
- API y estados: ¿qué significan 401, 404 y 503? ¿Por qué la API no escribe en la BD? ¿Por qué `hmac.compare_digest`? ¿En qué orden se decide el estado de una estación?
- Nube: ¿cómo comparten la BD la Central, el Registry y la API? ¿Qué secretos quedan fuera del repositorio?
