#!/bin/bash
#########################################################################
# Arranca este PC del laboratorio (Fase 0): construye la imagen y abre el panel WM_Lab,
# desde el que se añaden estaciones y operarios con botones (tambien con el sistema en marcha).
# Uso: ./arrancar.sh [estaciones] [operarios]      ejemplo: ./arrancar.sh 3 2
# Sin numeros solo abre el panel. Ya NO borra lo que hubiera: lo que esta lanzado se queda.
# Otra Central: WM_IP=192.168.1.40 ./arrancar.sh
#########################################################################
IP=${WM_IP:-3.218.31.175}       # IP de la Central y Kafka (AWS)
# python3 si existe, si no python (en Windows/Git Bash suele ser 'python')
PY=$(command -v python3 || command -v python)

#### 1. Esperar a que se pueda llegar a la Central y a Kafka (si no responden, se queda aqui reintentando)
for PUERTO in 5050 9092 8080 5000 5001; do
  # Prueba el puerto con nc; si no hay nc, con /dev/tcp de bash. until repite hasta que alguno funcione
  until nc -z -w 3 $IP $PUERTO 2>/dev/null || timeout 3 bash -c "echo > /dev/tcp/$IP/$PUERTO" 2>/dev/null; do
    echo "No llego a $IP:$PUERTO, reintentando... (comprueba la red y que la nube este encendida)"
    sleep 3
  done
  echo "Puerto $PUERTO OK"
done

#### 2. Imagen con el codigo actual
# Construye la imagen 'wm' con el codigo actual (la usan monitor, engine, FO y WM_W)
docker build -t wm . || exit 1

#### 3. Panel del laboratorio (si ya estaba abierto, no se abre otro)
# Si el panel ya responde en el 9000 no se abre otro
if ! curl -s http://localhost:9000/lista > /dev/null; then
  # WM_Lab en segundo plano (&) para que el script siga
  $PY WM_Lab/WM_Lab.py $IP &
  sleep 2
fi

#### 4. Lo que se pida por parametro, igual que pulsar los botones
# Solo si se paso un primer argumento y es mayor que 0
if [ -n "$1" ] && [ "$1" -gt 0 ]; then
  # Es lo mismo que el boton 'Añadir estaciones' del panel
  curl -s -X POST --data "{\"cuantas\": $1}" http://localhost:9000/accion/estaciones; echo
fi
# Segundo argumento: operarios
if [ -n "$2" ] && [ "$2" -gt 0 ]; then
  curl -s -X POST --data "{\"cuantos\": $2}" http://localhost:9000/accion/operarios; echo
fi
echo "Listo. Panel de este PC: http://localhost:9000   Central: http://$IP:8080"
# Abre el navegador: open (Mac), xdg-open (Linux) o start (Windows); los errores se tiran
(open http://localhost:9000 || xdg-open http://localhost:9000 || start http://localhost:9000) >/dev/null 2>&1
# wait mantiene el script vivo mientras viva WM_Lab
wait
