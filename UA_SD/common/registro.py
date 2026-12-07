import hashlib
import hmac
import os
import sqlite3
import time
import secrets

TOKEN_MIN = float(os.environ.get("WM_TOKEN_MIN", 20))
DB = os.environ.get("WM_DB", "wm_central.db")  # Ruta del fichero de la base de datos

# Abre una conexion con la base de datos, se abre 1 por cada operacion y se cierra sola
# Asi Registry y central pueden usar el mismo fichero sin compartir objetos entre los hilos


def _conexion():
    c = sqlite3.connect(
        DB, timeout=10
    )  # Espera hasta 10 segundos si el fichero esta ocupado
    c.execute(
        "PRAGMA journal_mode=WAL"
    )  # Permite que uno pueda leer mientras otro escribe
    return c


# Crea la tabla (Si no existe)


def crear_tabla():
    with _conexion() as c:
        c.execute("""
            CREATE TABLE IF NOT EXISTS registro_ws(
                id TEXT PRIMARY KEY,
                ubicacion TEXT NOT NULL,
                cred_hash TEXT NOT NULL,
                alta TEXT DEFAULT CURRENT_TIMESTAMP, token_hash TEXT, token_expira REAL)""")

        for columna in ("token_hash TEXT", "token_expira REAL"):
            try:
                c.execute(f"ALTER TABLE registro_ws ADD COLUMN {columna}")

            except sqlite3.OperationalError:
                pass


# Convierte la credencial en SHA-256
def hash_credencial(credencial):
    return hashlib.sha256(credencial.encode()).hexdigest()


# Da de alta a una estacion, si ya existe devuelve False, si se crea devuelve True
def alta(id_ws, ubicacion, credencial):
    try:
        with _conexion() as c:
            c.execute(
                "INSERT INTO registro_ws(id, ubicacion, cred_hash) VALUES(?,?,?)",
                (id_ws, ubicacion, hash_credencial(credencial)),
            )
        return True

    except sqlite3.IntegrityError:  # La excepcion salta si la clave primaria ya existe, por lo que tendria el mismo id una estacion ya registrada
        return False


# Comprueba id + credencial, vamos, la autentificacion que usa la central, devuelve la estacion si los dos son correctos, o None si no lo son
def verificar(id_ws, credencial):
    with _conexion() as c:
        fila = c.execute(
            "SELECT ubicacion, cred_hash FROM registro_ws WHERE id = ?", (id_ws,)
        ).fetchone()

    if (
        fila
        and credencial
        and hmac.compare_digest(fila[1], hash_credencial(credencial))
    ):  # compare_digest compara en tiempo constante
        return fila[0]  # Devuelve la ubicacion de la estacion

    return None  # Devuelve None si no se encuentra la estacion o las credenciales no coinciden


# El nuevo token que sobreescribe al anterior
def nuevo_token(id_ws):
    token = secrets.token_hex(32)
    valido_s = int(TOKEN_MIN * 60)

    with _conexion() as c:
        c.execute(
            "UPDATE registro_ws SET token_hash=?, token_expira=? WHERE id=?",
            (hash_credencial(token), time.time() + valido_s, id_ws),
        )

    return token, valido_s


# La usa
def verificar_token(id_ws, token):
    with _conexion() as c:
        fila = c.execute(
            "SELECT ubicacion, token_hash, token_expira FROM registro_ws WHERE id=?",
            (id_ws,),
        ).fetchone()

        if fila is None:
            return None, "no esta dada de alta en el Registry"

        if (
            not token
            or not fila[1]
            or not hmac.compare_digest(fila[1], hash_credencial(token))
        ):
            return None, "token incorrecto"

        if time.time() > fila[2]:
            return None, " ha caducado el token"

        return fila[0], None


# Devuelve los datos públicos de una estacion
def obtener(id_ws):
    with _conexion() as c:
        fila = c.execute(
            "SELECT id, ubicacion, alta, token_expira FROM registro_ws WHERE id = ?",
            (id_ws,),
        ).fetchone()
        return (
            {
                "id": fila[0],
                "ubicacion": fila[1],
                "alta": fila[2],
                "token_expira": fila[3],
            }
            if fila
            else None
        )


# Cambia la ubi de la estacion
def cambiar_ubicacion(id_ws, nueva_ubicacion):
    with _conexion() as c:
        c.execute(
            "UPDATE registro_ws SET ubicacion = ? WHERE id = ?",
            (nueva_ubicacion, id_ws),
        )  # Simplemente hacemos una update para cambiar la ubi por una nueva


# Da de baja a una estacion
def baja(id_ws):
    with _conexion() as c:
        c.execute(
            "DELETE FROM registro_ws WHERE id = ?", (id_ws,)
        )  # Es un delete para borrar su fila, y a partir de ahi la central ya no la reconocera y no podra autenticarse
