#########################################################################
# Los cinco estados de una estacion. Se guardan como texto para poder
# mandarlos tal cual por kafka y guardarlos en la BD
#########################################################################
DISPONIBLE = "DISPONIBLE" #verde: lista para regar
REGANDO = "REGANDO" #verde parpadeando: esta regando
FUGA = "FUGA" #rojo: averia o fuga, no se puede regar
FUERA_DE_SERVICIO = "FUERA DE SERVICIO" #naranja: bloqueada por la central
DESCONECTADA = "DESCONECTADA" #gris: su monitor no esta conectado
SIN_CLAVE = "SIN CLAVE" #morado: la central le ha revocado la clave; fuera de servicio hasta que el monitor se vuelva a autenticar
CLIMA = "FUERA DE SERVICIO (CLIMA ADVERSO)" #azul: WM_W ha avisado de helada o lluvia; fuera de servicio hasta que se cancele la alerta (la guia de correccion dice "pasa a Fuera de Servicio")
ERROR_CLAVE = "ERROR DE CLAVE" #marron: la Central no entiende sus mensajes (clave distinta en los dos extremos); fuera de servicio hasta que vuelvan a coincidir


#########################################################################
# Una estacion tal como la ve la central
# No guarda el estado directamente: guarda lo que sabe de ella (si su monitor esta
# conectado, si tiene fuga, si esta bloqueada y si esta regando) y el estado se
# calcula a partir de eso en estado()
#########################################################################
class Station:
    def __init__(self, id,ubicacion, bloqueada=False):
        self.id = id #ST1, ST2...
        self.ubicacion = ubicacion #el parque o jardin
        self.bloqueada = bloqueada #True si la central la ha puesto fuera de servicio
        self.conectada = False #monitor conectado?
        self.fuga = False #Hay fduga?
        self.riego = None #se esta regando?
        self.sin_clave = False #True si la central le ha borrado la clave
        self.alerta_clima = None #"HELADA" o "LLUVIA" mientras haya alerta de WM_W
        self.ilegible = False #True mientras sus mensajes no se puedan descifrar (clave distinta en un extremo)


    #########################################################################
    # Calcula el estado. El orden de los if importa: lo primero que se cumple gana
    # Si no esta conectada da igual lo demas (no sabemos nada de ella); una fuga va
    # por delante de bloqueada; y solo si no hay ningun problema miramos si riega
    #########################################################################
    def estado(self):
        if self.sin_clave: #sin clave no puede hacer nada, este o no conectada
            return SIN_CLAVE
        if not self.conectada:
            return DESCONECTADA
        if self.ilegible: #conectada, pero no se entiende lo que dice: no se le puede mandar nada
            return ERROR_CLAVE
        if self.fuga:
            return FUGA
        if self.bloqueada:
            return FUERA_DE_SERVICIO
        if self.riego: #si hay alerta de clima con un riego en marcha, el riego acaba con normalidad
            return REGANDO
        if self.alerta_clima: #y despues la estacion pasa a fuera de servicio por clima
            return CLIMA
        return DISPONIBLE