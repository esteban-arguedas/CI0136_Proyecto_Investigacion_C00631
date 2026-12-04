"""Cliente TCP del nodo: pide LISTAR y OBTENER al nodo remoto.

No sabe nada de menús ni de carpetas: devuelve datos o lanza excepciones
claras que la interfaz traduce a mensajes para el usuario.
"""

import hashlib
import socket

from . import protocolo as proto
from .almacen import validar_nombre
from .config import HOST, TAMANO_MAXIMO, TIMEOUT_SEGUNDOS


class ErrorCliente(Exception):
    """Base de los errores que la interfaz muestra al usuario."""


class NodoNoDisponible(ErrorCliente):
    pass


class ErrorRemoto(ErrorCliente):
    """El nodo remoto respondió con estado ERROR."""


class TransferenciaFallida(ErrorCliente):
    """Desconexión, timeout o datos corruptos durante la transferencia."""


class ClienteNodo:
    def __init__(self, id_local: str, puerto_remoto: int, host: str = HOST,
                 timeout: float = TIMEOUT_SEGUNDOS):
        self.id_local = str(id_local)
        self.host = host
        self.puerto_remoto = puerto_remoto
        self.timeout = timeout

    def _conectar(self) -> socket.socket:
        try:
            sock = socket.create_connection((self.host, self.puerto_remoto), timeout=self.timeout)
        except (ConnectionRefusedError, socket.timeout, OSError) as exc:
            raise NodoNoDisponible(
                f"no se pudo conectar con {self.host}:{self.puerto_remoto} ({exc})"
            ) from exc
        sock.settimeout(self.timeout)
        return sock

    def _cabecera(self, canal: proto.CanalTCP) -> dict:
        try:
            respuesta = canal.leer_json()
        except socket.timeout as exc:
            raise TransferenciaFallida("el nodo remoto no respondió a tiempo") from exc
        except (proto.ConexionCerrada, proto.ErrorProtocolo, OSError) as exc:
            raise TransferenciaFallida(f"respuesta inválida: {exc}") from exc
        if respuesta.get("estado") == proto.ERROR:
            raise ErrorRemoto(respuesta.get("mensaje", "error sin mensaje"))
        if respuesta.get("estado") != proto.OK:
            raise TransferenciaFallida(f"estado desconocido en la respuesta: {respuesta!r}")
        return respuesta

    def listar_remoto(self) -> list[str]:
        with self._conectar() as sock:
            canal = proto.CanalTCP(sock)
            canal.enviar_json({"comando": proto.LISTAR, "origen": self.id_local})
            respuesta = self._cabecera(canal)
        archivos = respuesta.get("archivos")
        if not isinstance(archivos, list):
            raise TransferenciaFallida("la lista de archivos no tiene el formato esperado")
        return [str(a) for a in archivos]

    def obtener(self, nombre: str) -> bytes:
        validar_nombre(nombre)   # se valida también del lado del cliente
        with self._conectar() as sock:
            canal = proto.CanalTCP(sock)
            canal.enviar_json({"comando": proto.OBTENER, "archivo": nombre,
                               "origen": self.id_local})
            respuesta = self._cabecera(canal)
            tamano = respuesta.get("tamano")
            if not isinstance(tamano, int) or not 0 <= tamano <= TAMANO_MAXIMO:
                raise TransferenciaFallida(f"tamaño anunciado inválido: {tamano!r}")
            try:
                datos = canal.leer_exacto(tamano)
            except socket.timeout as exc:
                raise TransferenciaFallida("timeout durante la transferencia") from exc
            except (proto.ConexionCerrada, OSError) as exc:
                raise TransferenciaFallida(f"desconexión durante la transferencia: {exc}") from exc
        esperado = respuesta.get("sha256")
        if esperado and hashlib.sha256(datos).hexdigest() != esperado:
            raise TransferenciaFallida("el SHA-256 recibido no coincide con el anunciado")
        return datos
