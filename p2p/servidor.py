"""Servidor TCP del nodo: atiende LISTAR y OBTENER de otros nodos.

Corre en un hilo propio para que el menú siga disponible. Cada conexión se
atiende en un hilo aparte, con timeout, así que un cliente lento o caído no
bloquea al resto.
"""

import hashlib
import socket
import threading

from . import protocolo as proto
from .almacen import (ArchivoDemasiadoGrande, ArchivoNoEncontrado,
                      CarpetaCompartida, NombreInvalido)
from .config import HOST, TIMEOUT_SEGUNDOS


class ServidorNodo:
    def __init__(self, id_nodo: str, compartida: CarpetaCompartida,
                 puerto: int, host: str = HOST,
                 timeout: float = TIMEOUT_SEGUNDOS, log=print):
        self.id_nodo = str(id_nodo)
        self.compartida = compartida
        self.host = host
        self.puerto = puerto
        self.timeout = timeout
        self.log = log
        self._sock: socket.socket | None = None
        self._detener = threading.Event()
        self._hilo: threading.Thread | None = None

    # --- ciclo de vida -------------------------------------------------
    def iniciar(self) -> int:
        """Abre el puerto y comienza a escuchar. Devuelve el puerto real."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind((self.host, self.puerto))   # OSError si el puerto está ocupado
        sock.listen()
        sock.settimeout(0.5)                  # para revisar periódicamente _detener
        self._sock = sock
        self.puerto = sock.getsockname()[1]   # útil si se pidió el puerto 0
        self._hilo = threading.Thread(target=self._aceptar, name=f"servidor-{self.id_nodo}",
                                      daemon=True)
        self._hilo.start()
        return self.puerto

    def detener(self) -> None:
        self._detener.set()
        try:   # despierta a accept() de inmediato en lugar de esperar su timeout
            socket.create_connection((self.host, self.puerto), timeout=0.2).close()
        except OSError:
            pass
        if self._hilo:
            self._hilo.join(timeout=2)
        if self._sock:
            self._sock.close()

    def _aceptar(self) -> None:
        while not self._detener.is_set():
            try:
                conexion, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self._detener.is_set():
                conexion.close()
                break
            threading.Thread(target=self._atender, args=(conexion,), daemon=True).start()

    # --- atención de una conexión -----------------------------------------
    def _atender(self, conexion: socket.socket) -> None:
        with conexion:
            conexion.settimeout(self.timeout)
            canal = proto.CanalTCP(conexion)
            origen = "?"
            try:
                solicitud = canal.leer_json()
                origen = str(solicitud.get("origen", "?"))
                comando = solicitud.get("comando")
                if comando == proto.LISTAR:
                    self._listar(canal, origen)
                elif comando == proto.OBTENER:
                    self._obtener(canal, origen, solicitud.get("archivo"))
                else:
                    self._error(canal, origen, str(comando), f"comando desconocido: {comando!r}")
            except proto.ErrorProtocolo as exc:
                self._error(canal, origen, "?", f"solicitud mal formada: {exc}")
            except (socket.timeout, proto.ConexionCerrada, OSError) as exc:
                self.log(f"[Nodo {self.id_nodo}] Conexión con nodo {origen} interrumpida: {exc}")

    def _listar(self, canal: proto.CanalTCP, origen: str) -> None:
        archivos = self.compartida.listar()
        canal.enviar_json({"estado": proto.OK, "archivos": archivos})
        self.log(f"[Nodo {self.id_nodo}] Nodo {origen} -> Nodo {self.id_nodo} | LISTAR | "
                 f"{len(archivos)} archivo(s) | OK")

    def _obtener(self, canal: proto.CanalTCP, origen: str, nombre) -> None:
        try:
            datos = self.compartida.leer(nombre)
        except (NombreInvalido, ArchivoNoEncontrado, ArchivoDemasiadoGrande) as exc:
            self._error(canal, origen, f"OBTENER {nombre!r}", str(exc))
            return
        canal.enviar_json({"estado": proto.OK, "tamano": len(datos),
                           "sha256": hashlib.sha256(datos).hexdigest()})
        canal.enviar_bytes(datos)
        self.log(f"[Nodo {self.id_nodo}] Nodo {self.id_nodo} -> Nodo {origen} | OBTENER {nombre} | "
                 f"{len(datos)} bytes enviados | OK")

    def _error(self, canal: proto.CanalTCP, origen: str, comando: str, mensaje: str) -> None:
        try:
            canal.enviar_json({"estado": proto.ERROR, "mensaje": mensaje})
        except OSError:
            pass
        self.log(f"[Nodo {self.id_nodo}] Nodo {origen} -> Nodo {self.id_nodo} | {comando} | "
                 f"ERROR: {mensaje}")
