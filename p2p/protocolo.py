"""Protocolo de mensajes sobre TCP.

Formato:
  * Cada solicitud y cada cabecera de respuesta es un objeto JSON en UTF-8
    terminado en un salto de línea (b"\\n").
  * En OBTENER, después de la cabecera {"estado": "OK", "tamano": N, ...}
    vienen exactamente N bytes del archivo.

TCP es un flujo de bytes: recv(n) puede devolver menos de n bytes, o puede
devolver en un mismo bloque el final de la cabecera y el inicio del archivo.
Por eso CanalTCP guarda un búfer interno: lo que sobra después del salto de
línea NO se descarta, sino que se entrega en la siguiente lectura de bytes.
"""

import json
import socket

from .config import LARGO_MAXIMO_CABECERA

# Comandos
LISTAR = "LISTAR"
OBTENER = "OBTENER"

# Estados de respuesta
OK = "OK"
ERROR = "ERROR"

_TAMANO_BLOQUE = 4096


class ErrorProtocolo(Exception):
    """Mensaje mal formado o que no respeta el protocolo."""


class ConexionCerrada(Exception):
    """El otro extremo cerró la conexión antes de completar el mensaje."""


class CanalTCP:
    """Envuelve un socket y ofrece lectura de líneas y de bytes exactos."""

    def __init__(self, sock: socket.socket):
        self.sock = sock
        self._bufer = bytearray()

    # --- envío ---------------------------------------------------------
    def enviar_json(self, mensaje: dict) -> None:
        datos = json.dumps(mensaje, ensure_ascii=False).encode("utf-8") + b"\n"
        self.sock.sendall(datos)

    def enviar_bytes(self, datos: bytes) -> None:
        self.sock.sendall(datos)

    # --- recepción -----------------------------------------------------
    def _recibir_mas(self) -> None:
        bloque = self.sock.recv(_TAMANO_BLOQUE)
        if not bloque:
            raise ConexionCerrada("la conexión se cerró antes de tiempo")
        self._bufer.extend(bloque)

    def leer_linea(self, largo_maximo: int = LARGO_MAXIMO_CABECERA) -> bytes:
        """Lee hasta el primer b"\\n" (sin incluirlo). Lo demás queda en el búfer."""
        while True:
            pos = self._bufer.find(b"\n")
            if pos != -1:
                linea = bytes(self._bufer[:pos])
                del self._bufer[: pos + 1]
                return linea
            if len(self._bufer) > largo_maximo:
                raise ErrorProtocolo("cabecera demasiado larga o sin salto de línea")
            self._recibir_mas()

    def leer_json(self) -> dict:
        linea = self.leer_linea()
        try:
            mensaje = json.loads(linea.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ErrorProtocolo(f"JSON inválido: {exc}") from exc
        if not isinstance(mensaje, dict):
            raise ErrorProtocolo("se esperaba un objeto JSON")
        return mensaje

    def leer_exacto(self, n: int) -> bytes:
        """Lee exactamente n bytes, insistiendo ante lecturas parciales."""
        while len(self._bufer) < n:
            try:
                self._recibir_mas()
            except ConexionCerrada as exc:
                raise ConexionCerrada(
                    f"se recibieron {len(self._bufer)} de {n} bytes"
                ) from exc
        datos = bytes(self._bufer[:n])
        del self._bufer[:n]
        return datos
