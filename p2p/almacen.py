"""Acceso a las carpetas locales del nodo (lógica de archivos, sin red).

Toda la validación de nombres vive aquí, para que ni el servidor ni el cliente
toquen rutas directamente.
"""

import os
from pathlib import Path

from .config import TAMANO_MAXIMO


class NombreInvalido(Exception):
    """El nombre pedido no es un nombre simple de archivo."""


class ArchivoNoEncontrado(Exception):
    """El archivo no existe en la carpeta compartida."""


class ArchivoDemasiadoGrande(Exception):
    """El archivo supera el tamaño máximo permitido."""


_CARACTERES_PROHIBIDOS = set('/\\:*?"<>|\0')


def validar_nombre(nombre) -> str:
    """Acepta solo nombres simples: sin rutas, separadores, '..' ni unidades."""
    if not isinstance(nombre, str) or not nombre.strip():
        raise NombreInvalido("el nombre de archivo está vacío")
    if nombre in (".", "..") or ".." in nombre:
        raise NombreInvalido(f"nombre no permitido: {nombre!r}")
    if any(c in _CARACTERES_PROHIBIDOS for c in nombre):
        raise NombreInvalido(f"el nombre contiene separadores o caracteres no permitidos: {nombre!r}")
    if os.path.isabs(nombre) or Path(nombre).name != nombre:
        raise NombreInvalido(f"solo se aceptan nombres simples: {nombre!r}")
    if len(nombre) > 255:
        raise NombreInvalido("nombre demasiado largo")
    return nombre


class CarpetaCompartida:
    """Archivos que el nodo ofrece a los demás (carpeta compartidos/)."""

    def __init__(self, ruta: Path, tamano_maximo: int = TAMANO_MAXIMO):
        self.ruta = Path(ruta).resolve()
        self.ruta.mkdir(parents=True, exist_ok=True)
        self.tamano_maximo = tamano_maximo

    def listar(self) -> list[str]:
        """Nombres de archivos regulares de primer nivel (sin subcarpetas)."""
        return sorted(
            p.name for p in self.ruta.iterdir()
            if p.is_file() and not p.is_symlink() and not p.name.startswith(".")
        )

    def ruta_segura(self, nombre: str) -> Path:
        """Devuelve la ruta del archivo garantizando que esté dentro de la carpeta."""
        validar_nombre(nombre)
        ruta = (self.ruta / nombre).resolve()
        if ruta.parent != self.ruta:
            raise NombreInvalido(f"el archivo no pertenece a la carpeta compartida: {nombre!r}")
        if not ruta.is_file() or (self.ruta / nombre).is_symlink():
            raise ArchivoNoEncontrado(f"no existe el archivo compartido: {nombre}")
        return ruta

    def leer(self, nombre: str) -> bytes:
        ruta = self.ruta_segura(nombre)
        tamano = ruta.stat().st_size
        if tamano > self.tamano_maximo:
            raise ArchivoDemasiadoGrande(
                f"{nombre} mide {tamano} bytes; el máximo es {self.tamano_maximo}"
            )
        return ruta.read_bytes()


class CarpetaDescargas:
    """Archivos recibidos de otros nodos (carpeta descargas/).

    Política de sobrescritura: NUNCA se sobrescribe. Si el nombre ya existe,
    se guarda como "nombre (1).ext", "nombre (2).ext", etc.
    """

    def __init__(self, ruta: Path):
        self.ruta = Path(ruta).resolve()
        self.ruta.mkdir(parents=True, exist_ok=True)

    def _nombre_libre(self, nombre: str) -> Path:
        destino = self.ruta / nombre
        base, ext = os.path.splitext(nombre)
        i = 1
        while destino.exists():
            destino = self.ruta / f"{base} ({i}){ext}"
            i += 1
        return destino

    def guardar(self, nombre: str, datos: bytes) -> Path:
        """Guarda los bytes sin sobrescribir. Devuelve la ruta final."""
        validar_nombre(nombre)
        destino = self._nombre_libre(nombre)
        # Se escribe primero un temporal y luego se renombra: así nunca queda
        # un archivo a medias con el nombre final.
        temporal = destino.with_name(destino.name + ".parcial")
        temporal.write_bytes(datos)
        os.replace(temporal, destino)
        return destino
