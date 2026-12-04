"""Configuración e identificación del estudiante.

El parámetro de personalización (puerto base) se calcula a partir del carné,
así que cambiar CARNE cambia efectivamente los puertos usados por defecto.
"""

CARNE = "C00631"
VARIANTE = "B - Compartidor de archivos P2P"

HOST = "127.0.0.1"
TAMANO_MAXIMO = 64 * 1024        # 64 KiB por archivo (alcance de la consigna)
TIMEOUT_SEGUNDOS = 5.0           # timeout de conexión y de lectura
LARGO_MAXIMO_CABECERA = 4096     # una cabecera JSON nunca debería ser más larga


def suma_digitos(carne: str) -> int:
    """Suma todos los dígitos numéricos del carné, ignorando letras."""
    return sum(int(c) for c in carne if c.isdigit())


def puerto_base(carne: str = CARNE) -> int:
    """Puerto base = 12000 + (suma de dígitos del carné * 10)."""
    return 12000 + suma_digitos(carne) * 10


PUERTO_BASE = puerto_base()      # C00631 -> 0+0+6+3+1 = 10 -> 12100
