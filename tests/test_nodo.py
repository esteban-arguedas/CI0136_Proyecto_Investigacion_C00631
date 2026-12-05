"""Pruebas automatizadas del compartidor P2P.

Cada prueba levanta dos nodos reales (servidor TCP en un hilo) sobre
puertos libres asignados por el sistema (puerto 0) y carpetas temporales,
así que no requieren interacción manual ni chocan con una demo en curso.

Ejecutar desde la raíz:  python -m unittest discover -s tests -v
"""

import hashlib
import os
import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path

from p2p import config
from p2p import protocolo as proto
from p2p.almacen import CarpetaCompartida, CarpetaDescargas, NombreInvalido, validar_nombre
from p2p.cliente import ClienteNodo, ErrorRemoto, NodoNoDisponible, TransferenciaFallida
from p2p.servidor import ServidorNodo

TIMEOUT_PRUEBA = 1.0


def silencio(*_args, **_kwargs):
    pass


class DosNodos(unittest.TestCase):
    """Arma nodo 1 y nodo 2 con carpetas temporales y servidores activos."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        base = Path(self._tmp.name)
        self.nodos = {}
        for id_nodo in ("1", "2"):
            compartida = CarpetaCompartida(base / f"nodo{id_nodo}" / "compartidos")
            descargas = CarpetaDescargas(base / f"nodo{id_nodo}" / "descargas")
            servidor = ServidorNodo(id_nodo, compartida, 0, timeout=TIMEOUT_PRUEBA, log=silencio)
            servidor.iniciar()
            self.nodos[id_nodo] = {"compartida": compartida, "descargas": descargas,
                                   "servidor": servidor}
        # cada cliente apunta al puerto del OTRO nodo
        self.cliente_1 = ClienteNodo("1", self.nodos["2"]["servidor"].puerto, timeout=TIMEOUT_PRUEBA)
        self.cliente_2 = ClienteNodo("2", self.nodos["1"]["servidor"].puerto, timeout=TIMEOUT_PRUEBA)

    def tearDown(self):
        for nodo in self.nodos.values():
            nodo["servidor"].detener()
        self._tmp.cleanup()

    def publicar(self, id_nodo: str, nombre: str, datos: bytes) -> None:
        (self.nodos[id_nodo]["compartida"].ruta / nombre).write_bytes(datos)


# ---------------------------------------------------------------------------
# (1) Funcionamiento normal
# ---------------------------------------------------------------------------
class PruebasFuncionamientoNormal(DosNodos):

    def test_listado_remoto_en_ambos_sentidos(self):
        self.publicar("1", "notas.txt", b"hola")
        self.publicar("1", "foto.png", b"\x89PNG")
        self.publicar("2", "datos.bin", b"\x00\x01")
        (self.nodos["2"]["compartida"].ruta / "subcarpeta").mkdir()   # no debe listarse

        self.assertEqual(self.cliente_2.listar_remoto(), ["foto.png", "notas.txt"])
        self.assertEqual(self.cliente_1.listar_remoto(), ["datos.bin"])

    def test_descarga_en_ambos_sentidos(self):
        self.publicar("1", "de_uno.txt", "Texto del nodo 1 con tildes: ñandú".encode("utf-8"))
        self.publicar("2", "de_dos.txt", b"Texto del nodo 2")

        datos_en_2 = self.cliente_2.obtener("de_uno.txt")          # 1 -> 2
        ruta_2 = self.nodos["2"]["descargas"].guardar("de_uno.txt", datos_en_2)
        datos_en_1 = self.cliente_1.obtener("de_dos.txt")          # 2 -> 1
        ruta_1 = self.nodos["1"]["descargas"].guardar("de_dos.txt", datos_en_1)

        self.assertEqual(ruta_2.read_bytes(), "Texto del nodo 1 con tildes: ñandú".encode("utf-8"))
        self.assertEqual(ruta_1.read_bytes(), b"Texto del nodo 2")
        self.assertEqual(ruta_2.parent, self.nodos["2"]["descargas"].ruta)

    def test_puerto_base_segun_carne(self):
        # C00631 -> 0+0+6+3+1 = 10 -> 12000 + 100 = 12100
        self.assertEqual(config.suma_digitos("C00631"), 10)
        self.assertEqual(config.puerto_base("C00631"), 12100)
        self.assertEqual(config.puerto_base("C30148"), 12160)   # ejemplo del enunciado (suma 16)
        self.assertEqual(config.PUERTO_BASE, config.puerto_base(config.CARNE))


# ---------------------------------------------------------------------------
# (2) Casos límite
# ---------------------------------------------------------------------------
class PruebasCasosLimite(DosNodos):

    def test_archivo_de_exactamente_64_kib_y_archivo_vacio(self):
        maximo = os.urandom(config.TAMANO_MAXIMO)
        self.publicar("1", "maximo.bin", maximo)
        self.publicar("1", "vacio.txt", b"")
        self.assertEqual(self.cliente_2.obtener("maximo.bin"), maximo)
        self.assertEqual(self.cliente_2.obtener("vacio.txt"), b"")

    def test_archivo_mayor_a_64_kib_se_rechaza(self):
        self.publicar("1", "grande.bin", b"x" * (config.TAMANO_MAXIMO + 1))
        with self.assertRaises(ErrorRemoto) as ctx:
            self.cliente_2.obtener("grande.bin")
        self.assertIn("máximo", str(ctx.exception))

    def test_varias_descargas_concurrentes(self):
        datos = {f"archivo{i}.bin": os.urandom(5000 + i) for i in range(8)}
        for nombre, contenido in datos.items():
            self.publicar("1", nombre, contenido)
        resultados, errores = {}, []

        def descargar(nombre):
            try:
                resultados[nombre] = self.cliente_2.obtener(nombre)
            except Exception as exc:   # se reporta abajo
                errores.append(exc)

        hilos = [threading.Thread(target=descargar, args=(n,)) for n in datos]
        for h in hilos:
            h.start()
        for h in hilos:
            h.join(timeout=5)
        self.assertEqual(errores, [])
        self.assertEqual(resultados, datos)

    def test_no_sobrescribe_descargas_existentes(self):
        descargas = self.nodos["2"]["descargas"]
        primera = descargas.guardar("notas.txt", b"version 1")
        segunda = descargas.guardar("notas.txt", b"version 2")
        self.assertNotEqual(primera, segunda)
        self.assertEqual(segunda.name, "notas (1).txt")
        self.assertEqual(primera.read_bytes(), b"version 1")
        self.assertEqual(segunda.read_bytes(), b"version 2")


# ---------------------------------------------------------------------------
# (3) Errores controlados
# ---------------------------------------------------------------------------
class PruebasErrores(DosNodos):

    def enviar_crudo(self, puerto: int, linea: bytes) -> dict:
        """Envía bytes tal cual (sin la validación del cliente) y lee la cabecera."""
        with socket.create_connection((config.HOST, puerto), timeout=TIMEOUT_PRUEBA) as s:
            s.sendall(linea)
            return proto.CanalTCP(s).leer_json()

    def test_archivo_inexistente(self):
        with self.assertRaises(ErrorRemoto) as ctx:
            self.cliente_2.obtener("no_existe.txt")
        self.assertIn("no existe", str(ctx.exception))

    def test_rutas_no_permitidas_rechazadas_por_el_servidor(self):
        # un archivo fuera de la carpeta compartida que NO debe poder leerse
        secreto = self.nodos["1"]["compartida"].ruta.parent / "archivo.txt"
        secreto.write_bytes(b"secreto")
        puerto = self.nodos["1"]["servidor"].puerto
        for nombre in ["../archivo.txt", "..\\archivo.txt", "/etc/passwd",
                       "C:\\Windows\\win.ini", "sub/archivo.txt", "..", "", None, 42]:
            with self.subTest(nombre=nombre):
                respuesta = self.enviar_crudo(
                    puerto, (f'{{"comando":"OBTENER","archivo":{proto.json.dumps(nombre)}}}\n').encode())
                self.assertEqual(respuesta["estado"], "ERROR")
                self.assertNotIn("tamano", respuesta)

    def test_rutas_no_permitidas_rechazadas_por_el_cliente(self):
        for nombre in ["../archivo.txt", "a/b.txt", "/abs.txt"]:
            with self.subTest(nombre=nombre), self.assertRaises(NombreInvalido):
                self.cliente_2.obtener(nombre)
        self.assertEqual(validar_nombre("notas.txt"), "notas.txt")

    def test_comando_desconocido_y_json_mal_formado(self):
        puerto = self.nodos["1"]["servidor"].puerto
        r1 = self.enviar_crudo(puerto, b'{"comando":"BORRAR"}\n')
        r2 = self.enviar_crudo(puerto, b"esto no es json\n")
        self.assertEqual(r1["estado"], "ERROR")
        self.assertEqual(r2["estado"], "ERROR")
        # el servidor sigue funcionando después de los errores
        self.assertEqual(self.cliente_2.listar_remoto(), [])

    def test_nodo_remoto_no_disponible(self):
        with socket.socket() as s:            # obtiene un puerto libre y lo suelta
            s.bind((config.HOST, 0))
            puerto_libre = s.getsockname()[1]
        cliente = ClienteNodo("1", puerto_libre, timeout=TIMEOUT_PRUEBA)
        inicio = time.monotonic()
        with self.assertRaises(NodoNoDisponible):
            cliente.listar_remoto()
        self.assertLess(time.monotonic() - inicio, TIMEOUT_PRUEBA + 1)

    def test_nodo_que_no_responde_produce_timeout(self):
        mudo = socket.socket()
        mudo.bind((config.HOST, 0))
        mudo.listen()                          # acepta en el backlog pero nunca responde
        try:
            cliente = ClienteNodo("1", mudo.getsockname()[1], timeout=0.3)
            inicio = time.monotonic()
            with self.assertRaises(TransferenciaFallida):
                cliente.obtener("algo.txt")
            self.assertLess(time.monotonic() - inicio, 2)
        finally:
            mudo.close()


# ---------------------------------------------------------------------------
# (4) Propiedad esencial: integridad de bytes (incluye lecturas parciales)
# ---------------------------------------------------------------------------
class ServidorFalso:
    """Servidor que responde a una sola conexión con una función dada."""

    def __init__(self, responder):
        self.sock = socket.socket()
        self.sock.bind((config.HOST, 0))
        self.sock.listen()
        self.puerto = self.sock.getsockname()[1]
        self.hilo = threading.Thread(target=self._uno, args=(responder,), daemon=True)
        self.hilo.start()

    def _uno(self, responder):
        conexion, _ = self.sock.accept()
        with conexion:
            proto.CanalTCP(conexion).leer_linea()
            responder(conexion)

    def cerrar(self):
        self.hilo.join(timeout=3)
        self.sock.close()


class PruebasIntegridad(DosNodos):

    def test_integridad_binaria_en_ambos_sentidos(self):
        todos_los_bytes = bytes(range(256)) * 40 + b"\n\r\n\x00{}\"\n"   # incluye \n y bytes nulos
        aleatorio = os.urandom(30000)
        self.publicar("1", "binario.bin", todos_los_bytes)
        self.publicar("2", "aleatorio.bin", aleatorio)

        ruta_en_2 = self.nodos["2"]["descargas"].guardar("binario.bin",
                                                         self.cliente_2.obtener("binario.bin"))
        ruta_en_1 = self.nodos["1"]["descargas"].guardar("aleatorio.bin",
                                                         self.cliente_1.obtener("aleatorio.bin"))

        self.assertEqual(ruta_en_2.read_bytes(), todos_los_bytes)
        self.assertEqual(ruta_en_1.read_bytes(), aleatorio)
        self.assertEqual(hashlib.sha256(ruta_en_1.read_bytes()).digest(),
                         hashlib.sha256(aleatorio).digest())

    def test_lecturas_parciales_byte_a_byte(self):
        contenido = b"linea1\nlinea2\n\x00\xff" * 20

        def goteo(conexion):
            datos = (f'{{"estado":"OK","tamano":{len(contenido)}}}\n').encode() + contenido
            conexion.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            for i in range(len(datos)):        # un byte por envío
                conexion.sendall(datos[i:i + 1])

        falso = ServidorFalso(goteo)
        try:
            self.assertEqual(ClienteNodo("x", falso.puerto, timeout=2).obtener("f.bin"), contenido)
        finally:
            falso.cerrar()

    def test_cabecera_y_archivo_en_un_solo_bloque(self):
        # La cabecera y los bytes llegan juntos: leer la cabecera no debe consumirlos
        contenido = b"\n\n{\"estado\":\"ERROR\"}\n"   # contenido que parece otra cabecera

        def junto(conexion):
            conexion.sendall((f'{{"estado":"OK","tamano":{len(contenido)}}}\n').encode() + contenido)

        falso = ServidorFalso(junto)
        try:
            self.assertEqual(ClienteNodo("x", falso.puerto, timeout=2).obtener("f.bin"), contenido)
        finally:
            falso.cerrar()

    def test_desconexion_durante_la_transferencia(self):
        def corta(conexion):
            conexion.sendall(b'{"estado":"OK","tamano":1000}\n' + b"a" * 10)   # y cierra

        falso = ServidorFalso(corta)
        try:
            with self.assertRaises(TransferenciaFallida) as ctx:
                ClienteNodo("x", falso.puerto, timeout=2).obtener("f.bin")
            self.assertIn("10 de 1000", str(ctx.exception))
        finally:
            falso.cerrar()
        # no quedó ningún archivo a medias en descargas
        self.assertEqual(list(self.nodos["2"]["descargas"].ruta.iterdir()), [])

    def test_sha256_no_coincide(self):
        def corrupto(conexion):
            conexion.sendall(b'{"estado":"OK","tamano":3,"sha256":"' + b"0" * 64 + b'"}\nabc')

        falso = ServidorFalso(corrupto)
        try:
            with self.assertRaises(TransferenciaFallida):
                ClienteNodo("x", falso.puerto, timeout=2).obtener("f.bin")
        finally:
            falso.cerrar()


if __name__ == "__main__":
    unittest.main()
