#!/usr/bin/env python3
"""Genera vectores.json con una implementación independiente de la de Go.

Uso: python3 generar_vectores.py > vectores.json   (pide el paquete cryptography)
El formato está en docs/formato-seguridad.md. Las claves son solo de prueba.
"""
import base64, hashlib, hmac, json, struct
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

CLAVE1, CLAVE2 = bytes(range(32)), bytes(range(100, 132))


def derivar(clave, uso, kid, largo):
    info = f"sensorwave/{uso}/{kid}".encode()
    return HKDF(hashes.SHA256(), largo, None, info).derive(clave)


def sello(clave, kid, sentido, cab, cifrado):
    campos = [cab["tipo"].encode(), kid.encode(), cab["topico"].encode(), bytes([cab["qos"]]),
              bytes([cab["interno"]]), bytes([cab["original"]]), cab["mensajeId"].encode(), cifrado]
    datos = b"".join(struct.pack(">I", len(c)) + c for c in campos)
    return hmac.new(derivar(clave, "sellar/" + sentido, kid, 32), datos, hashlib.sha256).digest()[:16]


def bloque(clave, kid, sentido, cab, numero, azar, contenido):
    inicial = struct.pack(">Q", numero) + azar + bytes(4)
    c = Cipher(algorithms.AES(derivar(clave, "cifrar/" + sentido, kid, 16)), modes.CTR(inicial)).encryptor()
    cifrado = inicial[:12] + c.update(contenido) + c.finalize()
    return cifrado + sello(clave, kid, sentido, cab, cifrado)


def cab(tipo="mensaje", topico="", qos=0, interno=False, original=False, mensajeId=""):
    return dict(tipo=tipo, topico=topico, qos=qos, interno=interno, original=original, mensajeId=mensajeId)


def caso(nombre, clave, kid, sentido, c, numero, azar, contenido):
    return dict(nombre=nombre, clave=clave.hex(), kid=kid, sentido=sentido, cabecera=c, numero=numero,
                azar=azar.hex(), contenido=contenido.hex(),
                bloque=bloque(clave, kid, sentido, c, numero, azar, contenido).hex())


enc = cab(topico="inv1/valvula1/comando", qos=1, mensajeId="a1b2", original=True)
validos = [
    caso("vacio", CLAVE1, "sensor1", "ida", cab(topico="t"), 1, bytes(4), b""),
    caso("temperatura", CLAVE1, "sensor1", "ida", cab(topico="inv1/sensor1/temperatura", original=True),
         1767052800000000, b"\xde\xad\xbe\xef", b"23.5"),
    caso("encender ida", CLAVE1, "borde", "ida", enc, 2, b"\1\2\3\4", b"encender"),
    caso("encender vuelta", CLAVE2, "valvula1", "vuelta", cab(topico="inv1/valvula1/comando", qos=1, mensajeId="a1b2"),
         3, b"\5\6\7\x08", b"encender"),
    caso("16 bytes", CLAVE1, "sensor1", "ida", cab(topico="t"), 4, b"abcd", bytes(16)),
    caso("17 bytes", CLAVE1, "sensor1", "ida", cab(topico="t"), 5, b"abcd", bytes(17)),
    caso("300 bloques", CLAVE1, "sensor1", "ida", cab(topico="t"), 6, b"abcd", bytes(i % 251 for i in range(4801))),
    caso("numero grande", CLAVE1, "sensor1", "ida", cab(topico="t"), 2**53 - 1, b"\xff" * 4, b"x" * 40),
    caso("utf8", CLAVE1, "sensor1", "ida", cab(topico="huerta/ñandú", interno=True), 7, b"abcd", "año".encode()),
]

base = validos[2]
b = bytes.fromhex(base["bloque"])


def invalido(motivo, **cambios):
    return {**{k: base[k] for k in ("clave", "kid", "sentido", "cabecera", "bloque")}, "motivo": motivo, **cambios}


def con(**c):
    return dict(cabecera={**enc, **c})


invalidos = [
    invalido("contenido alterado", bloque=(b[:12] + bytes([b[12] ^ 1]) + b[13:]).hex()),
    invalido("numero alterado", bloque=(b[:7] + bytes([b[7] ^ 1]) + b[8:]).hex()),
    invalido("azar alterado", bloque=(b[:8] + bytes([b[8] ^ 1]) + b[9:]).hex()),
    invalido("sello alterado", bloque=(b[:-1] + bytes([b[-1] ^ 1])).hex()),
    invalido("sello recortado", bloque=b[:-1].hex()),
    invalido("un byte de mas", bloque=(b + b"\0").hex()),
    invalido("menos de 28 bytes", bloque=b[:27].hex()),
    invalido("vacio", bloque=""),
    invalido("otro topico", **con(topico="inv1/valvula2/comando")),
    invalido("otro qos", **con(qos=0)),
    invalido("interno cambiado", **con(interno=True)),
    invalido("original cambiado", **con(original=False)),
    invalido("otro mensajeId", **con(mensajeId="a1b3")),
    invalido("otro tipo", **con(tipo="suscribir")),
    invalido("letra corrida entre campos", **con(topico="inv1/valvula1/comand", mensajeId="oa1b2")),
    invalido("otro kid con la misma clave", kid="sensor1"),
    invalido("otra clave", clave=CLAVE2.hex()),
    invalido("sentido invertido", sentido="vuelta"),
]

N, R, V = "nuevo", "repetido", "viejo"
secuencias = [
    dict(nombre="en orden", ultimo=0, numeros=[1, 2, 3], resultados=[N, N, N]),
    dict(nombre="repetidos", ultimo=0, numeros=[5, 5, 6, 5], resultados=[N, R, N, R]),
    dict(nombre="desordenados", ultimo=0, numeros=[10, 8, 9, 8], resultados=[N, N, N, R]),
    dict(nombre="borde de la ventana", ultimo=0, numeros=[2000, 977, 976, 977], resultados=[N, N, V, R]),
    dict(nombre="despues de reiniciar", ultimo=100, numeros=[100, 99, 101, 101, 50], resultados=[V, V, N, R, V]),
    dict(nombre="salto grande", ultimo=0, numeros=[1, 1000000, 1, 999999, 1000000], resultados=[N, N, V, N, R]),
    dict(nombre="una vuelta exacta", ultimo=0, numeros=[1, 1025, 2, 1], resultados=[N, N, N, V]),
    dict(nombre="cero", ultimo=0, numeros=[0], resultados=[V]),
]

cred = cab(tipo="suscribir", topico="inv1/valvula1/comando")
credenciales = [dict(clave=CLAVE2.hex(), kid="valvula1", cabecera=cred, numero=9, azar="0a0b0c0d",
                     texto=base64.urlsafe_b64encode(bloque(CLAVE2, "valvula1", "ida", cred, 9, b"\n\x0b\x0c\r", b"")).rstrip(b"=").decode())]
print(json.dumps(dict(casos_validos=validos, casos_invalidos=invalidos, secuencias=secuencias,
                      credenciales=credenciales), ensure_ascii=False, indent=1))
