package sensorwaveql

import (
	"net/http"
	"sort"
	"strings"
)

// Los textos de HELP viven con el lenguaje: el servidor responde la ayuda de
// la versión de SensorWaveQL que ejecuta.

const ayudaGeneral = `SensorWaveQL: comandos (sin distinguir mayúsculas; ';' separa comandos, '--' comenta)

Series        CREATE SERIE, DROP SERIE, LIST SERIES, DESCRIBE      (HELP SERIES)
Datos         INSERT, SELECT                                       (HELP INSERT, HELP SELECT)
Reglas        CREATE RULE, ALTER RULE, DROP RULE, LIST RULES,
              ENABLE/DISABLE RULE <id>, ENABLE/DISABLE RULES       (HELP RULES)
Nodo          SET TAGS, SHOW TAGS, STATUS                          (HELP TAGS)
Despachador   LIST NODES                                           (HELP DESPACHADOR)
Tiempos       now, now-1h, fechas, duraciones                      (HELP TIEMPO)

En el borde están todos los comandos salvo LIST NODES.
En el despachador se consultan todos los nodos o, si se elige uno (USE NODE <id>
en el shell; USE NODE ALL vuelve a todos), solo ese. Los comandos que cambian un
nodo necesitan elegirlo antes. INSERT no está disponible: los datos nacen en el
borde.`

var temasAyuda = map[string]string{
	"SERIES": `Series

CREATE SERIE <path> TYPE <Boolean|Integer|Real|Text>
    [BLOCK_SIZE <n>] [COMPRESSION <alg>] [BLOCK_COMPRESSION <alg>]
    [TAGS clave=valor,...] [STORAGE_TIME <duración>]
  BLOCK_SIZE: puntos por bloque comprimido, de 1 a 10000 (100 por defecto).
    Cada bloque sube a la nube como un objeto.
  COMPRESSION: SinCompresion, DeltaDelta, Xor, RLE, Bits, Diccionario
  BLOCK_COMPRESSION: Ninguna, LZ4, ZSTD, Snappy, Gzip
  STORAGE_TIME: cuánto espera un bloque en el nodo antes de subir a la nube.
    Sin STORAGE_TIME (o 0) la serie es solo local: nunca sube. Un bloque
    nunca sube antes que la ventana más larga de las reglas del nodo.
  Si la serie ya existe, no se modifica.
DROP SERIE <path>                 borra la serie y sus datos
LIST SERIES [<patrón>] [WHERE tag:<clave> = <valor> {AND ...}]
DESCRIBE <path>

Patrones (los del middleware MQTT): '+' es un nivel, '#' cero o más niveles
al final. '*' no es un comodín. "#" no incluye las series del sistema
(swctl/...): se listan con LIST SERIES swctl/#.

Ejemplos:
  CREATE SERIE invernadero/temp TYPE Real COMPRESSION Xor STORAGE_TIME 7d
  LIST SERIES +/temp
  LIST SERIES WHERE tag:zona = norte`,

	"INSERT": `INSERT INTO <path> VALUES ([<tiempo>,] <valor>)

Sin tiempo se usa la hora del nodo. El valor debe ser del tipo de la serie:
un número, true/false o un texto entre comillas.
Se rechaza un tiempo anterior a 2020-01-01 o más de 10 minutos en el futuro
(los límites los configura el nodo).

Ejemplos:
  INSERT INTO invernadero/temp VALUES (23.5)
  INSERT INTO invernadero/temp VALUES (now-1h, 22.0)
  INSERT INTO bomba/estado VALUES ('2024-01-31T12:00:00Z', true)`,

	"SELECT": `SELECT * | LAST | <agregación>,... FROM <path o patrón>
    [WHERE time <op> <tiempo> {AND time <op> <tiempo>}]
    [GROUP BY <duración>] [LIMIT <n>]

  Agregaciones: AVG, MAX, MIN, SUM, COUNT. Operadores: >, >=, <, <=, =.
  Sin WHERE el rango va de 1970 a la hora actual. GROUP BY solo con
  agregaciones; LIMIT limita filas (o intervalos con GROUP BY).

Ejemplos:
  SELECT * FROM invernadero/temp WHERE time > now-1h LIMIT 100
  SELECT LAST FROM +/temp
  SELECT AVG, MAX FROM +/temp WHERE time > now-24h GROUP BY 1h`,

	"RULES": `Reglas

CREATE RULE <id> [NAME '<nombre>']
    WHEN <condición> {AND|OR <condición>}
    [RECOVER WHEN <condición> {AND|OR <condición>}]
    THEN <acción> {THEN <acción>}
    [ON RECOVER <acción> {THEN <acción>}]
    [ON NODATA <acción> {THEN <acción>}]
ALTER RULE <id> ...      misma forma; reemplaza la definición y conserva si
                         la regla está habilitada
DROP RULE <id>
ENABLE RULE <id> | DISABLE RULE <id>     una regla
ENABLE RULES | DISABLE RULES             el motor completo
LIST RULES

  Borrar o deshabilitar una regla, o borrar su serie, no envía ninguna orden: si
  estaba disparada, el actuador queda como estaba y se avisa.

  condición: AVG|MAX|MIN|SUM|COUNT|LAST(<patrón>) <op> <valor> WINDOW <duración> [ALL]
             (LAST compara el último valor dentro de la ventana)
  op: >, >=, <, <=, ==, !=
  acción: LOG|PUBLICAR_MQTT|PUBLICAR_HTTP|PUBLICAR_COAP '<destino>' [WITH clave=valor,...]

  En el patrón, {nombre} ocupa un nivel como '+' y forma un grupo por valor;
  el destino de la acción puede usar {nombre}. Sin ALL, alcanza con que cumpla
  una serie del grupo; en RECOVER WHEN tienen que cumplir todas. ALL junta las
  series del grupo en un valor antes de comparar, y no se admite con LAST: que
  todas estén por debajo de 40 es MAX(<patrón>) < 40 ... ALL. Cada grupo dispara sus acciones una vez al empezar
  a cumplirse, y vuelve a reposo al cumplir RECOVER WHEN o, si no está, cuando
  WHEN deja de cumplirse. En ese momento ejecuta ON RECOVER.

  ON NODATA se ejecuta una vez si el grupo entero no tiene datos en WINDOW. Sin
  esa cláusula, conserva su estado hasta que vuelvan. Conviene que WINDOW sea de
  2 a 3 veces el intervalo de envío. Para avisar de una sola serie callada:
  WHEN COUNT(<patrón>) == 0 WINDOW <duración>.

  Las reglas se evalúan después de guardar cada dato, y todas cada 30 s. Las
  acciones van en el orden escrito; si una falla, siguen las demás y se
  reintenta solo esa cada 30 s, mientras corresponda.

Ejemplo:
  CREATE RULE riego WHEN AVG(+/{zona}/+/humedad) < 40 WINDOW 10m ALL
    RECOVER WHEN AVG(+/{zona}/+/humedad) > 50 WINDOW 10m ALL
    THEN PUBLICAR_MQTT 'huerta/{zona}/riego' WITH comando=encender
    ON RECOVER PUBLICAR_MQTT 'huerta/{zona}/riego' WITH comando=apagar
    ON NODATA PUBLICAR_MQTT 'huerta/{zona}/riego' WITH comando=apagar`,

	"TAGS": `Tags y estado del nodo

SET TAGS clave=valor,...      reemplaza los tags del nodo
SET TAGS NONE                 los borra
SHOW TAGS
STATUS                        resumen del nodo (o del despachador)

En el borde, STATUS incluye el almacenamiento local: almacen, bytes_locales,
limite_local, bloques_descartados, mediciones_rechazadas,
rechazadas_por_limite, errores_compactacion y reloj. Sobre las reglas:
acciones_en_curso, reintentos_pendientes, acciones_fallidas y
ultimo_error_reglas.`,

	"DESPACHADOR": `Despachador

LIST NODES                    nodos registrados
SELECT ...                    consulta todos los nodos (o el elegido); avisa si
                              alguno no respondió.
                              Un path que está en varios nodos se muestra con
                              el nodo: sensor1/humedad [nodo]
LIST SERIES, LIST RULES, DESCRIBE, SHOW TAGS, STATUS
                              leen el catálogo (de un nodo, si se eligió uno)

Para cambiar un nodo (series, reglas, tags) primero se elige con USE NODE <id>
en el shell. El comando viaja al nodo por el plano de control MQTT:
  - si el nodo responde a tiempo, el resultado es el mismo que en el borde;
  - si no responde, el estado queda desconocido: el comando se aplicó a lo
    sumo una vez y se verifica con LIST RULES / LIST SERIES.
El nodo debe aceptar comandos remotos (borde.Opciones.AceptarComandosRemotos).
INSERT no está disponible en el despachador.`,

	"TIEMPO": `Tiempos y duraciones

Tiempos: now, now-1h, now+30m, un número Unix (segundos, milisegundos o
nanosegundos), una fecha ISO 8601 ('2024-01-31T12:00:00Z', '2024-01-31 12:00',
'2024-01-31'; sin zona horaria es UTC). "now" es la hora del nodo o del
despachador que ejecuta, no la del cliente.

Duraciones: 500ms, 30s, 5m (minutos), 1h, 1h30m, 7d, 2w, 1y (365 días).`,
}

var sinonimosAyuda = map[string]string{
	"SERIE": "SERIES", "CREATE": "SERIES", "DROP": "SERIES", "LIST": "SERIES", "DESCRIBE": "SERIES",
	"RULE": "RULES", "REGLAS": "RULES", "ALTER": "RULES", "ENABLE": "RULES", "DISABLE": "RULES",
	"SET": "TAGS", "SHOW": "TAGS", "STATUS": "TAGS", "NODES": "DESPACHADOR", "NODOS": "DESPACHADOR",
	"USE": "DESPACHADOR", "TIME": "TIEMPO", "TIEMPOS": "TIEMPO", "DURACION": "TIEMPO",
}

// TextoAyuda devuelve la ayuda de un tema ("" es la general).
func TextoAyuda(tema string) (string, bool) {
	palabras := strings.Fields(tema)
	if len(palabras) == 0 {
		return ayudaGeneral, true
	}
	clave := strings.ToUpper(palabras[0])
	if s, ok := sinonimosAyuda[clave]; ok {
		clave = s
	}
	texto, ok := temasAyuda[clave]
	return texto, ok
}

func ayuda(tema string) (Resultado, error) {
	texto, ok := TextoAyuda(tema)
	if !ok {
		temas := make([]string, 0, len(temasAyuda))
		for t := range temasAyuda {
			temas = append(temas, t)
		}
		sort.Strings(temas)
		return Resultado{}, &Error{Estado: http.StatusBadRequest, Mensaje: "no hay ayuda sobre " + tema + ": temas " + strings.Join(temas, ", ")}
	}
	return Resultado{Tipo: ResultadoAyuda, Mensaje: texto}, nil
}
