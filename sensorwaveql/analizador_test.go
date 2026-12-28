package sensorwaveql

import (
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func una(t *testing.T, texto string) Sentencia {
	t.Helper()
	s, err := Analizar(texto)
	require.NoError(t, err, texto)
	require.Len(t, s, 1, texto)
	return s[0]
}

func errorEn(t *testing.T, texto string, linea, columna int, contiene string) {
	t.Helper()
	_, err := Analizar(texto)
	require.Error(t, err, texto)
	var e *ErrorSintaxis
	require.ErrorAs(t, err, &e, texto)
	assert.Equal(t, Posicion{linea, columna}, e.Pos, "%s: %v", texto, err)
	assert.Contains(t, e.Mensaje, contiene, texto)
}

// ---------------------------------------------------------------- programa

func TestAnalizar_VariasSentenciasYComentarios(t *testing.T) {
	s, err := Analizar("-- comentario\nSTATUS; LIST RULES;\n\n;SHOW TAGS -- fin\n")
	require.NoError(t, err)
	require.Len(t, s, 3)
	assert.IsType(t, &Estado{}, s[0])
	assert.IsType(t, &ListarReglas{}, s[1])
	assert.IsType(t, &MostrarTags{}, s[2])
	assert.Equal(t, Posicion{4, 2}, s[2].Posicion())

	vacio, err := Analizar("  -- nada\n ; ;")
	require.NoError(t, err)
	assert.Empty(t, vacio)
}

func TestAnalizar_SobranPalabras(t *testing.T) {
	// Antes "WHERE time > basura" se ignoraba y se consultaba todo (N17).
	errorEn(t, "SELECT * FROM a/b WHERE time > basura", 1, 32, "tiempo no reconocido")
	errorEn(t, "CREATE SERIE a/b TYPE Real BLOCK_SIZE 10001", 1, 39, "entre 1 y 10000")
	errorEn(t, "LIST RULES ahora", 1, 12, "se esperaba ';'")
	errorEn(t, "STATUS\nSTATUS", 2, 1, "se esperaba ';'")
	errorEn(t, "SELECT * FROM a/b LIMIT diez", 1, 25, "entero")
	errorEn(t, "LIST SERIES WHERE tag:zona", 1, 27, "'='")
	errorEn(t, "FOO", 1, 1, "comando desconocido")
	errorEn(t, "SELECT * FROM 'a/b", 1, 15, "comillas")
}

// ------------------------------------------------------------------- series

func TestAnalizar_CrearSerie(t *testing.T) {
	s := una(t, "create serie inv/temp TYPE real BLOCK_SIZE 50 COMPRESSION xor BLOCK_COMPRESSION zstd TAGS zona=norte, unidad=C STORAGE_TIME 7d").(*CrearSerie)
	assert.Equal(t, tipos.Serie{
		Path: "inv/temp", TipoDatos: tipos.Real, TamañoBloque: 50,
		CompresionBytes: tipos.Xor, CompresionBloque: tipos.ZSTD,
		Tags:                 map[string]string{"zona": "norte", "unidad": "C"},
		TiempoAlmacenamiento: int64(7 * 24 * time.Hour),
	}, s.Serie)
	assert.True(t, s.Escribe())

	// SERIES también vale, y los tags pueden ir separados por espacios.
	s = una(t, "CREATE SERIES a/b TYPE Integer TAGS x=1 y=2").(*CrearSerie)
	assert.Equal(t, map[string]string{"x": "1", "y": "2"}, s.Serie.Tags)

	errorEn(t, "CREATE SERIE a/b", 1, 17, "falta TYPE")
	errorEn(t, "CREATE SERIE a/b TYPE Decimal", 1, 23, "tipo de datos inválido")
	errorEn(t, "CREATE SERIE a/+ TYPE Real", 1, 14, "comodines")
	errorEn(t, "CREATE SERIE a/b TYPE Real TYPE Real", 1, 28, "dos veces")
	errorEn(t, "CREATE SERIE a/b TYPE Real COLOR rojo", 1, 28, "opción desconocida")
	errorEn(t, "CREATE SERIE a/b TYPE Text COMPRESSION Xor", 1, 1, "")
	errorEn(t, "CREATE SERIE a/b TYPE Real STORAGE_TIME ayer", 1, 41, "STORAGE_TIME")
}

func TestAnalizar_EliminarDescribirListar(t *testing.T) {
	assert.Equal(t, "a/b", una(t, "DROP SERIE a/b").(*EliminarSerie).Path)
	assert.Equal(t, "a/b", una(t, "drop series 'a/b'").(*EliminarSerie).Path)
	assert.Equal(t, "a/b", una(t, "DESCRIBE a/b").(*Describir).Path)
	assert.Equal(t, "a/b", una(t, "DESC SERIE a/b").(*Describir).Path)

	l := una(t, "LIST SERIES").(*ListarSeries)
	assert.Empty(t, l.Patron)
	assert.Nil(t, l.Tags)
	assert.Equal(t, "+/temp", una(t, "SHOW SERIES +/temp").(*ListarSeries).Patron)

	// El ejemplo del README, que antes listaba todo sin filtrar.
	l = una(t, "LIST SERIES WHERE tag:ubicacion=sala1").(*ListarSeries)
	assert.Equal(t, map[string]string{"ubicacion": "sala1"}, l.Tags)
	l = una(t, "LIST SERIES sensor/# WHERE tag:a = 'x y' AND tag:b = 2").(*ListarSeries)
	assert.Equal(t, "sensor/#", l.Patron)
	assert.Equal(t, map[string]string{"a": "x y", "b": "2"}, l.Tags)
	assert.Equal(t, "a/#", una(t, "LIST SERIES WHERE path = 'a/#'").(*ListarSeries).Patron)

	errorEn(t, "LIST SERIES a/*", 1, 13, "'*'")
	errorEn(t, "LIST SERIES {x}/temp", 1, 13, "solo se usan en las reglas")
	errorEn(t, "LIST COSAS", 1, 6, "SERIES, RULES, NODES o TAGS")
	assert.IsType(t, &ListarNodos{}, una(t, "LIST NODES"))
}

// -------------------------------------------------------------------- datos

func TestAnalizar_Insertar(t *testing.T) {
	s := una(t, "INSERT INTO a/b VALUES (23.5)").(*Insertar)
	assert.Nil(t, s.Tiempo)
	assert.Equal(t, 23.5, s.Valor)

	s = una(t, "INSERT INTO a/b VALUES (now-1h, 22)").(*Insertar)
	assert.Equal(t, &ExprTiempo{Relativo: true, Desplazamiento: -time.Hour}, s.Tiempo)
	assert.Equal(t, int64(22), s.Valor)

	s = una(t, "INSERT INTO a/b VALUES ('2024-01-31T12:00:00Z', true)").(*Insertar)
	assert.Equal(t, time.Date(2024, 1, 31, 12, 0, 0, 0, time.UTC).UnixNano(), s.Tiempo.Absoluto)
	assert.Equal(t, true, s.Valor)

	s = una(t, "INSERT INTO a/b VALUES (1704067200, 'activo')").(*Insertar)
	assert.Equal(t, int64(1704067200)*1e9, s.Tiempo.Absoluto)
	assert.Equal(t, "activo", s.Valor)

	s = una(t, "INSERT INTO a/b VALUES ('activo')").(*Insertar)
	assert.Equal(t, "activo", s.Valor)

	errorEn(t, "INSERT INTO a/b VALUES (activo)", 1, 25, "valor inválido")
	errorEn(t, "INSERT INTO a/b VALUES (ayer, 1)", 1, 25, "tiempo inválido")
	errorEn(t, "INSERT INTO a/b VALUES (1, 2, 3)", 1, 29, "')'")
	errorEn(t, "INSERT a/b VALUES (1)", 1, 8, "INTO")
}

func TestAnalizar_Seleccionar(t *testing.T) {
	s := una(t, "SELECT * FROM a/b WHERE time > now-1h AND time <= '2030-01-01' LIMIT 10").(*Seleccionar)
	assert.Equal(t, SeleccionPuntos, s.Forma)
	require.Len(t, s.Donde, 2)
	assert.Equal(t, ">", s.Donde[0].Operador)
	assert.Equal(t, "<=", s.Donde[1].Operador)
	assert.Equal(t, 10, s.Limite)

	s = una(t, "select last from +/temp").(*Seleccionar)
	assert.Equal(t, SeleccionUltimo, s.Forma)

	s = una(t, "SELECT avg,MAX, count FROM +/temp WHERE time > 'now-24h' GROUP BY 1h LIMIT 5").(*Seleccionar)
	assert.Equal(t, SeleccionAgregacion, s.Forma)
	assert.Equal(t, []tipos.TipoAgregacion{tipos.AgregacionPromedio, tipos.AgregacionMaximo, tipos.AgregacionConteo}, s.Agregaciones)
	assert.Equal(t, []string{"AVG", "MAX", "COUNT"}, s.Nombres)
	assert.Equal(t, time.Hour, s.Intervalo)

	errorEn(t, "SELECT * FROM a/b WHERE time > now-1h OR time < now", 1, 39, "OR no está soportado")
	errorEn(t, "SELECT * FROM a/b WHERE value > 3", 1, 25, "time")
	errorEn(t, "SELECT * FROM a/b WHERE time != now", 1, 30, "operador de tiempo")
	errorEn(t, "SELECT * FROM a/b GROUP BY 1h", 1, 1, "GROUP BY necesita agregaciones")
	errorEn(t, "SELECT LAST FROM a/b LIMIT 3", 1, 1, "no admite")
	errorEn(t, "SELECT AVG FROM a/b LIMIT 3", 1, 1, "necesita GROUP BY")
	errorEn(t, "SELECT MEDIAN FROM a/b", 1, 8, "agregación desconocida")
	errorEn(t, "SELECT AVG, AVG FROM a/b", 1, 13, "dos veces")
	errorEn(t, "SELECT * a/b", 1, 10, "FROM")
	errorEn(t, "SELECT AVG FROM a/b GROUP BY 0s", 1, 30, "mayor que cero")
}

// ------------------------------------------------------------------- reglas

func TestAnalizar_CrearRegla(t *testing.T) {
	s := una(t, "CREATE RULE alerta_temp WHEN AVG(sensor/temp) > 30 WINDOW 5m THEN LOG 'temperatura_alta'").(*CrearRegla)
	assert.False(t, s.Modificar)
	assert.Equal(t, tipos.Regla{
		ID: "alerta_temp", Nombre: "alerta_temp", Activa: true, Logica: "AND",
		Condiciones: []tipos.Condicion{{Path: "sensor/temp", VentanaT: "5m0s", Agregacion: "promedio", Operador: ">", Valor: int64(30)}},
		Acciones:    []tipos.Accion{{Tipo: "log", Destino: "temperatura_alta", Parametros: map[string]string{}}},
	}, s.Regla)

	s = una(t, "CREATE RULE a1 NAME 'Alerta de Temperatura' WHEN MAX(sensor/temp) >= 50.5 WINDOW 1m THEN LOG 'critico'").(*CrearRegla)
	assert.Equal(t, "Alerta de Temperatura", s.Regla.Nombre)
	assert.Equal(t, 50.5, s.Regla.Condiciones[0].Valor)

	s = una(t, "CREATE RULE r WHEN AVG(s/t) > 30 WINDOW 5m OR COUNT(s/t) > 10 WINDOW 5m THEN LOG 'x'").(*CrearRegla)
	assert.Equal(t, "OR", s.Regla.Logica)
	assert.Len(t, s.Regla.Condiciones, 2)

	s = una(t, "CREATE RULE m WHEN LAST(motor/estado) = false WINDOW 1m THEN LOG 'detenido'").(*CrearRegla)
	assert.Equal(t, tipos.Condicion{Path: "motor/estado", VentanaT: "1m0s", Agregacion: "", Operador: "==", Valor: false}, s.Regla.Condiciones[0])
	// El motor exige la ventana también para LAST.
	errorEn(t, "CREATE RULE m WHEN LAST(motor/estado) = false THEN LOG 'x'", 1, 47, "LAST necesita WINDOW")

	s = una(t, "CREATE RULE g WHEN AVG(sensor/+/temp) > 25 ALL WINDOW 10m THEN LOG 'a' THEN PUBLICAR_HTTP 'https://api.com' WITH 'method=POST,timeout=30'").(*CrearRegla)
	assert.True(t, s.Regla.Condiciones[0].AgregarSeries)
	require.Len(t, s.Regla.Acciones, 2)
	assert.Equal(t, map[string]string{"method": "POST", "timeout": "30"}, s.Regla.Acciones[1].Parametros)

	s = una(t, "CREATE RULE riego_zona WHEN AVG(+/{zona}/+/sensor/humedad_suelo) < 40 WINDOW 10m ALL THEN PUBLICAR_MQTT 'huerta/{zona}/comando/riego' WITH comando=encender, servidor=coap://h:5683").(*CrearRegla)
	assert.Equal(t, "+/{zona}/+/sensor/humedad_suelo", s.Regla.Condiciones[0].Path)
	assert.Equal(t, tipos.Accion{Tipo: "publicar_mqtt", Destino: "huerta/{zona}/comando/riego",
		Parametros: map[string]string{"comando": "encender", "servidor": "coap://h:5683"}}, s.Regla.Acciones[0])

	m := una(t, "ALTER RULE r WHEN LAST(a/b) != 'x' WINDOW 1h THEN LOG 'y'").(*CrearRegla)
	assert.True(t, m.Modificar)
	assert.Empty(t, m.Regla.Nombre, "sin NAME, ALTER RULE no cambia el nombre")
	assert.Equal(t, "x", m.Regla.Condiciones[0].Valor)

	errorEn(t, "CREATE RULE", 1, 12, "id de la regla")
	errorEn(t, "CREATE RULE t", 1, 14, "WHEN")
	errorEn(t, "CREATE RULE t WHEN", 1, 19, "agregación")
	errorEn(t, "CREATE RULE t WHEN AVG(s/t) > 30 THEN LOG 'x'", 1, 34, "necesita WINDOW")
	errorEn(t, "CREATE RULE t WHEN AVG(s/t) > 30 WINDOW 5m", 1, 43, "THEN")
	errorEn(t, "CREATE RULE t WHEN INVALID(s/t) > 30 WINDOW 5m THEN LOG 'x'", 1, 20, "agregación desconocida")
	errorEn(t, "CREATE RULE t WHEN AVG(s/t) > 1 WINDOW 1m AND AVG(s/u) > 1 WINDOW 1m OR AVG(s/v) > 1 WINDOW 1m THEN LOG 'x'", 1, 70, "mezclar AND y OR")
	errorEn(t, "CREATE RULE t WHEN AVG(s/*) > 1 WINDOW 1m THEN LOG 'x'", 1, 24, "'*'")
	errorEn(t, "CREATE RULE t WHEN AVG(s/t) > alto WINDOW 1m THEN LOG 'x'", 1, 31, "valor inválido")
	errorEn(t, "CREATE RULE t WHEN AVG(s/t) > 1 WINDOW 1m THEN EMAIL 'x'", 1, 48, "acción desconocida")
	errorEn(t, "ALTER SERIE a/b", 1, 7, "RULE")
}

func TestAnalizar_ReglasYMotor(t *testing.T) {
	assert.Equal(t, "r1", una(t, "DROP RULE r1").(*EliminarRegla).ID)
	h := una(t, "ENABLE RULE r1").(*HabilitarRegla)
	assert.True(t, h.Habilitar)
	assert.False(t, una(t, "disable rule r1").(*HabilitarRegla).Habilitar)
	assert.True(t, una(t, "ENABLE RULES").(*HabilitarMotor).Habilitar)
	assert.False(t, una(t, "DISABLE RULES").(*HabilitarMotor).Habilitar)
	errorEn(t, "ENABLE", 1, 7, "RULE <id> o RULES")
}

// --------------------------------------------------------------------- tags

func TestAnalizar_Tags(t *testing.T) {
	assert.Equal(t, map[string]string{"env": "production", "region": "us-east-1", "app": "myapp"},
		una(t, "SET TAGS env=production,region=us-east-1,app=myapp").(*FijarTags).Tags)
	assert.Equal(t, map[string]string{"env": "test"}, una(t, "SET TAGS env=test").(*FijarTags).Tags)
	assert.Equal(t, map[string]string{"nombre": "sala uno"}, una(t, "SET TAGS nombre='sala uno'").(*FijarTags).Tags)
	assert.Nil(t, una(t, "SET TAGS NONE").(*FijarTags).Tags)
	errorEn(t, "SET TAGS", 1, 9, "un tag")
	errorEn(t, "SET TAGS a=1,a=2", 1, 14, "dos veces")
	errorEn(t, "SET COSAS a=1", 1, 5, "TAGS")
}

func TestAnalizar_Ayuda(t *testing.T) {
	assert.Equal(t, "", una(t, "HELP").(*Ayuda).Tema)
	assert.Equal(t, "select", una(t, "help select").(*Ayuda).Tema)
	for _, tema := range []string{"", "series", "SELECT", "insert", "rules", "rule", "tags", "nodes", "tiempo", "USE"} {
		_, ok := TextoAyuda(tema)
		assert.True(t, ok, tema)
	}
	_, ok := TextoAyuda("ninguno")
	assert.False(t, ok)
}

// ----------------------------------------------------------- tiempo y duración

func TestTiempoYDuracion(t *testing.T) {
	ahora := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	casos := map[string]int64{
		"now":                       ahora.UnixNano(),
		"NOW-1h":                    ahora.Add(-time.Hour).UnixNano(),
		"now+30m":                   ahora.Add(30 * time.Minute).UnixNano(),
		"now-7d":                    ahora.Add(-7 * 24 * time.Hour).UnixNano(),
		"1704067200":                1704067200 * 1e9,
		"1704067200000":             1704067200000 * 1e6,
		"1704067200000000000":       1704067200000000000,
		"2024-01-01":                time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano(),
		"2024-01-01 12:30":          time.Date(2024, 1, 1, 12, 30, 0, 0, time.UTC).UnixNano(),
		"2024-01-01T12:30:00Z":      time.Date(2024, 1, 1, 12, 30, 0, 0, time.UTC).UnixNano(),
		"2024-01-01T12:30:00-03:00": time.Date(2024, 1, 1, 15, 30, 0, 0, time.UTC).UnixNano(),
	}
	for texto, esperado := range casos {
		e, err := analizarTiempo(texto)
		require.NoError(t, err, texto)
		assert.Equal(t, esperado, e.Resolver(ahora), texto)
	}
	for _, malo := range []string{"ayer", "now-", "now-x", "-5", "2024-13-01"} {
		_, err := analizarTiempo(malo)
		assert.Error(t, err, malo)
	}

	duraciones := map[string]time.Duration{"500ms": 500 * time.Millisecond, "5m": 5 * time.Minute, "1h30m": 90 * time.Minute,
		"7d": 7 * 24 * time.Hour, "2w": 14 * 24 * time.Hour, "1y": 365 * 24 * time.Hour}
	for texto, esperado := range duraciones {
		d, err := analizarDuracion(texto)
		require.NoError(t, err, texto)
		assert.Equal(t, esperado, d, texto)
	}
	for _, mala := range []string{"0s", "-5m", "5", "5x", "99999999999999999y"} {
		_, err := analizarDuracion(mala)
		assert.Error(t, err, mala)
	}
}

func TestRangoTiempo(t *testing.T) {
	ahora := time.Unix(0, 1_000_000)
	rango := func(texto string) (int64, int64, error) {
		s := una(t, texto).(*Seleccionar)
		return rangoTiempo(s, ahora)
	}
	inicio, fin, err := rango("SELECT * FROM a/b")
	require.NoError(t, err)
	assert.Equal(t, int64(0), inicio)
	assert.Equal(t, ahora.UnixNano(), fin)

	// > y < excluyen el extremo; varios límites se combinan con el más estricto.
	inicio, fin, err = rango("SELECT * FROM a/b WHERE time > 1000000000000000000 AND time >= 1000000000000000005 AND time < 1000000000000000100 AND time <= 1000000000000000200")
	require.NoError(t, err)
	assert.Equal(t, int64(1000000000000000005), inicio)
	assert.Equal(t, int64(1000000000000000099), fin)

	inicio, fin, err = rango("SELECT * FROM a/b WHERE time = 1000000000000000000")
	require.NoError(t, err)
	assert.Equal(t, inicio, fin)

	_, _, err = rango("SELECT * FROM a/b WHERE time > 1000000000000000000 AND time < 1000000000000000000")
	assert.ErrorContains(t, err, "vacío")
}
