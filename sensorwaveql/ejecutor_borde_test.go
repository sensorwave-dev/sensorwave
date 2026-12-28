package sensorwaveql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nuevoBorde(t *testing.T) *borde.GestorBorde {
	t.Helper()
	g, err := borde.Crear(borde.Opciones{NombreDB: filepath.Join(t.TempDir(), "db"), Direccion: "localhost"})
	require.NoError(t, err)
	t.Cleanup(g.Cerrar)
	return g
}

func ejecutar(t *testing.T, e Ejecutor, texto string) []Resultado {
	t.Helper()
	r, err := e.Ejecutar(context.Background(), texto, Opciones{})
	require.NoError(t, err, texto)
	return r
}

func fallar(t *testing.T, e Ejecutor, texto string, estado int) *Error {
	t.Helper()
	_, err := e.Ejecutar(context.Background(), texto, Opciones{})
	require.Error(t, err, texto)
	var qe *Error
	require.ErrorAs(t, err, &qe)
	assert.Equal(t, estado, qe.Estado, "%s: %v", texto, err)
	return qe
}

func TestEjecutorBorde_SeriesDatosYConsultas(t *testing.T) {
	g := nuevoBorde(t)
	e := NuevoEjecutorBorde(g)
	ahora := time.Now()
	e.reloj = func() time.Time { return ahora }

	r := ejecutar(t, e, `
		CREATE SERIE inv/temp TYPE Real TAGS zona=norte STORAGE_TIME 7d;
		CREATE SERIE inv/hum TYPE Integer TAGS zona=sur;
		INSERT INTO inv/temp VALUES (now-2h, 20);
		INSERT INTO inv/temp VALUES (now-1h, 22.5);
		INSERT INTO inv/temp VALUES (24);
		INSERT INTO inv/hum VALUES (now-1h, 60)`)
	require.Len(t, r, 6)
	assert.Equal(t, "Serie 'inv/temp' creada", r[0].Mensaje)

	serie, err := g.ObtenerSeries("inv/temp")
	require.NoError(t, err)
	assert.Equal(t, tipos.Real, serie.TipoDatos)
	assert.Equal(t, int64(7*24*time.Hour), serie.TiempoAlmacenamiento)
	assert.Equal(t, 100, serie.TamañoBloque, "los valores por defecto son los mismos que en REST")

	// CREATE SERIE sobre una serie existente no la cambia.
	r = ejecutar(t, e, "CREATE SERIE inv/temp TYPE Integer")
	assert.Contains(t, r[0].Mensaje, "ya existe")
	serie, _ = g.ObtenerSeries("inv/temp")
	assert.Equal(t, tipos.Real, serie.TipoDatos)

	r = ejecutar(t, e, "SELECT * FROM inv/temp WHERE time > now-90m")
	assert.Equal(t, []string{"tiempo", "inv/temp"}, r[0].Columnas)
	require.Len(t, r[0].Filas, 2)
	assert.Equal(t, 22.5, r[0].Filas[0][1])
	assert.Equal(t, formatearTiempo(ahora.UnixNano()), r[0].Filas[1][0], "INSERT sin tiempo usa el reloj del nodo")

	r = ejecutar(t, e, "SELECT * FROM inv/temp LIMIT 1")
	assert.Len(t, r[0].Filas, 1)
	assert.NotEmpty(t, r[0].Advertencias)

	r = ejecutar(t, e, "SELECT LAST FROM inv/#")
	assert.Equal(t, [][]any{
		{"inv/hum", formatearTiempo(ahora.Add(-time.Hour).UnixNano()), int64(60)},
		{"inv/temp", formatearTiempo(ahora.UnixNano()), 24.0},
	}, r[0].Filas)

	r = ejecutar(t, e, "SELECT LAST FROM inv/temp WHERE time < now-30m")
	assert.Equal(t, 22.5, r[0].Filas[0][2], "LAST respeta el WHERE")

	r = ejecutar(t, e, "SELECT MIN, MAX, COUNT FROM inv/temp")
	assert.Equal(t, []string{"serie", "MIN", "MAX", "COUNT"}, r[0].Columnas)
	assert.Equal(t, []any{"inv/temp", 20.0, 24.0, 3.0}, r[0].Filas[0])

	r = ejecutar(t, e, "SELECT AVG FROM inv/temp WHERE time >= now-3h GROUP BY 1h")
	assert.Equal(t, []string{"tiempo", "serie", "AVG"}, r[0].Columnas)
	assert.NotEmpty(t, r[0].Filas)

	r = ejecutar(t, e, "LIST SERIES WHERE tag:zona = norte")
	require.Len(t, r[0].Filas, 1)
	assert.Equal(t, "inv/temp", r[0].Filas[0][0])
	assert.Len(t, ejecutar(t, e, "LIST SERIES inv/+")[0].Filas, 2)

	r = ejecutar(t, e, "DESCRIBE inv/temp")
	assert.Contains(t, r[0].Filas, []any{"retencion", "7d"})

	// Errores con su código.
	fallar(t, e, "INSERT INTO inv/hum VALUES (1.5)", http.StatusBadRequest)
	fallar(t, e, "INSERT INTO inv/temp VALUES ('texto')", http.StatusBadRequest)
	fallar(t, e, "INSERT INTO no/existe VALUES (1)", http.StatusNotFound)
	// 53: fechas imposibles.
	qe53 := fallar(t, e, "INSERT INTO inv/temp VALUES ('1970-01-01T00:00:00Z', 1)", http.StatusBadRequest)
	assert.Contains(t, qe53.Error(), "fuera de rango")
	fallar(t, e, "INSERT INTO inv/temp VALUES (now+1h, 1)", http.StatusBadRequest)
	fallar(t, e, "DESCRIBE no/existe", http.StatusNotFound)
	fallar(t, e, "DROP SERIE no/existe", http.StatusNotFound)
	fallar(t, e, "LIST NODES", http.StatusBadRequest)
	fallar(t, e, "SELECT AVG FROM inv/temp GROUP BY 1s", http.StatusBadRequest)
	qe := fallar(t, e, "STATUS;\nSELECT * FROM a/b WHERE time > basura", http.StatusBadRequest)
	assert.Equal(t, Posicion{2, 32}, qe.Pos)

	// Se detiene en la primera sentencia que falla y devuelve las anteriores.
	res, err := e.Ejecutar(context.Background(), "SHOW TAGS; DROP SERIE no/existe; STATUS", Opciones{})
	require.Error(t, err)
	assert.Len(t, res, 1)

	// STATUS informa el almacenamiento local.
	estado := map[string]any{}
	for _, fila := range ejecutar(t, e, "STATUS")[0].Filas {
		estado[fila[0].(string)] = fila[1]
	}
	assert.Equal(t, "normal", estado["almacen"])
	assert.Equal(t, "sin límite", estado["limite_local"])
	assert.Equal(t, "sincronizado", estado["reloj"])
	assert.Equal(t, int64(2), estado["mediciones_rechazadas"])
	assert.Equal(t, int64(0), estado["errores_compactacion"])

	ejecutar(t, e, "DROP SERIE inv/hum")
	_, err = g.ObtenerSeries("inv/hum")
	assert.Error(t, err)
}

func TestEjecutorBorde_Reglas(t *testing.T) {
	g := nuevoBorde(t)
	e := NuevoEjecutorBorde(g)
	ejecutar(t, e, "CREATE SERIE z1/humedad TYPE Real")

	r := ejecutar(t, e, "CREATE RULE riego NAME 'Riego' WHEN AVG({x}/humedad) < 40 WINDOW 10m ALL THEN PUBLICAR_MQTT 'z/{x}/riego' WITH comando=encender")
	assert.Equal(t, "Regla 'riego' creada", r[0].Mensaje)
	regla, err := g.ObtenerRegla("riego")
	require.NoError(t, err)
	assert.Equal(t, "Riego", regla.Nombre)
	assert.Equal(t, 10*time.Minute, regla.Condiciones[0].VentanaT)
	assert.Equal(t, tipos.AgregacionPromedio, regla.Condiciones[0].Agregacion)
	assert.Equal(t, borde.OperadorMenor, regla.Condiciones[0].Operador)
	assert.Equal(t, int64(40), regla.Condiciones[0].Valor)
	assert.True(t, regla.Condiciones[0].AgregarSeries)
	assert.True(t, regla.Activa)

	// Una regla sobre una serie que no existe se acepta con un aviso.
	r = ejecutar(t, e, "CREATE RULE otra WHEN LAST(no/existe) > 1 WINDOW 1h THEN LOG 'x'")
	assert.NotEmpty(t, r[0].Advertencias)

	fallar(t, e, "CREATE RULE riego WHEN LAST(z1/humedad) > 1 WINDOW 1h THEN LOG 'x'", http.StatusConflict)
	fallar(t, e, "ALTER RULE nadie WHEN LAST(z1/humedad) > 1 WINDOW 1h THEN LOG 'x'", http.StatusNotFound)
	fallar(t, e, "ENABLE RULE nadie", http.StatusNotFound)
	fallar(t, e, "DROP RULE nadie", http.StatusNotFound)

	// ALTER RULE reemplaza la definición y conserva si está habilitada.
	ejecutar(t, e, "DISABLE RULE riego")
	ejecutar(t, e, "ALTER RULE riego WHEN LAST(z1/humedad) < 30 WINDOW 1h THEN LOG 'seco'")
	regla, _ = g.ObtenerRegla("riego")
	assert.False(t, regla.Activa)
	assert.Equal(t, "Riego", regla.Nombre, "sin NAME, ALTER RULE conserva el nombre")
	assert.Equal(t, "log", regla.Acciones[0].Tipo)
	assert.Equal(t, int64(30), regla.Condiciones[0].Valor)

	ejecutar(t, e, "DISABLE RULES")
	r = ejecutar(t, e, "LIST RULES")
	assert.Equal(t, []string{"id", "nombre", "activa", "condiciones", "acciones"}, r[0].Columnas)
	assert.Equal(t, []any{"otra", "otra", true, "LAST(no/existe) > 1 WINDOW 1h", "LOG 'x'"}, r[0].Filas[0])
	assert.Equal(t, []any{"riego", "Riego", false, "LAST(z1/humedad) < 30 WINDOW 1h", "LOG 'seco'"}, r[0].Filas[1])
	assert.Contains(t, r[0].Advertencias[0], "motor de reglas está deshabilitado")
	ejecutar(t, e, "ENABLE RULES; ENABLE RULE riego; DROP RULE otra")
	assert.True(t, g.ObtenerEstadoMotorReglas().Habilitado)
	assert.Len(t, g.ListarReglas(), 1)

	r = ejecutar(t, e, "SET TAGS zona=norte, nombre='sala 1'; SHOW TAGS")
	assert.Equal(t, [][]any{{"nombre", "sala 1"}, {"zona", "norte"}}, r[1].Filas)
	ejecutar(t, e, "SET TAGS NONE")
	assert.Empty(t, g.ObtenerTags())
}

// La misma operación por REST y por SensorWaveQL deja el mismo estado.
func TestEjecutorBorde_MismoResultadoQueREST(t *testing.T) {
	porREST, porQL := nuevoBorde(t), nuevoBorde(t)
	e := NuevoEjecutorBorde(porQL)

	post := func(h http.HandlerFunc, cuerpo any) int {
		b, _ := json.Marshal(cuerpo)
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(b)))
		return rec.Code
	}

	require.Equal(t, 200, post(borde.HandlerCrearSerie(porREST), map[string]any{
		"path": "a/temp", "tipo": "Real", "compresion_bytes": "Xor", "tags": map[string]string{"zona": "n"}}))
	ejecutar(t, e, "CREATE SERIE a/temp TYPE Real COMPRESSION Xor TAGS zona=n")
	s1, _ := porREST.ObtenerSeries("a/temp")
	s2, _ := porQL.ObtenerSeries("a/temp")
	s1.SerieId, s2.SerieId = 0, 0
	assert.Equal(t, s1, s2)

	require.Equal(t, 200, post(borde.HandlerCrearRegla(porREST), borde.Regla{
		ID: "r", Nombre: "r", Logica: borde.LogicaAND,
		Condiciones: []borde.Condicion{{Path: "a/temp", VentanaT: 5 * time.Minute, Agregacion: tipos.AgregacionMaximo, Operador: borde.OperadorMayor, Valor: 30.0}},
		Acciones:    []borde.Accion{{Tipo: "log", Destino: "alto", Parametros: map[string]string{}}},
	}))
	ejecutar(t, e, "CREATE RULE r WHEN MAX(a/temp) > 30.0 WINDOW 5m THEN LOG 'alto'")
	r1, _ := porREST.ObtenerRegla("r")
	r2, _ := porQL.ObtenerRegla("r")
	assert.Equal(t, borde.ReglaATipos(r1), borde.ReglaATipos(r2))

	// Y la misma clasificación de errores: crear una regla existente es 409.
	assert.Equal(t, http.StatusConflict, post(borde.HandlerCrearRegla(porREST), r1))
	fallar(t, e, "CREATE RULE r WHEN MAX(a/temp) > 30.0 WINDOW 5m THEN LOG 'alto'", http.StatusConflict)
}

func TestHandler(t *testing.T) {
	g := nuevoBorde(t)
	h := Handler(NuevoEjecutorBorde(g))

	llamar := func(metodo, cuerpo string) (int, RespuestaQL) {
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(metodo, "/api/ql", bytes.NewBufferString(cuerpo)))
		var r RespuestaQL
		_ = json.Unmarshal(rec.Body.Bytes(), &r)
		return rec.Code, r
	}

	codigo, r := llamar(http.MethodPost, `{"consulta": "CREATE SERIE a/b TYPE Integer; INSERT INTO a/b VALUES (7); SELECT LAST FROM a/b"}`)
	require.Equal(t, http.StatusOK, codigo, r.Error)
	require.Len(t, r.Resultados, 3)
	assert.Equal(t, ResultadoTabla, r.Resultados[2].Tipo)
	assert.Equal(t, 7.0, r.Resultados[2].Filas[0][2], "en JSON los números son float64")

	codigo, r = llamar(http.MethodPost, `{"consulta": "STATUS;\n SELECT * FROM a/b WHERE time > basura"}`)
	assert.Equal(t, http.StatusBadRequest, codigo)
	assert.Equal(t, 2, r.Linea)
	assert.Equal(t, 33, r.Columna)
	assert.Contains(t, r.Error, "tiempo no reconocido")

	codigo, r = llamar(http.MethodPost, `{"consulta": "SHOW TAGS; DROP SERIE x/y"}`)
	assert.Equal(t, http.StatusNotFound, codigo)
	assert.Len(t, r.Resultados, 1, "devuelve lo que se ejecutó antes del error")

	codigo, _ = llamar(http.MethodGet, ``)
	assert.Equal(t, http.StatusMethodNotAllowed, codigo)
	codigo, _ = llamar(http.MethodPost, `no es json`)
	assert.Equal(t, http.StatusBadRequest, codigo)
	codigo, _ = llamar(http.MethodPost, `{"consulta": "  "}`)
	assert.Equal(t, http.StatusBadRequest, codigo)
	codigo, _ = llamar(http.MethodPost, `{"consulta": "STATUS", "nodo": "otro"}`)
	assert.Equal(t, http.StatusBadRequest, codigo)
	codigo, _ = llamar(http.MethodPost, `{"consulta": "HELP SELECT"}`)
	assert.Equal(t, http.StatusOK, codigo)

	grande := `{"consulta": "` + string(bytes.Repeat([]byte("a"), MaxCuerpoConsulta)) + `"}`
	codigo, _ = llamar(http.MethodPost, grande)
	assert.Equal(t, http.StatusRequestEntityTooLarge, codigo)
}

// La misma regla creada con AgregarRegla y con CREATE RULE dispara, falla y
// reintenta igual.
func TestEjecutorBorde_ReglaPorFuncionYPorQL(t *testing.T) {
	crear := map[string]func(*testing.T, *borde.GestorBorde, *EjecutorBorde){
		"AgregarRegla": func(t *testing.T, g *borde.GestorBorde, _ *EjecutorBorde) {
			require.NoError(t, g.AgregarRegla(&borde.Regla{
				ID: "riego",
				Condiciones: []borde.Condicion{{
					Path: "n/{zona}/humedad", VentanaT: 10 * time.Minute, Operador: borde.OperadorMenor, Valor: 40.0,
				}},
				Acciones: []borde.Accion{{
					Tipo: "publicar_mqtt", Destino: "huerta/{zona}/riego", Parametros: map[string]string{"comando": "encender"},
				}},
			}))
		},
		"CREATE RULE": func(t *testing.T, _ *borde.GestorBorde, e *EjecutorBorde) {
			ejecutar(t, e, "CREATE RULE riego WHEN LAST(n/{zona}/humedad) < 40 WINDOW 10m THEN PUBLICAR_MQTT 'huerta/{zona}/riego' WITH comando=encender")
		},
	}
	for nombre, f := range crear {
		t.Run(nombre, func(t *testing.T) {
			g := nuevoBorde(t)
			e := NuevoEjecutorBorde(g)
			var falla atomic.Bool
			falla.Store(true)
			ordenes := make(chan string, 10)
			require.NoError(t, g.RegistrarEjecutor("publicar_mqtt", func(a borde.Accion, r *borde.Regla, v map[string]any) error {
				ordenes <- borde.ResolverPlantilla(a.Destino, a.Parametros, r, v) + " " + a.Parametros["comando"]
				if falla.Load() {
					return errors.New("broker caído")
				}
				return nil
			}))
			ejecutar(t, e, "CREATE SERIE n/norte/humedad TYPE Real")
			f(t, g, e)
			ejecutar(t, e, "INSERT INTO n/norte/humedad VALUES (35)")
			assert.Equal(t, "huerta/norte/riego encender", <-ordenes)
			require.Eventually(t, func() bool { return g.ObtenerEstadoMotorReglas().ReintentosPendientes == 1 }, 5*time.Second, time.Millisecond)

			falla.Store(false)
			ejecutar(t, e, "ENABLE RULES") // evalúa todo y reintenta, como el repaso
			assert.Equal(t, "huerta/norte/riego encender", <-ordenes)
			require.Eventually(t, func() bool {
				est := g.ObtenerEstadoMotorReglas()
				return est.ReintentosPendientes == 0 && est.AccionesEnCurso == 0
			}, 5*time.Second, time.Millisecond)
			assert.Equal(t, int64(1), g.ObtenerEstadoMotorReglas().AccionesFallidas)
		})
	}
}

// Falencias 4 y 14: ALL exige una agregación, y borrar o deshabilitar una regla
// disparada lo avisa.
func TestEjecutorBorde_ReglasRechazosYAvisos(t *testing.T) {
	g := nuevoBorde(t)
	e := NuevoEjecutorBorde(g)
	qe := fallar(t, e, "CREATE RULE r WHEN LAST(+/humedad) < 40 WINDOW 10m ALL THEN LOG 'a'", 400)
	assert.Contains(t, qe.Error(), "MAX(...) < 40 ALL")
	qe = fallar(t, e, "CREATE RULE r WHEN LAST(nodo1/humedad) < 40 WINDOW 10m THEN LOG 'a/{serie_3}'", 400)
	assert.Contains(t, qe.Error(), "tiene 2 niveles")

	for _, sentencia := range []string{"DROP SERIES norte/humedad", "DISABLE RULE riego", "DROP RULE riego"} {
		ejecutar(t, e, `CREATE SERIE norte/humedad TYPE Real; INSERT INTO norte/humedad VALUES (30);
			CREATE RULE riego WHEN LAST({zona}/humedad) < 40 WINDOW 10m THEN LOG 'a'`)
		require.Eventually(t, func() bool {
			p, err := g.ConsultarUltimoPunto("swctl/reglas/riego/norte/estado", nil, nil)
			return err == nil && len(p.Valores) > 0 && p.Valores[0] == int64(1) && g.ObtenerEstadoMotorReglas().AccionesEnCurso == 0
		}, 5*time.Second, 5*time.Millisecond)
		r := ejecutar(t, e, sentencia)
		assert.Equal(t, []string{"la regla 'riego' estaba disparada en zona=norte; no se envió ninguna orden: el actuador queda como estaba"},
			r[0].Advertencias, sentencia)
		if sentencia != "DROP RULE riego" {
			ejecutar(t, e, "DROP RULE riego")
		}
	}
}
