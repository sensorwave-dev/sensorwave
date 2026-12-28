package borde

// Bloque A de correcciones chicas: NodoID válido como nivel de path (35),
// errores «sin datos» y «no encontrada» (38), sobrescrituras en la ingesta
// (45), límite del cuerpo HTTP (54) y errores de compactación (56).

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 35: el NodoID generado sirve como nivel de path, sea cual sea el hostname.
func TestNodoID_CumpleLasReglasDeUnNivelDePath(t *testing.T) {
	casos := map[string]string{
		"pi.local":       "borde-pi-local-x",
		"mi pc":          "borde-mi-pc-x",
		"a/b":            "borde-a-b-x",
		"":               "borde-unknown-x",
		"huerta_01-sur":  "borde-huerta_01-sur-x",
		"ñandú.casa.lan": "borde--and--casa-lan-x",
	}
	for hostname, esperado := range casos {
		id := nodoIDDesdeHostname(hostname, "x")
		assert.Equal(t, esperado, id, hostname)
		assert.True(t, esPathValido(id), "%q como path de un nivel", id)
		assert.True(t, esPathValido(id+"/zona-norte/sensor"), "%q como primer nivel", id)
		assert.False(t, esPathReservado(id))
	}
	assert.True(t, esPathValido(generarNodoID()))
}

// 38: «sin datos» y «serie no encontrada» se distinguen de una falla del nodo.
func TestErrores_SinDatosYNoEncontrada(t *testing.T) {
	g := nodoLocal(t, Opciones{})
	require.NoError(t, g.CrearSerie(serieReal("inv/vacia")))

	_, err := g.ConsultarUltimoPunto("inv/vacia", nil, nil)
	require.ErrorIs(t, err, errSinDatos)
	assert.Equal(t, tipos.CodigoConsultaSinDatos, codigoErrorConsulta(err))
	assert.Equal(t, http.StatusNotFound, EstadoHTTPError(err))
	assert.Contains(t, err.Error(), "no hay mediciones", "el mensaje no cambia")

	_, err = g.ConsultarAgregacion("inv/vacia", time.Now().Add(-time.Hour), time.Now(), []tipos.TipoAgregacion{tipos.AgregacionPromedio})
	require.ErrorIs(t, err, errSinDatos)

	for _, path := range []string{"no/existe", "nada/+"} {
		_, err = g.ConsultarRango(path, time.Now().Add(-time.Hour), time.Now())
		require.ErrorIs(t, err, errSerieNoEncontrada, path)
		assert.Equal(t, tipos.CodigoConsultaSerieNoEncontrada, codigoErrorConsulta(err), path)
		assert.Equal(t, http.StatusNotFound, EstadoHTTPError(err), path)
	}

	assert.Equal(t, "consulta_error", codigoErrorConsulta(errors.New("disco roto")))
}

// 45: repetir un tiempo reemplaza el punto y no lo cuenta dos veces.
func TestIngesta_SobrescriturasNoSeCuentan(t *testing.T) {
	for _, motor := range []string{"pebble", "sqlite"} {
		t.Run(motor, func(t *testing.T) {
			g := nodoLocal(t, Opciones{Motor: motor})
			serie := serieReal("inv/temp")
			serie.TamañoBloque = 10
			require.NoError(t, g.CrearSerie(serie))
			id := serieDe(t, g, "inv/temp").SerieId

			nuevo, err := g.db.AgregarPunto(almacen.Punto{SerieID: 999, Tiempo: 5, Datos: []byte{1}}, true)
			require.NoError(t, err)
			assert.True(t, nuevo)
			nuevo, err = g.db.AgregarPunto(almacen.Punto{SerieID: 999, Tiempo: 5, Datos: []byte{2}}, true)
			require.NoError(t, err)
			assert.False(t, nuevo)

			// 100 inserciones con 10 tiempos distintos: los 9 primeros, 11
			// veces cada uno; el último, una. Sale un solo bloque de 10.
			base := time.Now().Add(-time.Minute).UnixNano()
			cs := coordinadorDe(t, g, "inv/temp")
			for i := range 9 {
				for vuelta := range 11 {
					require.NoError(t, g.Insertar("inv/temp", base+int64(i), float64(vuelta)))
				}
			}
			assert.Equal(t, int64(9), cs.contador.Load(), "9 tiempos distintos, sin compactar todavía")
			require.NoError(t, g.Insertar("inv/temp", base+9, 0.0))
			require.Eventually(t, func() bool {
				infos, err := g.db.InfoBloques(id)
				return err == nil && len(infos) == 1 && cs.contador.Load() == 0
			}, enseguida, 10*time.Millisecond)
			res, err := g.ConsultarRango("inv/temp", time.Unix(0, base), time.Unix(0, base+9))
			require.NoError(t, err)
			assert.Len(t, res.Tiempos, 10)
		})
	}
}

// 45: un contador por encima de lo real se corrige al compactar.
func TestIngesta_ContadorDesfasadoSeCorrige(t *testing.T) {
	g := nodoLocal(t, Opciones{})
	serie := serieReal("inv/temp")
	serie.TamañoBloque = 10
	require.NoError(t, g.CrearSerie(serie))
	for i := range 3 {
		require.NoError(t, g.Insertar("inv/temp", time.Now().Add(-time.Duration(3-i)*time.Second).UnixNano(), 1.0))
	}
	cs := coordinadorDe(t, g, "inv/temp")
	cs.contador.Store(50) // como dejaba la versión anterior tras sobrescrituras

	require.True(t, g.compactarUnBloque(cs))
	assert.Zero(t, cs.contador.Load())

	cs.contador.Store(7) // sin nada en la ingesta
	assert.False(t, g.compactarUnBloque(cs))
	assert.Zero(t, cs.contador.Load())
}

// 54: un cuerpo de más de 1 MiB se rechaza con 413, sin leerlo entero.
func TestHTTP_CuerpoDemasiadoGrande(t *testing.T) {
	g := nodoLocal(t, Opciones{})
	require.NoError(t, g.CrearSerie(serieReal("inv/temp")))
	grande := `{"path":"inv/temp","relleno":"` + strings.Repeat("x", tipos.MaxCuerpoJSON) + `"}`

	handlers := map[string]http.HandlerFunc{
		"crear serie":      HandlerCrearSerie(g),
		"insertar":         HandlerInsertar(g),
		"consultar rango":  HandlerConsultarRango(g),
		"agregación":       HandlerConsultarAgregacion(g),
		"crear regla":      HandlerCrearRegla(g),
		"consultar último": HandlerConsultarUltimo(g),
	}
	for nombre, h := range handlers {
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(grande)))
		assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, nombre)
	}
	rec := httptest.NewRecorder()
	HandlerActualizarTags(g)(rec, httptest.NewRequest(http.MethodPut, "/", strings.NewReader(grande)))
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, "actualizar tags")

	rec = httptest.NewRecorder()
	HandlerInsertar(g)(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"path":"inv/temp","valor":21.5}`)))
	assert.Equal(t, http.StatusOK, rec.Code, "un cuerpo normal sigue andando")
	rec = httptest.NewRecorder()
	HandlerInsertar(g)(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"path":`)))
	assert.Equal(t, http.StatusBadRequest, rec.Code, "un JSON mal formado sigue siendo 400")
}

// almacenFallido hace fallar CerrarBloque mientras fallar esté activo.
type almacenFallido struct {
	almacen.Almacen
	fallar atomic.Bool
}

func (a *almacenFallido) CerrarBloque(b almacen.Bloque, tiempos []int64) (int64, error) {
	if a.fallar.Load() {
		return 0, errors.New("disco lleno (simulado)")
	}
	return a.Almacen.CerrarBloque(b, tiempos)
}

// 56: una compactación fallida se cuenta, espera antes de reintentar y el
// mantenimiento la reintenta sin otra medición.
func TestCompactacion_FallosVisiblesYReintentados(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	fallido := &almacenFallido{Almacen: g.db}
	fallido.fallar.Store(true)
	g.db = fallido // antes de crear la serie: todavía no hay hilos que lo usen

	serie := serieReal("inv/temp")
	serie.TamañoBloque = 5
	require.NoError(t, g.CrearSerie(serie))
	ahora := time.Now()
	for i := range 5 {
		require.NoError(t, g.Insertar("inv/temp", ahora.Add(-time.Duration(5-i)*time.Second).UnixNano(), 1.0))
	}
	require.Eventually(t, func() bool { return g.EstadoAlmacen().ErroresCompactacion == 1 }, enseguida, 5*time.Millisecond)

	// Durante la espera, otra medición no provoca otro intento.
	require.NoError(t, g.Insertar("inv/temp", ahora.UnixNano(), 1.0))
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, int64(1), g.EstadoAlmacen().ErroresCompactacion)

	// Cuando la falla cesa, el mantenimiento compacta sin otra inserción.
	fallido.fallar.Store(false)
	time.Sleep(time.Second)
	g.EjecutarMantenimiento()
	infos, err := g.db.InfoBloques(serieDe(t, g, "inv/temp").SerieId)
	require.NoError(t, err)
	assert.Len(t, infos, 1)
	cs := coordinadorDe(t, g, "inv/temp")
	assert.Equal(t, int64(1), cs.contador.Load())
	cs.mu.Lock()
	assert.Zero(t, cs.fallosCompactacion, "un éxito reinicia la espera")
	cs.mu.Unlock()
}

// 56: la espera se duplica en cada fallo, hasta IntervaloMantenimiento.
func TestCompactacion_EsperaCreciente(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	g.local.intervalo = 3 * time.Second
	cs := &CoordinadorSerie{serie: tipos.Serie{Path: "inv/temp"}}
	for _, esperada := range []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second} {
		antes := time.Now()
		g.falloCompactacion(cs, "comprimir", errors.New("x"))
		espera := cs.reintentarDesde.Sub(antes)
		assert.InDelta(t, float64(esperada), float64(espera), float64(50*time.Millisecond))
	}
	assert.Equal(t, int64(4), g.EstadoAlmacen().ErroresCompactacion)
}

func coordinadorDe(t *testing.T, g *GestorBorde, path string) *CoordinadorSerie {
	t.Helper()
	cs, ok := g.coordinadores.Load(path)
	require.True(t, ok, path)
	return cs.(*CoordinadorSerie)
}
