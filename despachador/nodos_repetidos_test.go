package despachador

// Falencias 30 (el mismo path en dos nodos) y 32 (series sin datos).

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const pathRepetido = "sensor1/humedad"

// bordePorNodo responde los puntos de cada nodo y path, o un error por nodo.
type bordePorNodo struct {
	mockClienteBorde
	puntos  map[string]map[string][]tipos.Medicion
	errores map[string]error
	pedidos sync.Map // Nodos a los que se les pidió algo
}

func (b *bordePorNodo) ConsultarRango(_ context.Context, nodo, _ string, req tipos.SolicitudConsultaRango) (*tipos.RespuestaConsultaRango, error) {
	b.pedidos.Store(nodo, true)
	if err := b.errores[nodo]; err != nil {
		return nil, err
	}
	return crearRespuestaRangoTabular(req.Serie, b.puntos[nodo][req.Serie]), nil
}

func (b *bordePorNodo) ConsultarUltimoPunto(_ context.Context, nodo, _ string, req tipos.SolicitudConsultaPunto) (*tipos.RespuestaConsultaPunto, error) {
	b.pedidos.Store(nodo, true)
	if err := b.errores[nodo]; err != nil {
		return nil, err
	}
	puntos := b.puntos[nodo][req.Serie]
	if len(puntos) == 0 {
		return nil, errSinDatosPrueba
	}
	ultimo := puntos[len(puntos)-1]
	return crearRespuestaPuntoColumnar(req.Serie, ultimo.Tiempo, ultimo.Valor), nil
}

func serieHumedad(id int, path string) tipos.Serie {
	return tipos.Serie{SerieId: id, Path: path, TipoDatos: tipos.Integer,
		CompresionBytes: tipos.DeltaDelta, CompresionBloque: tipos.SinCompresionBloque}
}

// dosInvernaderos: norte mide 30 y sur mide 80, a la misma hora y con el mismo
// path. Con enS3, el primer punto está en S3 y el segundo en el nodo.
func dosInvernaderos(t *testing.T, enS3 bool, paths ...string) (*GestorDespachador, *bordePorNodo, *s3Memoria) {
	t.Helper()
	if len(paths) == 0 {
		paths = []string{pathRepetido}
	}
	almacen := &s3Memoria{objetos: map[string][]byte{}, fallaGet: map[string]error{}}
	b := &bordePorNodo{puntos: map[string]map[string][]tipos.Medicion{}, errores: map[string]error{}}
	m := &GestorDespachador{
		nodos: map[string]*tipos.Nodo{}, s3: almacen, clienteBorde: b,
		config: tipos.ConfiguracionS3{Bucket: "prueba"}, lugares: nuevosLugares(maxDescargasPorDefecto),
	}
	for nodo, valor := range map[string]int64{"norte": 30, "sur": 80} {
		series := map[string]tipos.Serie{}
		b.puntos[nodo] = map[string][]tipos.Medicion{}
		for i, path := range paths {
			serie := serieHumedad(i+1, path)
			series[path] = serie
			puntos := []tipos.Medicion{{Tiempo: 100, Valor: valor}, {Tiempo: 200, Valor: valor + 2}}
			if enS3 {
				clave := tipos.GenerarClaveS3Datos(nodo, serie.SerieId, 100, 100, 1)
				almacen.objetos[clave] = crearBloqueComprimidoTest(t, puntos[:1], serie.TipoDatos, serie.CompresionBytes, serie.CompresionBloque)
				puntos = puntos[1:]
			}
			b.puntos[nodo][path] = puntos
		}
		m.nodos[nodo] = &tipos.Nodo{NodoID: nodo, Series: series, Reglas: []tipos.Regla{{ID: "riego", Nombre: "riego de " + nodo}}}
	}
	return m, b, almacen
}

func TestRepetidos_CadaNodoTieneSuColumna(t *testing.T) {
	desde, hasta := time.Unix(0, 0), time.Unix(0, 1000)
	promedio := []tipos.TipoAgregacion{tipos.AgregacionPromedio}
	dos, nodos := []string{pathRepetido, pathRepetido}, []string{"norte", "sur"}
	for nombre, enS3 := range map[string]bool{"en el nodo": false, "en S3 y en el nodo": true} {
		for _, patron := range []string{"+/humedad", pathRepetido} {
			t.Run(nombre+", "+patron, func(t *testing.T) {
				m, _, _ := dosInvernaderos(t, enS3)
				for range 30 { // el error dependía del orden de los mapas
					r, err := m.ConsultarRango(t.Context(), patron, desde, hasta)
					require.NoError(t, err)
					require.Equal(t, dos, r.Series)
					require.Equal(t, nodos, r.Nodos)
					require.Equal(t, []int64{100, 200}, r.Tiempos)
					require.Equal(t, [][]any{{int64(30), int64(80)}, {int64(32), int64(82)}}, r.Valores)

					u, err := m.ConsultarUltimoPunto(t.Context(), patron, nil, nil)
					require.NoError(t, err)
					require.Equal(t, dos, u.Series)
					require.Equal(t, nodos, u.Nodos)
					require.Equal(t, []any{int64(32), int64(82)}, u.Valores)

					a, err := m.ConsultarAgregacion(t.Context(), patron, desde, hasta, promedio)
					require.NoError(t, err)
					require.Equal(t, dos, a.Series)
					require.Equal(t, nodos, a.Nodos)
					require.Equal(t, [][]float64{{31, 81}}, a.Valores)

					g, err := m.ConsultarAgregacionTemporal(t.Context(), patron, desde, hasta, promedio, 1000)
					require.NoError(t, err)
					require.Equal(t, dos, g.Series)
					require.Equal(t, nodos, g.Nodos)
					require.Equal(t, []float64{31, 81}, g.Valores[0][0])
				}
			})
		}
	}
}

// El estado de una regla con el mismo ID en dos nodos: el caso de Huerta.
func TestRepetidos_EstadoDeReglas(t *testing.T) {
	estado := "swctl/reglas/riego/z1/d1/estado"
	m, _, _ := dosInvernaderos(t, false, estado)
	r, err := m.ConsultarUltimoPunto(t.Context(), "swctl/reglas/#", nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{estado, estado}, r.Series)
	assert.Equal(t, []string{"norte", "sur"}, r.Nodos)
	assert.Equal(t, []any{int64(32), int64(82)}, r.Valores)
}

func TestRepetidos_UnNodoCaidoNoAfectaAlOtro(t *testing.T) {
	m, b, almacen := dosInvernaderos(t, true)
	b.errores["sur"] = assert.AnError
	r, err := rango(m, t.Context(), pathRepetido)
	require.NoError(t, err)
	assert.Equal(t, []string{"norte", "sur"}, r.Nodos, "de sur queda lo que hay en S3")
	assert.Equal(t, [][]any{{int64(30), int64(80)}, {int64(32), nil}}, r.Valores)
	assert.Equal(t, []string{"sur"}, r.NodosNoDisponibles)
	assert.Empty(t, r.SeriesIncompletas)

	// Además no se puede leer su bloque: el aviso dice de qué nodo es.
	almacen.fallaGet[tipos.GenerarClaveS3Datos("sur", 1, 100, 100, 1)] = assert.AnError
	r, err = rango(m, t.Context(), pathRepetido)
	require.NoError(t, err)
	assert.Equal(t, []string{"norte"}, r.Nodos)
	assert.Equal(t, []string{pathRepetido + " [sur]"}, r.SeriesIncompletas)
	u, err := m.ConsultarUltimoPunto(t.Context(), pathRepetido, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"norte"}, u.Nodos)
	assert.Equal(t, []string{pathRepetido + " [sur]"}, u.SeriesIncompletas)
}

func TestRepetidos_BusquedasPorNombre(t *testing.T) {
	m, _, _ := dosInvernaderos(t, false)
	for range 50 {
		require.Equal(t, "norte", m.ObtenerSerie(pathRepetido).NodoID)
		regla, nodo, ok := m.ObtenerRegla("riego")
		require.True(t, ok)
		require.Equal(t, "norte", nodo)
		require.Equal(t, "riego de norte", regla.Nombre)
		series := m.ListarSeries("#")
		require.Len(t, series, 2)
		require.Equal(t, "norte", series[0].NodoID)
	}
}

func TestRepetidos_REST(t *testing.T) {
	m, _, _ := dosInvernaderos(t, false)
	pedir := func(h http.HandlerFunc, extra string) string {
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"serie":"+/humedad","tiempo_inicio":0,"tiempo_fin":1000`+extra+`}`)))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		return w.Body.String()
	}
	comunes := `"series":["sensor1/humedad","sensor1/humedad"],"nodos":["norte","sur"]`
	assert.JSONEq(t, `{`+comunes+`,"tiempos":[100,200],"valores":[[30,80],[32,82]]}`, pedir(HandlerConsultarRango(m), ""))
	assert.JSONEq(t, `{`+comunes+`,"tiempos":[200,200],"valores":[32,82]}`, pedir(HandlerConsultarUltimo(m), ""))
	assert.JSONEq(t, `{`+comunes+`,"agregaciones":["promedio"],"valores":[[31,81]]}`,
		pedir(HandlerConsultarAgregacion(m), `,"agregaciones":["promedio"]`))
	assert.JSONEq(t, `{`+comunes+`,"tiempos":[0],"agregaciones":["promedio"],"valores":[[[31,81]]]}`,
		pedir(HandlerConsultarAgregacionTemporal(m), `,"agregaciones":["promedio"],"intervalo":1000`))
}

// 32: una serie sin datos en el rango no aparece, como en el borde.
func TestSinDatos_LaSerieNoAparece(t *testing.T) {
	m, b, almacen := dosInvernaderos(t, false, pathRepetido, "sensor9/humedad")
	b.puntos["norte"]["sensor9/humedad"] = nil
	b.puntos["sur"] = nil
	a, err := m.ConsultarAgregacion(t.Context(), "+/humedad", time.Unix(0, 0), time.Unix(0, 1000), []tipos.TipoAgregacion{tipos.AgregacionPromedio, tipos.AgregacionConteo})
	require.NoError(t, err)
	assert.Equal(t, []string{pathRepetido}, a.Series)
	assert.Equal(t, []string{"norte"}, a.Nodos)
	assert.Equal(t, [][]float64{{31}, {2}}, a.Valores)

	// Si falta porque no se pudo leer, se avisa.
	clave := tipos.GenerarClaveS3Datos("norte", 2, 100, 100, 1)
	almacen.objetos[clave] = []byte{1}
	r, err := rango(m, t.Context(), "+/humedad")
	require.NoError(t, err)
	assert.Equal(t, []string{pathRepetido}, r.Series)
	assert.Equal(t, []string{"sensor9/humedad [norte]"}, r.SeriesIncompletas)
}

func TestSinDatos_NingunaSerieDaListasVacias(t *testing.T) {
	m, b, _ := dosInvernaderos(t, false)
	b.puntos = nil
	w := httptest.NewRecorder()
	HandlerConsultarRango(m)(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"serie":"#","tiempo_inicio":0,"tiempo_fin":1000}`)))
	require.Equal(t, http.StatusOK, w.Code)
	assert.JSONEq(t, `{"series":[],"nodos":[],"tiempos":[],"valores":[]}`, w.Body.String())
}

// ConNodo consulta solo ese nodo: al otro no se le pide nada ni se leen sus
// bloques, así que si está caído o dañado no hay avisos.
func TestConNodo_ConsultaSoloEseNodo(t *testing.T) {
	desde, hasta := time.Unix(0, 0), time.Unix(0, 1000)
	promedio := []tipos.TipoAgregacion{tipos.AgregacionPromedio}
	for _, patron := range []string{"+/humedad", pathRepetido} {
		m, b, almacen := dosInvernaderos(t, true)
		b.errores["sur"] = assert.AnError
		almacen.fallaGet[tipos.GenerarClaveS3Datos("sur", 1, 100, 100, 1)] = assert.AnError
		ctx := ConNodo(t.Context(), "norte")
		uno, norte := []string{pathRepetido}, []string{"norte"}

		r, err := m.ConsultarRango(ctx, patron, desde, hasta)
		require.NoError(t, err)
		assert.Equal(t, uno, r.Series)
		assert.Equal(t, norte, r.Nodos)
		assert.Equal(t, [][]any{{int64(30)}, {int64(32)}}, r.Valores)
		assert.Empty(t, r.NodosNoDisponibles)
		assert.Empty(t, r.SeriesIncompletas)
		assert.EqualValues(t, 1, almacen.lecturas.Load(), "solo el bloque de norte")

		u, err := m.ConsultarUltimoPunto(ctx, patron, nil, nil)
		require.NoError(t, err)
		assert.Equal(t, norte, u.Nodos)
		assert.Empty(t, u.NodosNoDisponibles)
		a, err := m.ConsultarAgregacion(ctx, patron, desde, hasta, promedio)
		require.NoError(t, err)
		assert.Equal(t, [][]float64{{31}}, a.Valores)
		g, err := m.ConsultarAgregacionTemporal(ctx, patron, desde, hasta, promedio, 1000)
		require.NoError(t, err)
		assert.Equal(t, norte, g.Nodos)
		_, pedido := b.pedidos.Load("sur")
		assert.False(t, pedido, "a sur no se le pide nada")

		// Con el nodo elegido, un aviso no necesita decir de qué nodo es.
		r, err = m.ConsultarRango(ConNodo(t.Context(), "sur"), patron, desde, hasta)
		assert.ErrorContains(t, err, pathRepetido+":")
		assert.Empty(t, r.Nodos)

		// "" es todos.
		r, err = m.ConsultarRango(ConNodo(ctx, ""), patron, desde, hasta)
		require.NoError(t, err)
		assert.Equal(t, []string{"sur"}, r.NodosNoDisponibles)
	}

	m, _, _ := dosInvernaderos(t, false)
	_, err := m.ConsultarRango(ConNodo(t.Context(), "este"), pathRepetido, desde, hasta)
	require.ErrorIs(t, err, ErrSerieNoEncontrada)
	assert.ErrorContains(t, err, "en el nodo este")
}
