package despachador_test

// Falencias 30 y 32 con nodos borde reales, MQTT y SensorWaveQL.

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/despachador"
	"github.com/sensorwave-dev/sensorwave/sensorwaveql"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRepetidos_SensorWaveQL(t *testing.T) {
	e := nuevoEntorno(t)
	base := time.Now().Add(-time.Minute).UnixNano()
	crear := func(valor float64, paths ...string) *borde.GestorBorde {
		g := nuevoNodo(t, e, true, true)
		for _, p := range append([]string{"sensor1/humedad"}, paths...) {
			require.NoError(t, g.CrearSerie(tipos.Serie{Path: p, TipoDatos: tipos.Real, CompresionBytes: tipos.Xor, CompresionBloque: tipos.LZ4, TamañoBloque: 10}))
			if p != "sensor9/humedad" {
				require.NoError(t, g.Insertar(p, base, valor))
			}
		}
		e.s3.publicarCatalogo(t, g)
		return g
	}
	a, b := crear(30, "sensor2/humedad", "sensor9/humedad"), crear(80)
	valores := map[string]float64{a.ObtenerNodoID(): 30, b.ObtenerNodoID(): 80}
	n1, n2 := a.ObtenerNodoID(), b.ObtenerNodoID()
	if n1 > n2 {
		n1, n2 = n2, n1
	}
	s1, s2 := "sensor1/humedad ["+n1+"]", "sensor1/humedad ["+n2+"]"
	d := e.iniciarDespachador(t)

	r, err := ql(t, d, "", `
		SELECT * FROM +/humedad WHERE time > now-1h;
		SELECT LAST FROM +/humedad;
		SELECT AVG FROM +/humedad WHERE time > now-1h;
		SELECT AVG FROM +/humedad WHERE time > now-1h GROUP BY 2h;
		DESCRIBE sensor1/humedad;
		SELECT LAST FROM sensor2/humedad;
		DESCRIBE sensor2/humedad`)
	require.NoError(t, err)

	// Solo el nombre repetido lleva el nodo; sensor9, sin datos, no aparece.
	assert.Equal(t, []string{"tiempo", s1, s2, "sensor2/humedad"}, r[0].Columnas)
	require.Len(t, r[0].Filas, 1)
	assert.Equal(t, []any{valores[n1], valores[n2], 30.0}, r[0].Filas[0][1:])
	for i, columna := range map[int]int{1: 0, 2: 0, 3: 1} {
		require.Len(t, r[i].Filas, 3, "consulta %d", i)
		assert.Equal(t, s1, r[i].Filas[0][columna])
		assert.Equal(t, valores[n1], r[i].Filas[0][len(r[i].Filas[0])-1])
		assert.Equal(t, s2, r[i].Filas[1][columna])
		assert.Equal(t, valores[n2], r[i].Filas[1][len(r[i].Filas[1])-1])
		assert.Equal(t, "sensor2/humedad", r[i].Filas[2][columna])
	}

	assert.Equal(t, []any{"nodo", n1}, r[4].Filas[0])
	require.Len(t, r[4].Advertencias, 1)
	assert.Contains(t, r[4].Advertencias[0], n2)
	assert.Contains(t, r[4].Advertencias[0], "USE NODE")
	assert.Equal(t, "sensor2/humedad", r[5].Filas[0][0])
	assert.Empty(t, r[6].Advertencias)

	// Con un nodo elegido no hay duda, y no se avisa.
	r, err = ql(t, d, n2, "DESCRIBE sensor1/humedad")
	require.NoError(t, err)
	assert.Equal(t, []any{"nodo", n2}, r[0].Filas[0])
	assert.Empty(t, r[0].Advertencias)

	// SELECT también se limita al nodo elegido (USE NODE), y el nombre va solo.
	for _, nodo := range []string{n1, n2} {
		r, err = ql(t, d, nodo, `
			SELECT * FROM sensor1/humedad WHERE time > now-1h;
			SELECT LAST FROM sensor1/#;
			SELECT AVG FROM sensor1/humedad WHERE time > now-1h;
			SELECT AVG FROM sensor1/# WHERE time > now-1h GROUP BY 2h`)
		require.NoError(t, err)
		assert.Equal(t, []string{"tiempo", "sensor1/humedad"}, r[0].Columnas)
		for i, res := range r {
			require.Len(t, res.Filas, 1, "consulta %d", i)
			assert.Equal(t, valores[nodo], res.Filas[0][len(res.Filas[0])-1])
			assert.Empty(t, res.Advertencias)
		}
		assert.Equal(t, "sensor1/humedad", r[1].Filas[0][0])
	}
	_, err = ql(t, d, b.ObtenerNodoID(), "SELECT LAST FROM sensor2/humedad") // solo la tiene a
	assert.Equal(t, http.StatusNotFound, estadoQL(t, err))
	assert.ErrorContains(t, err, "en el nodo "+b.ObtenerNodoID())

	// Lo mismo por POST /api/ql, con y sin el campo nodo.
	porHTTP := func(nodo string) int {
		codigo, cuerpo := rest(t, sensorwaveql.Handler(sensorwaveql.NuevoEjecutorDespachador(d)), http.MethodPost, "/", nil,
			sensorwaveql.SolicitudQL{Consulta: "SELECT LAST FROM sensor1/humedad", Nodo: nodo})
		require.Equal(t, http.StatusOK, codigo, cuerpo)
		return strings.Count(cuerpo, "sensor1/humedad")
	}
	assert.Equal(t, 1, porHTTP(n1))
	assert.Equal(t, 2, porHTTP(""))

	// Con un nodo caído, el nombre del otro no cambia.
	b.Cerrar()
	r, err = ql(t, d, "", "SELECT LAST FROM sensor1/humedad")
	require.NoError(t, err)
	require.Len(t, r[0].Filas, 1)
	assert.Equal(t, "sensor1/humedad ["+a.ObtenerNodoID()+"]", r[0].Filas[0][0])
	assert.Contains(t, strings.Join(r[0].Advertencias, " "), b.ObtenerNodoID())

	// Si el caído no es el elegido, no hay aviso.
	r, err = ql(t, d, a.ObtenerNodoID(), "SELECT LAST FROM sensor1/humedad")
	require.NoError(t, err)
	assert.Empty(t, r[0].Advertencias)
}

// 32: la misma consulta da las mismas series en el nodo y en el despachador.
func TestSinDatos_BordeYDespachadorCoinciden(t *testing.T) {
	e := nuevoEntorno(t)
	g := nuevoNodo(t, e, true, true)
	ahora := time.Now()
	series := map[string]struct {
		tipo  tipos.TipoDatos
		bytes tipos.TipoCompresion
		valor any
	}{
		"s1/m": {tipos.Real, tipos.Xor, 30.0},
		"s2/m": {tipos.Boolean, tipos.RLE, true}, // con datos, pero sin promedio
		"s9/m": {tipos.Real, tipos.Xor, nil},
	}
	for p, s := range series {
		require.NoError(t, g.CrearSerie(tipos.Serie{Path: p, TipoDatos: s.tipo, CompresionBytes: s.bytes, CompresionBloque: tipos.LZ4, TamañoBloque: 10}))
		if s.valor != nil {
			require.NoError(t, g.Insertar(p, ahora.Add(-time.Minute).UnixNano(), s.valor))
		}
	}
	e.s3.publicarCatalogo(t, g)
	d := e.iniciarDespachador(t)
	desde, ags := ahora.Add(-time.Hour), []tipos.TipoAgregacion{tipos.AgregacionPromedio, tipos.AgregacionConteo}

	for _, patron := range []string{"#", "s1/m", "s9/m"} {
		rb, errB := g.ConsultarRango(patron, desde, ahora)
		rd, errD := d.ConsultarRango(t.Context(), patron, desde, ahora)
		require.NoError(t, errB)
		require.NoError(t, errD)
		assert.Equal(t, rb.Series, rd.Series, patron)
		assert.Equal(t, rb.Tiempos, rd.Tiempos, patron)
		assert.Equal(t, rb.Valores, rd.Valores, patron)

		ab, errB := g.ConsultarAgregacion(patron, desde, ahora, ags)
		ad, errD := d.ConsultarAgregacion(t.Context(), patron, desde, ahora, ags)
		assert.Equal(t, errB == nil, errD == nil, "%s: %v / %v", patron, errB, errD)
		assert.Equal(t, ab.Series, ad.Series, patron)
		tb, errB := g.ConsultarAgregacionTemporal(patron, desde, ahora, ags, 2*time.Hour)
		td, errD := d.ConsultarAgregacionTemporal(t.Context(), patron, desde, ahora, ags, 2*time.Hour)
		assert.Equal(t, errB == nil, errD == nil, "%s: %v / %v", patron, errB, errD)
		assert.Equal(t, tb.Series, td.Series, patron)
	}

	// Hay datos, pero no se pueden promediar: NaN, que en JSON va como null.
	codigo, cuerpo := rest(t, despachador.HandlerConsultarAgregacion(d), http.MethodPost, "/", nil, map[string]any{
		"serie": "#", "tiempo_inicio": desde.UnixNano(), "tiempo_fin": ahora.UnixNano(), "agregaciones": []string{"promedio", "count"}})
	require.Equal(t, http.StatusOK, codigo)
	id := g.ObtenerNodoID()
	assert.JSONEq(t, `{"series":["s1/m","s2/m"],"nodos":["`+id+`","`+id+`"],"agregaciones":["promedio","count"],"valores":[[30,null],[1,1]]}`, cuerpo)
}
