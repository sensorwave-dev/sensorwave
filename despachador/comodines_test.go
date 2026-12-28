package despachador

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func despachadorConCatalogo() *GestorDespachador {
	return &GestorDespachador{
		nodos: map[string]*tipos.Nodo{
			"n1": {NodoID: "n1", Series: map[string]tipos.Serie{
				"n1/zona-norte/esp32-1/sensor/humedad_suelo": {SerieId: 1, Path: "n1/zona-norte/esp32-1/sensor/humedad_suelo"},
				"n1/zona-norte/esp32-1/actuador/riego":       {SerieId: 2, Path: "n1/zona-norte/esp32-1/actuador/riego"},
				"swctl/reglas/riego_on/esp32-1/estado":       {SerieId: 3, Path: "swctl/reglas/riego_on/esp32-1/estado"},
			}},
		},
	}
}

func TestComodines_DespachadorRechazaAsterisco(t *testing.T) {
	m := despachadorConCatalogo()
	_, err := m.buscarSeriesPorPath("*/humedad_suelo", "")
	assert.ErrorIs(t, err, tipos.ErrComodinNoSoportado)
	assert.Empty(t, m.ListarSeries("n1/*"))

	res, err := m.buscarSeriesPorPath("n1/+/+/sensor/+", "")
	require.NoError(t, err)
	assert.Len(t, res, 1)
}

func TestComodines_DespachadorNumeralExcluyeSistema(t *testing.T) {
	m := despachadorConCatalogo()
	assert.Len(t, m.ListarSeries(""), 2, "por defecto '#', sin las series del sistema")
	assert.Len(t, m.ListarSeries("#"), 2)
	assert.Len(t, m.ListarSeries("swctl/#"), 1)
}

func TestComodines_HandlerListarSeries(t *testing.T) {
	m := despachadorConCatalogo()
	h := HandlerListarSeries(m)

	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest("GET", "/api/series?patron="+url.QueryEscape("n1/+/+/sensor/#"), nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "humedad_suelo")
	assert.NotContains(t, rec.Body.String(), "riego")

	rec = httptest.NewRecorder()
	h(rec, httptest.NewRequest("GET", "/api/series?patron="+url.QueryEscape("n1/*"), nil))
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), "no está soportado")
}
