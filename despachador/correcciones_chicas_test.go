package despachador_test

// 38: «sin datos» y «serie no encontrada» no marcan un nodo como no
// disponible; un nodo apagado, sí. 54: cuerpos de más de 1 MiB dan 413.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/despachador"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNodosNoDisponibles_SoloLosCaidos(t *testing.T) {
	e := nuevoEntorno(t)
	sinDatos := nuevoNodo(t, e, false, true)
	require.NoError(t, sinDatos.CrearSerie(borde.CompletarSerie(tipos.Serie{Path: "a/vacia", TipoDatos: tipos.Real})))
	require.NoError(t, sinDatos.CrearSerie(borde.CompletarSerie(tipos.Serie{Path: "a/datos", TipoDatos: tipos.Real})))
	require.NoError(t, sinDatos.Insertar("a/datos", time.Now().Add(-time.Minute).UnixNano(), 21.5))
	e.s3.publicarCatalogo(t, sinDatos)

	// La serie sigue en el catálogo de S3, pero el nodo ya la borró.
	borrada := nuevoNodo(t, e, false, true)
	require.NoError(t, borrada.CrearSerie(borde.CompletarSerie(tipos.Serie{Path: "b/borrada", TipoDatos: tipos.Real})))
	e.s3.publicarCatalogo(t, borrada)
	require.NoError(t, borrada.EliminarSerie("b/borrada"))

	// En el catálogo, sin conexión al broker.
	caido := nuevoNodo(t, e, false, false)
	require.NoError(t, caido.CrearSerie(borde.CompletarSerie(tipos.Serie{Path: "c/x", TipoDatos: tipos.Real})))
	e.s3.publicarCatalogo(t, caido)

	d, err := despachador.CrearParaPruebas(e.s3, e.broker, 500*time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = d.Cerrar() })
	ctx := context.Background()

	ultimo, err := d.ConsultarUltimoPunto(ctx, "#", nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"a/datos"}, ultimo.Series)
	assert.Equal(t, []string{caido.ObtenerNodoID()}, ultimo.NodosNoDisponibles, "LAST")

	rango, err := d.ConsultarRango(ctx, "#", time.Now().Add(-time.Hour), time.Now())
	require.NoError(t, err)
	assert.Equal(t, []string{caido.ObtenerNodoID()}, rango.NodosNoDisponibles, "rango")

	// Sin el nodo caído, ninguno figura como no disponible.
	ultimo, err = d.ConsultarUltimoPunto(ctx, "+/vacia", nil, nil)
	if err == nil {
		assert.Empty(t, ultimo.NodosNoDisponibles)
	}
	rango, err = d.ConsultarRango(ctx, "b/borrada", time.Now().Add(-time.Hour), time.Now())
	require.NoError(t, err)
	assert.Empty(t, rango.NodosNoDisponibles)
}

func TestHTTP_CuerpoDemasiadoGrandeEnElDespachador(t *testing.T) {
	e := nuevoEntorno(t)
	d := e.iniciarDespachador(t)
	grande := `{"serie":"a/b","relleno":"` + strings.Repeat("x", tipos.MaxCuerpoJSON) + `"}`
	handlers := map[string]http.HandlerFunc{
		"consultar rango":    despachador.HandlerConsultarRango(d),
		"consultar último":   despachador.HandlerConsultarUltimo(d),
		"agregación":         despachador.HandlerConsultarAgregacion(d),
		"agregación tiempo":  despachador.HandlerConsultarAgregacionTemporal(d),
		"crear serie (nodo)": despachador.HandlerCrearSerieEnNodo(d),
		"crear regla (nodo)": despachador.HandlerCrearReglaEnNodo(d),
		"habilitar (nodo)":   despachador.HandlerHabilitarReglaEnNodo(d),
	}
	for nombre, h := range handlers {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(grande))
		req.SetPathValue("nodo", "n")
		req.SetPathValue("id", "r")
		h(rec, req)
		assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, nombre)
	}
}
