package despachador_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/sensorwave-dev/sensorwave/despachador"
	"github.com/sensorwave-dev/sensorwave/sensorwaveql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 59 y 61 por SensorWaveQL: la serie incompleta llega como advertencia, y una
// consulta demasiado grande, como error 400.
func TestSensorWaveQL_ParcialYDemasiadoGrande(t *testing.T) {
	ej := sensorwaveql.NuevoEjecutorDespachador(despachador.GestorParcialPruebas(t, 0))
	for _, texto := range []string{
		"SELECT * FROM inv/#",
		"SELECT LAST FROM inv/#",
		"SELECT AVG FROM inv/#",
		"SELECT AVG FROM inv/# WHERE time < 1970-01-02 GROUP BY 1h",
	} {
		res, err := ej.Ejecutar(t.Context(), texto, sensorwaveql.Opciones{})
		require.NoError(t, err, texto)
		require.Len(t, res, 1)
		avisos := strings.Join(res[0].Advertencias, "\n")
		assert.Contains(t, avisos, "no se pudieron leer todos los datos de S3 de inv/s2/temp", texto)
		assert.NotContains(t, avisos, "inv/s1", texto)
	}

	ej = sensorwaveql.NuevoEjecutorDespachador(despachador.GestorParcialPruebas(t, 9))
	_, err := ej.Ejecutar(t.Context(), "SELECT * FROM inv/#", sensorwaveql.Opciones{})
	var errQL *sensorwaveql.Error
	require.ErrorAs(t, err, &errQL)
	assert.Equal(t, http.StatusBadRequest, errQL.Estado)
	assert.Contains(t, errQL.Mensaje, "máximo de 9 puntos")
}
