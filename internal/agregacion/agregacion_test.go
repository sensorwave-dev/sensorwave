package agregacion

import (
	"math"
	"testing"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
)

func TestMediciones_TiposMezclados(t *testing.T) {
	todas := []tipos.TipoAgregacion{tipos.AgregacionPromedio, tipos.AgregacionMinimo, tipos.AgregacionMaximo, tipos.AgregacionSuma, tipos.AgregacionConteo}
	puntos := []tipos.Medicion{{Tiempo: 1, Valor: int64(4)}, {Tiempo: 2, Valor: 1.0}, {Tiempo: 3, Valor: "texto"}}
	assert.Equal(t, []float64{2.5, 1, 4, 5, 3}, Mediciones(puntos, todas))

	sinNumeros := Mediciones([]tipos.Medicion{{Tiempo: 1, Valor: true}}, todas)
	assert.True(t, math.IsNaN(sinNumeros[0]))
	assert.Equal(t, 1.0, sinNumeros[4], "count cuenta puntos de cualquier tipo")
}

func TestPorIntervalo(t *testing.T) {
	intervalos := tipos.GenerarIntervalos(100, 130, 10)
	var puntos []tipos.Medicion
	for _, tiempo := range []int64{99, 100, 109, 120, 130} { // 99 es anterior; 130 es el final
		puntos = append(puntos, tipos.Medicion{Tiempo: tiempo, Valor: float64(tiempo)})
	}
	indices, columnas := PorIntervalo(puntos, []tipos.TipoAgregacion{tipos.AgregacionSuma, tipos.AgregacionConteo}, intervalos, 10)
	assert.Equal(t, []int{0, 2}, indices)
	assert.Equal(t, [][]float64{{209, 250}, {2, 2}}, columnas)
}
