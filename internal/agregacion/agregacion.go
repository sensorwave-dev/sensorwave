// Package agregacion calcula las agregaciones de una serie. Lo usan el borde y
// el despachador, para que el resultado sea el mismo en los dos lados.
package agregacion

import (
	"fmt"
	"math"

	"github.com/sensorwave-dev/sensorwave/tipos"
)

// Simple calcula una agregación sobre valores numéricos.
func Simple(valores []float64, agregacion tipos.TipoAgregacion) (float64, error) {
	if len(valores) == 0 {
		return 0, fmt.Errorf("no hay valores para agregar")
	}
	switch agregacion {
	case tipos.AgregacionPromedio, tipos.AgregacionSuma:
		suma := 0.0
		for _, v := range valores {
			suma += v
		}
		if agregacion == tipos.AgregacionPromedio {
			return suma / float64(len(valores)), nil
		}
		return suma, nil
	case tipos.AgregacionMaximo:
		maximo := valores[0]
		for _, v := range valores[1:] {
			if v > maximo {
				maximo = v
			}
		}
		return maximo, nil
	case tipos.AgregacionMinimo:
		minimo := valores[0]
		for _, v := range valores[1:] {
			if v < minimo {
				minimo = v
			}
		}
		return minimo, nil
	case tipos.AgregacionConteo:
		return float64(len(valores)), nil
	default:
		return 0, fmt.Errorf("tipo de agregación no soportado: %s", agregacion)
	}
}

// AFloat64 convierte un valor numérico; ok es false si no lo es.
func AFloat64(valor any) (numero float64, ok bool) {
	switch v := valor.(type) {
	case float64:
		return v, true
	case int64:
		return float64(v), true
	}
	return 0, false
}

// Mediciones calcula cada agregación sobre los puntos de una serie. El conteo
// cuenta puntos de cualquier tipo; las demás, solo los numéricos, y dan NaN si
// no hay ninguno.
func Mediciones(mediciones []tipos.Medicion, agregaciones []tipos.TipoAgregacion) []float64 {
	numeros := make([]float64, 0, len(mediciones))
	for _, m := range mediciones {
		if n, ok := AFloat64(m.Valor); ok {
			numeros = append(numeros, n)
		}
	}
	resultado := make([]float64, len(agregaciones))
	for i, agregacion := range agregaciones {
		if agregacion == tipos.AgregacionConteo && len(mediciones) > 0 {
			resultado[i] = float64(len(mediciones))
			continue
		}
		valor, err := Simple(numeros, agregacion)
		if err != nil {
			valor = math.NaN()
		}
		resultado[i] = valor
	}
	return resultado
}

// PorIntervalo agrupa los puntos de una serie, ordenados por tiempo, en los
// intervalos de tipos.GenerarIntervalos. Devuelve solo los que tienen datos: su
// posición en intervalos y, por agregación, el valor de cada uno.
func PorIntervalo(mediciones []tipos.Medicion, agregaciones []tipos.TipoAgregacion, intervalos []int64, ancho int64) (indices []int, columnas [][]float64) {
	columnas = make([][]float64, len(agregaciones))
	if len(intervalos) == 0 {
		return nil, columnas
	}
	for desde := 0; desde < len(mediciones); {
		indice := Indice(mediciones[desde].Tiempo, intervalos, ancho)
		hasta := desde + 1
		for hasta < len(mediciones) && Indice(mediciones[hasta].Tiempo, intervalos, ancho) == indice {
			hasta++
		}
		if indice >= 0 {
			indices = append(indices, indice)
			for i, valor := range Mediciones(mediciones[desde:hasta], agregaciones) {
				columnas[i] = append(columnas[i], valor)
			}
		}
		desde = hasta
	}
	return indices, columnas
}

// Indice devuelve el intervalo de un instante, o -1 si es anterior al primero.
// El último intervalo incluye el final del rango.
func Indice(tiempo int64, intervalos []int64, ancho int64) int {
	if len(intervalos) == 0 || tiempo < intervalos[0] {
		return -1
	}
	return int(min(uint64(tiempo-intervalos[0])/uint64(ancho), uint64(len(intervalos)-1)))
}

// MatrizTemporal crea una matriz [agregación][intervalo][serie] llena de NaN.
func MatrizTemporal(agregaciones, intervalos, series int) [][][]float64 {
	matriz := make([][][]float64, agregaciones)
	for a := range matriz {
		matriz[a] = make([][]float64, intervalos)
		for i := range matriz[a] {
			fila := make([]float64, series)
			for s := range fila {
				fila[s] = math.NaN()
			}
			matriz[a][i] = fila
		}
	}
	return matriz
}
