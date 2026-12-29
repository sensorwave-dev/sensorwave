// Package opciones reúne lo común a las opciones numéricas del borde y del
// despachador (N22).
package opciones

import (
	"fmt"
	"math"
	"time"
)

// Valor aplica la regla de las opciones numéricas: sin especificar (cero) usa
// el valor por defecto, y un negativo es un error que nombra la opción.
func Valor[T int | int64 | time.Duration](nombre string, valor, porDefecto T) (T, error) {
	if valor < 0 {
		return 0, fmt.Errorf("%s no puede ser negativo (%v); sin especificar, o en 0, usa el valor por defecto", nombre, valor)
	}
	if valor == 0 {
		return porDefecto, nil
	}
	return valor, nil
}

// Sumar devuelve instante + d. Con una duración enorme, la última fecha que
// entra en un int64 de nanosegundos (año 2262), en lugar de desbordar.
func Sumar(instante time.Time, d time.Duration) time.Time {
	if ns := instante.UnixNano(); d > 0 && ns > math.MaxInt64-int64(d) {
		return time.Unix(0, math.MaxInt64)
	}
	return instante.Add(d)
}
