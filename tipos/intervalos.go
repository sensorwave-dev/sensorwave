package tipos

import (
	"fmt"
	"time"
)

// MaxIntervalos limita los intervalos de una agregación temporal: sin un límite
// inferior de tiempo, un GROUP BY 1s generaría miles de millones.
const MaxIntervalos = 100_000

// ValidarIntervalos controla cuántos intervalos genera una agregación temporal
// antes de reservarlos. Los tres valores van en nanosegundos.
func ValidarIntervalos(inicio, fin, intervalo int64) error {
	if intervalo <= 0 {
		return fmt.Errorf("el intervalo debe ser mayor a cero")
	}
	// La resta sin signo no desborda aunque el rango no entre en un int64.
	if fin > inicio && (uint64(fin)-uint64(inicio))/uint64(intervalo) > MaxIntervalos {
		return fmt.Errorf("un intervalo de %v genera más de %d intervalos: acote el rango de tiempo o use un intervalo mayor", time.Duration(intervalo), MaxIntervalos)
	}
	return nil
}

// GenerarIntervalos devuelve el inicio de cada intervalo de una agregación
// temporal. Llamar antes a ValidarIntervalos.
func GenerarIntervalos(inicio, fin, intervalo int64) []int64 {
	var intervalos []int64
	for t := inicio; t < fin; t += intervalo {
		intervalos = append(intervalos, t)
		if uint64(fin)-uint64(t) <= uint64(intervalo) {
			break // t + intervalo podría desbordar.
		}
	}
	return intervalos
}
