package borde

// Acceso a los relojes del motor para los tests de package borde_test, que
// además pueden usar sensorwaveql.

import (
	"sync/atomic"
	"testing"
	"time"
)

func PonerRelojReglas(g *GestorBorde, instante time.Time) { ponerReloj(g, instante) }

func PonerInicioReglas(g *GestorBorde, instante time.Time) { ponerInicio(g, instante) }

func EsperarReglas(t *testing.T, g *GestorBorde) { t.Helper(); esperarReglas(t, g) }

func RepasarReglas(t *testing.T, g *GestorBorde) { t.Helper(); repasar(t, g) }

func DireccionLibre(t *testing.T) string { return direccionLibre(t) }

// FallarLecturas hace que las lecturas del nodo den error mientras el
// interruptor esté en true. Se llama antes de crear series.
func FallarLecturas(g *GestorBorde) *atomic.Bool {
	l := &lecturaFallida{Almacen: g.db}
	g.db = l
	return &l.fallar
}
