package borde

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// camposNumericos devuelve los campos de Opciones que son un número o una
// duración.
func camposNumericos(tipo reflect.Type) []reflect.StructField {
	var campos []reflect.StructField
	for _, campo := range reflect.VisibleFields(tipo) {
		if campo.Type.Kind() == reflect.Int || campo.Type.Kind() == reflect.Int64 {
			campos = append(campos, campo)
		}
	}
	return campos
}

// N22: ninguna opción numérica acepta un negativo, y el error dice cuál es.
// Recorre los campos: una opción nueva sin validar hace fallar este test.
func TestOpciones_NegativoEsError(t *testing.T) {
	campos := camposNumericos(reflect.TypeOf(Opciones{}))
	require.GreaterOrEqual(t, len(campos), 7)
	for _, campo := range campos {
		t.Run(campo.Name, func(t *testing.T) {
			opts := Opciones{NombreDB: t.TempDir() + "/nodo", Direccion: "localhost"}
			valor := reflect.ValueOf(&opts).Elem().FieldByIndex(campo.Index)
			valor.SetInt(-1)
			g, err := Crear(opts)
			if err == nil {
				g.Cerrar()
			}
			require.ErrorContains(t, err, campo.Name)

			// El error no deja la base abierta ni a medio crear.
			valor.SetInt(0)
			g, err = Crear(opts)
			require.NoError(t, err)
			g.Cerrar()
		})
	}
}

// Sin especificar, cada opción usa su valor por defecto documentado.
func TestOpciones_ValoresPorDefecto(t *testing.T) {
	cfg, err := nuevaConfigLocal(Opciones{})
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, cfg.cierreParcial)
	assert.Equal(t, 5*time.Minute, cfg.intervalo)
	assert.Equal(t, 5*time.Minute, cfg.intervaloS3)
	assert.Equal(t, 10*time.Minute, cfg.tolerancia)
	assert.Equal(t, 30*time.Second, cfg.plazoAccion)
	assert.Zero(t, cfg.limite, "sin límite")
	assert.Zero(t, cfg.sincronizacion, "cada punto se fuerza al disco")
}

// Un valor positivo se respeta y llega a quien lo usa.
func TestOpciones_ValoresPropios(t *testing.T) {
	g := nodoLocal(t, Opciones{
		CierreBloqueParcial: time.Hour, IntervaloMantenimiento: 2 * time.Hour, IntervaloS3: 3 * time.Hour,
		ToleranciaFuturo: 4 * time.Hour, PlazoAccion: 5 * time.Hour, LimiteAlmacenLocal: 6, IntervaloSincronizacion: 7 * time.Hour,
	})
	assert.Equal(t, time.Hour, g.local.cierreParcial)
	assert.Equal(t, 2*time.Hour, g.local.intervalo)
	assert.Equal(t, 3*time.Hour, g.local.intervaloS3)
	assert.Equal(t, 4*time.Hour, g.local.tolerancia)
	assert.Equal(t, 5*time.Hour, g.motorReglas.plazo)
	assert.EqualValues(t, 6, g.local.limite)
	assert.Equal(t, 7*time.Hour, g.local.sincronizacion)
}

// El valor más grande que admite Go reemplaza a «sin límite»: no desborda.
func TestOpciones_ValorMaximo(t *testing.T) {
	enorme := time.Duration(math.MaxInt64)
	g, act := nodoConActuador(t, Opciones{
		CierreBloqueParcial: enorme, IntervaloMantenimiento: enorme, IntervaloS3: enorme,
		ToleranciaFuturo: enorme, PlazoAccion: enorme, LimiteAlmacenLocal: math.MaxInt64, IntervaloSincronizacion: enorme,
	})
	require.NoError(t, g.AgregarRegla(reglaZona("riego", OperadorMenor, 40, orden("valvula", "encender"))))
	require.NoError(t, g.Insertar(humedadNorte, time.Now().UnixNano(), 35.0), "una medición de ahora")
	esperarReglas(t, g)
	assert.Equal(t, []string{"valvula encender"}, act.recibidas(), "la regla ve la medición")

	g.EjecutarMantenimiento()
	infos, err := g.db.InfoBloques(serieDe(t, g, humedadNorte).SerieId)
	require.NoError(t, err)
	assert.Empty(t, infos, "el bloque parcial sigue abierto")
	require.NoError(t, g.Insertar(humedadNorte, time.Now().AddDate(100, 0, 0).UnixNano(), 35.0), "dentro de cien años")
}
