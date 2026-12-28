package almacen_test

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/almacen/pebble"
	"github.com/sensorwave-dev/sensorwave/almacen/sqlite"
)

// motores son los que cumplen el contrato de almacen.Almacen. Un motor nuevo
// se agrega acá y pasa las mismas pruebas. El corte de luz no está: cada motor
// lo prueba aparte, en su paquete.
var motores = map[string]func(ruta string) (almacen.Almacen, error){
	"pebble": pebble.Abrir,
	"sqlite": sqlite.Abrir,
}

func enCadaMotor(t *testing.T, prueba func(t *testing.T, abrir func() almacen.Almacen)) {
	for nombre, abrirMotor := range motores {
		t.Run(nombre, func(t *testing.T) {
			ruta := t.TempDir()
			prueba(t, func() almacen.Almacen {
				db, err := abrirMotor(ruta)
				require.NoError(t, err)
				return db
			})
		})
	}
}

func punto(serie int, tiempo int64, dato string) almacen.Punto {
	return almacen.Punto{SerieID: serie, Tiempo: tiempo, Datos: []byte(dato)}
}

func tiemposDe(puntos []almacen.Punto) []int64 {
	var tiempos []int64
	for _, p := range puntos {
		tiempos = append(tiempos, p.Tiempo)
	}
	return tiempos
}

func TestContrato_PuntosOrdenadosYVisiblesEnseguida(t *testing.T) {
	enCadaMotor(t, func(t *testing.T, abrir func() almacen.Almacen) {
		db := abrir()
		defer db.Cerrar()
		// Forzados y sin forzar mezclados, fuera de orden y con otra serie.
		for i, tiempo := range []int64{50, 10, 30, 20, 40} {
			nuevo, err := db.AgregarPunto(punto(1, tiempo, "a"), i%2 == 0)
			require.NoError(t, err)
			assert.True(t, nuevo)
			ultimo, ok, err := db.UltimoPunto(1)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, int64(50), ultimo.Tiempo)
		}
		_, err := db.AgregarPunto(punto(10, 25, "vecina"), false)
		require.NoError(t, err)

		todos, err := db.PuntosEnRango(1, math.MinInt64, math.MaxInt64)
		require.NoError(t, err)
		assert.Equal(t, []int64{10, 20, 30, 40, 50}, tiemposDe(todos))
		rango, err := db.PuntosEnRango(1, 20, 40)
		require.NoError(t, err)
		assert.Equal(t, []int64{20, 30, 40}, tiemposDe(rango), "los dos extremos entran")
		antiguos, err := db.PuntosIngestaAntiguos(1, 2)
		require.NoError(t, err)
		assert.Equal(t, []int64{10, 20}, tiemposDe(antiguos))
	})
}

func TestContrato_MismoTiempoReemplaza(t *testing.T) {
	enCadaMotor(t, func(t *testing.T, abrir func() almacen.Almacen) {
		db := abrir()
		defer db.Cerrar()
		for i, forzar := range []bool{true, false, true} {
			nuevo, err := db.AgregarPunto(punto(1, 10, string(rune('a'+i))), forzar)
			require.NoError(t, err)
			assert.Equal(t, i == 0, nuevo)
		}
		puntos, err := db.PuntosEnRango(1, 0, 100)
		require.NoError(t, err)
		assert.Equal(t, []almacen.Punto{punto(1, 10, "c")}, puntos)
	})
}

func TestContrato_CerrarBloqueYSecuencia(t *testing.T) {
	enCadaMotor(t, func(t *testing.T, abrir func() almacen.Almacen) {
		db := abrir()
		for _, tiempo := range []int64{10, 20, 30} {
			_, err := db.AgregarPunto(punto(1, tiempo, "x"), false)
			require.NoError(t, err)
		}
		// Se borran los tiempos indicados y ningún otro.
		seq1, err := db.CerrarBloque(almacen.Bloque{SerieID: 1, Inicio: 10, Fin: 30, Datos: []byte("b1")}, []int64{10, 30})
		require.NoError(t, err)
		quedan, err := db.PuntosEnRango(1, 0, 100)
		require.NoError(t, err)
		assert.Equal(t, []int64{20}, tiemposDe(quedan))

		// Sin datos solo borra los tiempos.
		seq, err := db.CerrarBloque(almacen.Bloque{SerieID: 1}, []int64{20})
		require.NoError(t, err)
		assert.Zero(t, seq)

		// La secuencia crece también después de borrar el bloque y reabrir.
		require.NoError(t, db.BorrarBloque(1, 10, 30, seq1))
		require.NoError(t, db.Cerrar())
		db = abrir()
		defer db.Cerrar()
		seq2, err := db.CerrarBloque(almacen.Bloque{SerieID: 1, Inicio: 10, Fin: 30, Datos: []byte("b2")}, nil)
		require.NoError(t, err)
		assert.Greater(t, seq2, seq1)

		datos, ok, err := db.ObtenerBloque(1, 10, 30, seq2)
		require.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, []byte("b2"), datos)
		infos, err := db.InfoBloques(1)
		require.NoError(t, err)
		assert.Equal(t, []almacen.InfoBloque{{Inicio: 10, Fin: 30, Seq: seq2, Tamaño: 2}}, infos)
	})
}

func TestContrato_SincronizarYReabrir(t *testing.T) {
	enCadaMotor(t, func(t *testing.T, abrir func() almacen.Almacen) {
		db := abrir()
		require.NoError(t, db.Sincronizar(), "sin nada pendiente")
		_, err := db.AgregarPunto(punto(1, 10, "a"), false)
		require.NoError(t, err)
		require.NoError(t, db.Sincronizar())
		require.NoError(t, db.Sincronizar(), "dos veces seguidas")
		_, err = db.AgregarPunto(punto(1, 20, "b"), false)
		require.NoError(t, err)
		require.NoError(t, db.GuardarNodoID("nodo"))
		require.NoError(t, db.Cerrar())

		db = abrir()
		defer db.Cerrar()
		puntos, err := db.PuntosEnRango(1, 0, 100)
		require.NoError(t, err)
		assert.Equal(t, []almacen.Punto{punto(1, 10, "a"), punto(1, 20, "b")}, puntos)
		id, ok, err := db.ObtenerNodoID()
		require.NoError(t, err)
		assert.True(t, ok)
		assert.Equal(t, "nodo", id)
	})
}
