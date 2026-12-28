package pebble

import (
	"math"
	"testing"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sensorwave-dev/sensorwave/almacen"
)

// 44: qué queda después de un corte de luz. El sistema de archivos de prueba
// de Pebble descarta lo que no se forzó al disco.
func TestCorteDeLuz(t *testing.T) {
	agregar := func(t *testing.T, db almacen.Almacen, serie int, tiempo int64, forzar bool) {
		_, err := db.AgregarPunto(almacen.Punto{SerieID: serie, Tiempo: tiempo, Datos: []byte{1}}, forzar)
		require.NoError(t, err)
	}
	casos := map[string]struct {
		escribir func(t *testing.T, db almacen.Almacen)
		quedan   []int64
	}{
		"forzado, no se pierde": {func(t *testing.T, db almacen.Almacen) {
			agregar(t, db, 1, 10, true)
			agregar(t, db, 1, 20, true)
		}, []int64{10, 20}},
		"sin forzar, se pierde": {func(t *testing.T, db almacen.Almacen) {
			agregar(t, db, 1, 10, true)
			agregar(t, db, 1, 20, false)
		}, []int64{10}},
		"Sincronizar asegura lo anterior y no lo posterior": {func(t *testing.T, db almacen.Almacen) {
			agregar(t, db, 1, 10, false)
			agregar(t, db, 1, 20, false)
			require.NoError(t, db.Sincronizar())
			agregar(t, db, 1, 30, false)
		}, []int64{10, 20}},
		"cerrar un bloque de otra serie asegura lo anterior": {func(t *testing.T, db almacen.Almacen) {
			agregar(t, db, 1, 10, false)
			_, err := db.CerrarBloque(almacen.Bloque{SerieID: 2, Inicio: 1, Fin: 2, Datos: []byte{1}}, nil)
			require.NoError(t, err)
			agregar(t, db, 1, 20, false)
		}, []int64{10}},
	}
	for nombre, caso := range casos {
		t.Run(nombre, func(t *testing.T) {
			disco := vfs.NewStrictMem()
			// La carpeta ya existía antes del corte.
			require.NoError(t, disco.MkdirAll("datos", 0o755))
			raiz, err := disco.OpenDir("/")
			require.NoError(t, err)
			require.NoError(t, raiz.Sync())
			require.NoError(t, raiz.Close())

			db, err := abrir("datos", &pebbledb.Options{FS: disco})
			require.NoError(t, err)
			require.NoError(t, db.GuardarNodoID("nodo"))
			caso.escribir(t, db)

			disco.SetIgnoreSyncs(true) // el corte: nada de lo que sigue llega
			require.NoError(t, db.Cerrar())
			disco.ResetToSyncedState()
			disco.SetIgnoreSyncs(false)

			db, err = abrir("datos", &pebbledb.Options{FS: disco})
			require.NoError(t, err, "la base se abre después del corte")
			defer db.Cerrar()
			puntos, err := db.PuntosEnRango(1, math.MinInt64, math.MaxInt64)
			require.NoError(t, err)
			var tiempos []int64
			for _, p := range puntos {
				tiempos = append(tiempos, p.Tiempo)
			}
			assert.Equal(t, caso.quedan, tiempos)
			_, ok, err := db.ObtenerNodoID()
			require.NoError(t, err)
			assert.True(t, ok)
		})
	}
}
