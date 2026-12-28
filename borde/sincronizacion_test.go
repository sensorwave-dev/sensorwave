package borde

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/tipos"
)

// almacenContado cuenta los puntos forzados, los que no, y los Sincronizar.
type almacenContado struct {
	almacen.Almacen
	forzados, sinForzar, sincros atomic.Int64
	sincrosAlCerrar              atomic.Int64
	fallar                       atomic.Bool
}

func (a *almacenContado) AgregarPunto(p almacen.Punto, forzar bool) (bool, error) {
	if forzar {
		a.forzados.Add(1)
	} else {
		a.sinForzar.Add(1)
	}
	return a.Almacen.AgregarPunto(p, forzar)
}

func (a *almacenContado) Sincronizar() error {
	a.sincros.Add(1)
	if a.fallar.Load() {
		return errors.New("disco con errores (simulado)")
	}
	return a.Almacen.Sincronizar()
}

// Cerrar anota cuántos Sincronizar hubo antes. La base la cierra la limpieza de
// crearGestorBordeParaTest.
func (a *almacenContado) Cerrar() error {
	a.sincrosAlCerrar.Store(a.sincros.Load())
	return nil
}

func gestorContado(t *testing.T, intervalo time.Duration) (*GestorBorde, *almacenContado) {
	g := crearGestorBordeParaTest(t)
	db := &almacenContado{Almacen: g.db}
	g.db = db // antes de crear la serie: todavía no hay hilos que lo usen
	g.local.sincronizacion = intervalo
	g.iniciarSincronizacion()
	require.NoError(t, g.CrearSerie(serieReal("inv/temp")))
	return g, db
}

func insertarTres(t *testing.T, g *GestorBorde, desde int) {
	t.Helper()
	base := time.Now().Add(-time.Hour).UnixNano()
	for i := range 3 {
		require.NoError(t, g.Insertar("inv/temp", base+int64(desde+i), 24.5))
	}
}

// 44: por defecto, cada punto se fuerza, y no hay nada que sincronizar.
func TestSincronizacion_CeroFuerzaCadaPunto(t *testing.T) {
	g, db := gestorContado(t, 0)
	insertarTres(t, g, 0)
	g.Cerrar()
	assert.EqualValues(t, 3, db.forzados.Load())
	assert.Zero(t, db.sinForzar.Load())
	assert.Zero(t, db.sincros.Load())
}

func TestSincronizacion_AgrupaYNoEscribeSinPuntos(t *testing.T) {
	g, db := gestorContado(t, 50*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	assert.Zero(t, db.sincros.Load(), "sin puntos nuevos no se escribe")

	insertarTres(t, g, 0)
	require.Eventually(t, func() bool { return db.sincros.Load() > 0 }, 5*time.Second, 5*time.Millisecond)
	assert.Zero(t, db.forzados.Load())
	assert.EqualValues(t, 3, db.sinForzar.Load())
	require.Eventually(t, func() bool { return !g.estadoLocal.sinForzar.Load() }, 5*time.Second, 5*time.Millisecond)
	antes := db.sincros.Load()
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, antes, db.sincros.Load(), "ya estaba todo en el disco")
}

func TestSincronizacion_ReintentaSiFalla(t *testing.T) {
	g, db := gestorContado(t, 20*time.Millisecond)
	db.fallar.Store(true)
	insertarTres(t, g, 0)
	require.Eventually(t, func() bool { return db.sincros.Load() >= 3 }, 5*time.Second, 5*time.Millisecond)
	db.fallar.Store(false)
	require.Eventually(t, func() bool { return !g.estadoLocal.sinForzar.Load() }, 5*time.Second, 5*time.Millisecond)
}

func TestSincronizacion_CerrarFuerzaLoPendiente(t *testing.T) {
	g, db := gestorContado(t, 3*time.Hour)
	insertarTres(t, g, 0)
	assert.Zero(t, db.sincros.Load())
	g.Cerrar()
	assert.EqualValues(t, 1, db.sincros.Load())
	assert.EqualValues(t, 1, db.sincrosAlCerrar.Load(), "antes de cerrar la base")
}

func TestSincronizacion_NegativoEsError(t *testing.T) {
	_, err := Crear(Opciones{NombreDB: t.TempDir(), Direccion: "127.0.0.1", IntervaloSincronizacion: -1})
	require.ErrorContains(t, err, "IntervaloSincronizacion no puede ser negativo")
}

// Inserciones, compactación, sincronización y cierre a la vez, con cada motor
// y la API pública: al reabrir están todos los puntos.
func TestSincronizacion_SimultaneoYReabrir(t *testing.T) {
	for _, motor := range []string{"pebble", "sqlite"} {
		t.Run(motor, func(t *testing.T) {
			opts := Opciones{NombreDB: t.TempDir(), Direccion: "127.0.0.1", Motor: motor, IntervaloSincronizacion: time.Millisecond}
			g, err := Crear(opts)
			require.NoError(t, err)
			const series, puntos = 4, 150
			desde := time.Now().Add(-time.Hour)
			var grupo sync.WaitGroup
			for s := range series {
				path := fmt.Sprintf("inv/temp%d", s)
				require.NoError(t, g.CrearSerie(tipos.Serie{Path: path, TipoDatos: tipos.Real, TamañoBloque: 20,
					CompresionBytes: tipos.Xor, CompresionBloque: tipos.Snappy}))
				grupo.Add(1)
				go func() {
					defer grupo.Done()
					for i := range puntos {
						assert.NoError(t, g.Insertar(path, desde.UnixNano()+int64(i), float64(i)))
					}
				}()
			}
			grupo.Wait()
			g.Cerrar()

			g, err = Crear(opts)
			require.NoError(t, err)
			defer g.Cerrar()
			for s := range series {
				serie := serieDe(t, g, fmt.Sprintf("inv/temp%d", s))
				leidos, err := g.consultarRangoSerie(serie, desde, desde.Add(puntos))
				require.NoError(t, err)
				assert.Len(t, leidos, puntos)
			}
		})
	}
}
