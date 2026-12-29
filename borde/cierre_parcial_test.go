package borde

// CierreBloqueParcial cuenta el silencio de cada serie (N27): un sensor lento
// que sigue midiendo completa sus bloques, y uno que se detiene no deja puntos
// varados.

import (
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// relojSimulado hace pasar las horas sin esperar: en lugar de adelantar el
// reloj, atrasa la última llegada de todas las series y las fechas de los
// datos que inserta.
type relojSimulado struct {
	t     *testing.T
	g     *GestorBorde
	ahora time.Time
}

func nuevoReloj(t *testing.T, g *GestorBorde) *relojSimulado {
	return &relojSimulado{t: t, g: g, ahora: time.Now().Add(-90 * 24 * time.Hour)}
}

// pasar adelanta d y corre una vuelta de mantenimiento.
func (r *relojSimulado) pasar(d time.Duration) {
	r.t.Helper()
	r.ahora = r.ahora.Add(d)
	r.g.coordinadores.Range(func(_, valor any) bool {
		if cs := valor.(*CoordinadorSerie); cs.ultimaLlegada.Load() != 0 {
			cs.ultimaLlegada.Add(-int64(d))
		}
		return true
	})
	r.g.EjecutarMantenimiento()
}

func (r *relojSimulado) medir(path string) {
	r.t.Helper()
	require.NoError(r.t, r.g.Insertar(path, r.ahora.UnixNano(), 24.5))
}

// medirCada inserta n puntos, separados por intervalo.
func (r *relojSimulado) medirCada(path string, intervalo time.Duration, n int) {
	r.t.Helper()
	for range n {
		r.pasar(intervalo)
		r.medir(path)
	}
}

// puntosPorBloque devuelve cuántos puntos tiene cada bloque de la serie y
// cuántos esperan en la ingesta.
func puntosPorBloque(t *testing.T, g *GestorBorde, path string) (bloques []int, esperan int) {
	t.Helper()
	serie := serieDe(t, g, path)
	// La compactación de un bloque completo corre en segundo plano.
	require.Eventually(t, func() bool {
		return g.contarPuntosIngesta(serie.SerieId) < serie.TamañoBloque
	}, enseguida, 5*time.Millisecond)
	it, err := g.db.BloquesEnRango(serie.SerieId, 0, time.Now().UnixNano())
	require.NoError(t, err)
	defer it.Close()
	for it.Siguiente() {
		puntos, err := g.descomprimirBloque(it.Bloque().Datos, serie)
		require.NoError(t, err)
		bloques = append(bloques, len(puntos))
	}
	require.NoError(t, it.Error())
	return bloques, g.contarPuntosIngesta(serie.SerieId)
}

func serieDe48(path string) tipos.Serie {
	serie := serieReal(path)
	serie.TamañoBloque = 48
	return serie
}

func enCadaMotor(t *testing.T, opts Opciones, prueba func(*testing.T, *GestorBorde, *relojSimulado)) {
	for _, motor := range []string{"pebble", "sqlite"} {
		t.Run(motor, func(t *testing.T) {
			opts.Motor = motor
			g := nodoLocal(t, opts)
			prueba(t, g, nuevoReloj(t, g))
		})
	}
}

// El caso de la N27: temperatura cada 1 hora con bloques de 48. Antes se
// cerraban bloques de unos 25 puntos.
func TestCierreParcial_SensorLentoCompletaSusBloques(t *testing.T) {
	enCadaMotor(t, Opciones{}, func(t *testing.T, g *GestorBorde, r *relojSimulado) {
		require.NoError(t, g.CrearSerie(serieDe48("norte/temp")))
		r.medirCada("norte/temp", time.Hour, 47)
		bloques, esperan := puntosPorBloque(t, g, "norte/temp")
		assert.Empty(t, bloques, "el sensor sigue midiendo: el bloque espera")
		assert.Equal(t, 47, esperan)

		r.medirCada("norte/temp", time.Hour, 1)
		bloques, esperan = puntosPorBloque(t, g, "norte/temp")
		assert.Equal(t, []int{48}, bloques)
		assert.Zero(t, esperan)

		// El siguiente bloque empieza igual.
		r.medirCada("norte/temp", time.Hour, 48)
		bloques, _ = puntosPorBloque(t, g, "norte/temp")
		assert.Equal(t, []int{48, 48}, bloques)
	})
}

// Un sensor que se detiene: sus puntos se cierran 24 h después del último,
// suben al vencer y no queda nada varado.
func TestCierreParcial_SensorDetenido(t *testing.T) {
	enCadaMotor(t, Opciones{}, func(t *testing.T, g *GestorBorde, r *relojSimulado) {
		nube := &s3Falso{}
		g.clienteS3 = nube
		serie := serieDe48("norte/temp")
		serie.TiempoAlmacenamiento = int64(7 * 24 * time.Hour)
		require.NoError(t, g.CrearSerie(serie))
		r.medirCada("norte/temp", time.Hour, 30)

		r.pasar(23 * time.Hour)
		bloques, esperan := puntosPorBloque(t, g, "norte/temp")
		assert.Empty(t, bloques, "todavía no pasaron 24 h de silencio")
		assert.Equal(t, 30, esperan)

		r.pasar(time.Hour)
		bloques, esperan = puntosPorBloque(t, g, "norte/temp")
		assert.Equal(t, []int{30}, bloques)
		assert.Zero(t, esperan)
		res, err := g.ConsultarRango("norte/temp", r.ahora.Add(-90*24*time.Hour), time.Now())
		require.NoError(t, err)
		assert.Len(t, res.Tiempos, 30)

		require.NoError(t, g.migrarPorTiempoAlmacenamiento())
		assert.Equal(t, 1, nube.subidas(g.nodoID+"/"))
	})
}

// Qué pasa con 30 de 48 puntos según cómo se reemplaza el sensor.
func TestCierreParcial_ReemplazoDelSensor(t *testing.T) {
	t.Run("el mismo día, con el mismo nombre", func(t *testing.T) {
		enCadaMotor(t, Opciones{}, func(t *testing.T, g *GestorBorde, r *relojSimulado) {
			require.NoError(t, g.CrearSerie(serieDe48("norte/esp32-1/temp")))
			r.medirCada("norte/esp32-1/temp", time.Hour, 30)
			r.pasar(6 * time.Hour) // sin sensor
			r.medirCada("norte/esp32-1/temp", time.Hour, 18)
			bloques, esperan := puntosPorBloque(t, g, "norte/esp32-1/temp")
			assert.Equal(t, []int{48}, bloques, "30 del viejo y 18 del nuevo")
			assert.Zero(t, esperan)
		})
	})
	t.Run("a la semana, con el mismo nombre", func(t *testing.T) {
		enCadaMotor(t, Opciones{}, func(t *testing.T, g *GestorBorde, r *relojSimulado) {
			require.NoError(t, g.CrearSerie(serieDe48("norte/esp32-1/temp")))
			r.medirCada("norte/esp32-1/temp", time.Hour, 30)
			r.pasar(7 * 24 * time.Hour)
			r.medirCada("norte/esp32-1/temp", time.Hour, 10)
			bloques, esperan := puntosPorBloque(t, g, "norte/esp32-1/temp")
			assert.Equal(t, []int{30}, bloques)
			assert.Equal(t, 10, esperan, "el nuevo empieza otro bloque")
		})
	})
	t.Run("con otro nombre", func(t *testing.T) {
		enCadaMotor(t, Opciones{}, func(t *testing.T, g *GestorBorde, r *relojSimulado) {
			require.NoError(t, g.CrearSerie(serieDe48("norte/esp32-1/temp")))
			require.NoError(t, g.CrearSerie(serieDe48("norte/esp32-5/temp")))
			r.medirCada("norte/esp32-1/temp", time.Hour, 30)
			// El nuevo sigue midiendo: no demora el cierre del viejo.
			r.medirCada("norte/esp32-5/temp", time.Hour, 25)
			bloques, esperan := puntosPorBloque(t, g, "norte/esp32-1/temp")
			assert.Equal(t, []int{30}, bloques)
			assert.Zero(t, esperan)
			bloques, esperan = puntosPorBloque(t, g, "norte/esp32-5/temp")
			assert.Empty(t, bloques)
			assert.Equal(t, 25, esperan)
		})
	})
}

// Un punto atrasado o repetido muestra que el sensor envía; uno rechazado, no.
func TestCierreParcial_QueCuentaComoActividad(t *testing.T) {
	casos := []struct {
		nombre  string
		tiempo  func(r *relojSimulado, primero time.Time) int64
		falla   bool
		bloques []int
		esperan int
	}{
		{"atrasado", func(_ *relojSimulado, primero time.Time) int64 { return primero.Add(-time.Hour).UnixNano() }, false, nil, 2},
		{"repetido", func(_ *relojSimulado, primero time.Time) int64 { return primero.UnixNano() }, false, nil, 1},
		{"rechazado por su fecha", func(*relojSimulado, time.Time) int64 { return 1 }, true, []int{1}, 0},
	}
	for _, caso := range casos {
		t.Run(caso.nombre, func(t *testing.T) {
			enCadaMotor(t, Opciones{}, func(t *testing.T, g *GestorBorde, r *relojSimulado) {
				require.NoError(t, g.CrearSerie(serieDe48("norte/temp")))
				r.medir("norte/temp")
				primero := r.ahora
				r.pasar(20 * time.Hour)
				err := g.Insertar("norte/temp", caso.tiempo(r, primero), 24.5)
				assert.Equal(t, caso.falla, err != nil, "%v", err)
				r.pasar(20 * time.Hour) // 40 h desde el primero, 20 h desde el segundo
				bloques, esperan := puntosPorBloque(t, g, "norte/temp")
				assert.Equal(t, caso.bloques, bloques)
				assert.Equal(t, caso.esperan, esperan)
			})
		})
	}
}

// Un sensor más lento que el plazo cierra bloques de un punto: hay que subir
// CierreBloqueParcial.
func TestCierreParcial_SensorMasLentoQueElPlazo(t *testing.T) {
	casos := []struct {
		nombre  string
		plazo   time.Duration
		bloques []int
		esperan int
	}{
		{"plazo por defecto", 0, []int{1, 1}, 1},
		{"plazo de 5 días", 5 * 24 * time.Hour, nil, 3},
	}
	for _, caso := range casos {
		t.Run(caso.nombre, func(t *testing.T) {
			enCadaMotor(t, Opciones{CierreBloqueParcial: caso.plazo}, func(t *testing.T, g *GestorBorde, r *relojSimulado) {
				require.NoError(t, g.CrearSerie(serieDe48("norte/ph")))
				r.medirCada("norte/ph", 48*time.Hour, 3)
				bloques, esperan := puntosPorBloque(t, g, "norte/ph")
				assert.Equal(t, caso.bloques, bloques)
				assert.Equal(t, caso.esperan, esperan)
			})
		})
	}
}

// Con un plazo mayor que el silencio, el bloque sigue abierto.
func TestCierreParcial_PlazoMuyLargo(t *testing.T) {
	enCadaMotor(t, Opciones{CierreBloqueParcial: 365 * 24 * time.Hour}, func(t *testing.T, g *GestorBorde, r *relojSimulado) {
		require.NoError(t, g.CrearSerie(serieDe48("norte/temp")))
		r.medirCada("norte/temp", time.Hour, 5)
		r.pasar(60 * 24 * time.Hour)
		bloques, esperan := puntosPorBloque(t, g, "norte/temp")
		assert.Empty(t, bloques)
		assert.Equal(t, 5, esperan)
	})
}

// Al reiniciar el nodo, los puntos que esperaban siguen ahí y el silencio se
// cuenta de nuevo.
func TestCierreParcial_Reinicio(t *testing.T) {
	for _, motor := range []string{"pebble", "sqlite"} {
		t.Run(motor, func(t *testing.T) {
			opts := Opciones{Motor: motor, NombreDB: t.TempDir() + "/nodo", Direccion: "localhost", IntervaloMantenimiento: time.Hour}
			g, err := Crear(opts)
			require.NoError(t, err)
			require.NoError(t, g.CrearSerie(serieDe48("norte/temp")))
			r := nuevoReloj(t, g)
			r.medirCada("norte/temp", time.Hour, 5)
			r.pasar(20 * time.Hour)
			g.Cerrar()

			r.g, err = Crear(opts)
			require.NoError(t, err)
			t.Cleanup(r.g.Cerrar)
			r.pasar(20 * time.Hour)
			bloques, esperan := puntosPorBloque(t, r.g, "norte/temp")
			assert.Empty(t, bloques, "20 h desde el reinicio")
			assert.Equal(t, 5, esperan)
			r.pasar(4 * time.Hour)
			bloques, esperan = puntosPorBloque(t, r.g, "norte/temp")
			assert.Equal(t, []int{5}, bloques)
			assert.Zero(t, esperan)
		})
	}
}
