package borde

// Bloque B, lecturas del borde: consulta consistente con la compactación (51),
// secuencia de bloques para datos atrasados o reenviados (N20), lectura de un
// bloque sin cargar todos (43), borrado por rango (46) y borrado de una serie
// sincronizado con inserciones y compactaciones (52).

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/almacen"
	pebblemotor "github.com/sensorwave-dev/sensorwave/almacen/pebble"
	sqlitemotor "github.com/sensorwave-dev/sensorwave/almacen/sqlite"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var motores = []string{"pebble", "sqlite"}

func serieChica(path string) tipos.Serie {
	serie := serieReal(path)
	serie.TamañoBloque = 5
	return serie
}

func esperarBloques(t *testing.T, g *GestorBorde, path string, n int) {
	t.Helper()
	id := serieDe(t, g, path).SerieId
	require.Eventually(t, func() bool {
		infos, err := g.db.InfoBloques(id)
		return err == nil && len(infos) == n
	}, 5*time.Second, 5*time.Millisecond, "esperaba %d bloques", n)
}

// valoresDe devuelve tiempo → valor de una serie consultada por rango.
func valoresDe(t *testing.T, g *GestorBorde, path string, desde, hasta int64) map[int64]any {
	t.Helper()
	res, err := g.ConsultarRango(path, time.Unix(0, desde), time.Unix(0, hasta))
	require.NoError(t, err)
	valores := make(map[int64]any, len(res.Tiempos))
	for i, tiempo := range res.Tiempos {
		_, repetido := valores[tiempo]
		require.False(t, repetido, "tiempo repetido %d", tiempo)
		valores[tiempo] = res.Valores[i][0]
	}
	return valores
}

// 51: una consulta nunca pierde puntos aunque una compactación ocurra a la
// vez. Antes leía los bloques sin lock y la ingesta con lock: si la
// compactación movía puntos en el medio, no aparecían en ninguno.
func TestConsulta_NoPierdePuntosDuranteLaCompactacion(t *testing.T) {
	for _, motor := range motores {
		t.Run(motor, func(t *testing.T) {
			g := nodoLocal(t, Opciones{Motor: motor})
			require.NoError(t, g.CrearSerie(serieChica("inv/temp")))
			base := time.Now().Add(-time.Hour).UnixNano()

			var insertados atomic.Int64
			listo := make(chan struct{})
			go func() {
				defer close(listo)
				for i := range 1500 {
					if err := g.Insertar("inv/temp", base+int64(i)*int64(time.Millisecond), float64(i)); err != nil {
						t.Error(err)
						return
					}
					insertados.Store(int64(i + 1))
				}
			}()

			fin := base + int64(time.Hour)
			for consultando := true; consultando; {
				select {
				case <-listo:
					consultando = false
				default:
				}
				antes := insertados.Load()
				res, err := g.ConsultarRango("inv/temp", time.Unix(0, base), time.Unix(0, fin))
				if err != nil && antes == 0 {
					continue // todavía no hay datos
				}
				require.NoError(t, err)
				require.GreaterOrEqual(t, int64(len(res.Tiempos)), antes,
					"la consulta perdió puntos insertados antes de empezar")
			}
		})
	}
}

// N20, caso 1: un valor reenviado gana sobre el del bloque viejo, sin
// importar el inicio del bloque nuevo.
func TestN20_ElValorReenviadoGana(t *testing.T) {
	for _, motor := range motores {
		for _, conAnterior := range []bool{false, true} {
			nombre := motor + "/sin 09:59"
			if conAnterior {
				nombre = motor + "/con 09:59"
			}
			t.Run(nombre, func(t *testing.T) {
				g := nodoLocal(t, Opciones{Motor: motor})
				require.NoError(t, g.CrearSerie(serieChica("inv/temp")))
				minuto := int64(time.Minute)
				t1000 := time.Now().Add(-2 * time.Hour).Truncate(time.Hour).UnixNano()

				// Bloque A: 10:00–10:04, con 10:02 = 20 °C.
				for i := range int64(5) {
					require.NoError(t, g.Insertar("inv/temp", t1000+i*minuto, 20.0))
				}
				esperarBloques(t, g, "inv/temp", 1)

				// Reenvío de 10:02 = 21 °C con otros datos: bloque B.
				lote := []int64{t1000 + 2*minuto, t1000 + 57*minuto, t1000 + 58*minuto, t1000 + 59*minuto}
				if conAnterior {
					lote = append(lote, t1000-minuto) // B empieza antes que A
				} else {
					lote = append(lote, t1000+56*minuto)
				}
				for _, tiempo := range lote {
					valor := 30.0
					if tiempo == t1000+2*minuto {
						valor = 21.0
					}
					require.NoError(t, g.Insertar("inv/temp", tiempo, valor))
				}
				esperarBloques(t, g, "inv/temp", 2)

				valores := valoresDe(t, g, "inv/temp", t1000-time.Hour.Nanoseconds(), t1000+time.Hour.Nanoseconds())
				assert.Equal(t, 21.0, valores[t1000+2*minuto])
				assert.Len(t, valores, 9, "5 de A + 4 nuevos; 10:02 una sola vez")

				desde, hasta := time.Unix(0, t1000+2*minuto), time.Unix(0, t1000+2*minuto)
				ultimo, err := g.ConsultarUltimoPunto("inv/temp", &desde, &hasta)
				require.NoError(t, err)
				require.Len(t, ultimo.Valores, 1)
				assert.Equal(t, 21.0, ultimo.Valores[0])
			})
		}
	}
}

// N20, caso 2: un bloque con el mismo inicio y fin que otro ya no lo
// reemplaza; las mediciones del medio siguen.
func TestN20_MismoTramoNoReemplazaAlBloque(t *testing.T) {
	for _, motor := range motores {
		t.Run(motor, func(t *testing.T) {
			g := nodoLocal(t, Opciones{Motor: motor})
			require.NoError(t, g.CrearSerie(serieChica("inv/temp")))
			minuto := int64(time.Minute)
			t1000 := time.Now().Add(-2 * time.Hour).Truncate(time.Hour).UnixNano()
			for i := range int64(5) {
				require.NoError(t, g.Insertar("inv/temp", t1000+i*minuto, float64(20+i)))
			}
			esperarBloques(t, g, "inv/temp", 1)

			// Se reenvían solo 10:00 y 10:04 y se cierran como bloque parcial.
			require.NoError(t, g.Insertar("inv/temp", t1000, 30.0))
			require.NoError(t, g.Insertar("inv/temp", t1000+4*minuto, 34.0))
			require.True(t, g.compactarBloque(coordinadorDe(t, g, "inv/temp"), 5))

			infos, err := g.db.InfoBloques(serieDe(t, g, "inv/temp").SerieId)
			require.NoError(t, err)
			require.Len(t, infos, 2)
			assert.Equal(t, [2]int64{infos[0].Inicio, infos[0].Fin}, [2]int64{infos[1].Inicio, infos[1].Fin}, "mismo tramo")
			assert.NotEqual(t, infos[0].Seq, infos[1].Seq)

			valores := valoresDe(t, g, "inv/temp", t1000, t1000+4*minuto)
			assert.Equal(t, map[int64]any{
				t1000:            30.0,
				t1000 + minuto:   21.0,
				t1000 + 2*minuto: 22.0,
				t1000 + 3*minuto: 23.0,
				t1000 + 4*minuto: 34.0,
			}, valores)

			ultimo, err := g.ConsultarUltimoPunto("inv/temp", nil, nil)
			require.NoError(t, err)
			assert.Equal(t, 34.0, ultimo.Valores[0], "LAST desempata por secuencia")
		})
	}
}

func abrirMotorPrueba(t *testing.T, motor, ruta string) almacen.Almacen {
	t.Helper()
	var db almacen.Almacen
	var err error
	if motor == "sqlite" {
		db, err = sqlitemotor.Abrir(ruta)
	} else {
		db, err = pebblemotor.Abrir(ruta)
	}
	require.NoError(t, err)
	return db
}

// N20 y 43: la secuencia crece y sobrevive al reabrir; ObtenerBloque lee un
// bloque por su identificación exacta.
func TestAlmacen_SecuenciaYObtenerBloque(t *testing.T) {
	for _, motor := range motores {
		t.Run(motor, func(t *testing.T) {
			ruta := t.TempDir() + "/db"
			db := abrirMotorPrueba(t, motor, ruta)
			s1, err := db.CerrarBloque(almacen.Bloque{SerieID: 1, Inicio: 10, Fin: 20, Datos: []byte("a")}, nil)
			require.NoError(t, err)
			s2, err := db.CerrarBloque(almacen.Bloque{SerieID: 1, Inicio: 10, Fin: 20, Datos: []byte("b")}, nil)
			require.NoError(t, err)
			s0, err := db.CerrarBloque(almacen.Bloque{SerieID: 1}, nil) // sin datos: no consume secuencia
			require.NoError(t, err)
			assert.Equal(t, []int64{1, 2, 0}, []int64{s1, s2, s0})
			require.NoError(t, db.Cerrar())

			db = abrirMotorPrueba(t, motor, ruta)
			defer db.Cerrar()
			s3, err := db.CerrarBloque(almacen.Bloque{SerieID: 2, Inicio: 5, Fin: 6, Datos: []byte("c")}, nil)
			require.NoError(t, err)
			assert.Equal(t, int64(3), s3)

			datos, ok, err := db.ObtenerBloque(1, 10, 20, 1)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, []byte("a"), datos)
			datos, ok, err = db.ObtenerBloque(1, 10, 20, 2)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, []byte("b"), datos)
			_, ok, err = db.ObtenerBloque(1, 10, 20, 3)
			require.NoError(t, err)
			assert.False(t, ok)

			require.NoError(t, db.BorrarBloque(1, 10, 20, 1))
			infos, err := db.InfoBloques(1)
			require.NoError(t, err)
			assert.Equal(t, []almacen.InfoBloque{{Inicio: 10, Fin: 20, Seq: 2, Tamaño: 1}}, infos)
		})
	}
}

// 43: BloquesEnRango no devuelve bloques que empiezan después del rango ni
// que terminan antes.
func TestAlmacen_BloquesEnRango(t *testing.T) {
	for _, motor := range motores {
		t.Run(motor, func(t *testing.T) {
			db := abrirMotorPrueba(t, motor, t.TempDir()+"/db")
			defer db.Cerrar()
			for _, b := range [][2]int64{{10, 20}, {30, 40}, {50, 60}} {
				_, err := db.CerrarBloque(almacen.Bloque{SerieID: 1, Inicio: b[0], Fin: b[1], Datos: []byte{1}}, nil)
				require.NoError(t, err)
			}
			tramos := func(desde, hasta int64) [][2]int64 {
				iter, err := db.BloquesEnRango(1, desde, hasta)
				require.NoError(t, err)
				defer iter.Close()
				var r [][2]int64
				for iter.Siguiente() {
					r = append(r, [2]int64{iter.Bloque().Inicio, iter.Bloque().Fin})
				}
				require.NoError(t, iter.Error())
				return r
			}
			assert.Equal(t, [][2]int64{{10, 20}, {30, 40}}, tramos(15, 35))
			assert.Empty(t, tramos(41, 49))
			assert.Equal(t, [][2]int64{{50, 60}}, tramos(60, 70))
			assert.Equal(t, [][2]int64{{10, 20}, {30, 40}, {50, 60}}, tramos(math.MinInt64, math.MaxInt64))
		})
	}
}

// 46: borrar una serie borra su ingesta y sus bloques y no toca los de una
// serie con SerieId vecino (1 y 10 comparten prefijo en las claves).
func TestAlmacen_BorrarSerieNoTocaLaVecina(t *testing.T) {
	for _, motor := range motores {
		t.Run(motor, func(t *testing.T) {
			db := abrirMotorPrueba(t, motor, t.TempDir()+"/db")
			defer db.Cerrar()
			for _, id := range []int{1, 10} {
				for tiempo := range int64(3) {
					_, err := db.AgregarPunto(almacen.Punto{SerieID: id, Tiempo: tiempo, Datos: []byte{1}}, true)
					require.NoError(t, err)
				}
				_, err := db.CerrarBloque(almacen.Bloque{SerieID: id, Inicio: 100, Fin: 200, Datos: []byte{1}}, nil)
				require.NoError(t, err)
			}
			require.NoError(t, db.GuardarSerie("a", []byte{1}))
			require.NoError(t, db.BorrarSerie("a", 1))
			require.NoError(t, db.BorrarDatosDeSerie(1)) // también por la otra vía

			puntos, err := db.PuntosEnRango(1, math.MinInt64, math.MaxInt64)
			require.NoError(t, err)
			assert.Empty(t, puntos)
			infos, err := db.InfoBloques(1)
			require.NoError(t, err)
			assert.Empty(t, infos)
			_, ok, err := db.ObtenerSerie("a")
			require.NoError(t, err)
			assert.False(t, ok)

			puntos, err = db.PuntosEnRango(10, math.MinInt64, math.MaxInt64)
			require.NoError(t, err)
			assert.Len(t, puntos, 3)
			infos, err = db.InfoBloques(10)
			require.NoError(t, err)
			assert.Len(t, infos, 1)
		})
	}
}

// 52: dos borrados simultáneos de la misma serie no tiran abajo el nodo: uno
// borra y el otro responde «serie no encontrada».
func TestEliminarSerie_DosBorradosALaVez(t *testing.T) {
	for range 20 {
		g := nodoLocal(t, Opciones{})
		require.NoError(t, g.CrearSerie(serieChica("inv/temp")))
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := range errs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = g.EliminarSerie("inv/temp")
			}()
		}
		wg.Wait()
		bien := 0
		for _, err := range errs {
			if err == nil {
				bien++
			} else {
				require.ErrorIs(t, err, errSerieNoEncontrada)
			}
		}
		assert.Equal(t, 1, bien)
	}
}

// 52: con inserciones y compactaciones en curso, al terminar el borrado no
// queda nada del SerieId borrado.
func TestEliminarSerie_SinHuerfanos(t *testing.T) {
	for _, motor := range motores {
		t.Run(motor, func(t *testing.T) {
			for range 10 {
				g := nodoLocal(t, Opciones{Motor: motor})
				require.NoError(t, g.CrearSerie(serieChica("inv/temp")))
				id := serieDe(t, g, "inv/temp").SerieId
				base := time.Now().Add(-time.Hour).UnixNano()

				var wg sync.WaitGroup
				var siguiente atomic.Int64
				for range 4 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for {
							i := siguiente.Add(1)
							err := g.Insertar("inv/temp", base+i*int64(time.Millisecond), 1.0)
							if errors.Is(err, errSerieNoEncontrada) {
								return
							}
							if err != nil {
								t.Error(err)
								return
							}
						}
					}()
				}
				time.Sleep(20 * time.Millisecond)
				require.NoError(t, g.EliminarSerie("inv/temp"))
				wg.Wait()

				// Una compactación que llegue tarde no escribe nada.
				g.EjecutarMantenimiento()

				puntos, err := g.db.PuntosEnRango(id, math.MinInt64, math.MaxInt64)
				require.NoError(t, err)
				assert.Empty(t, puntos, "puntos huérfanos")
				infos, err := g.db.InfoBloques(id)
				require.NoError(t, err)
				assert.Empty(t, infos, "bloques huérfanos")
			}
		})
	}
}

// almacenLento demora AgregarPunto o CerrarBloque mientras su bandera esté
// activa, y avisa cuando una llamada entra a la demora.
type almacenLento struct {
	almacen.Almacen
	agregar, cerrar atomic.Bool
	entro           chan struct{}
}

func (a *almacenLento) demorar(activa *atomic.Bool) {
	if activa.CompareAndSwap(true, false) {
		a.entro <- struct{}{}
		time.Sleep(100 * time.Millisecond)
	}
}

func (a *almacenLento) AgregarPunto(p almacen.Punto, forzar bool) (bool, error) {
	a.demorar(&a.agregar)
	return a.Almacen.AgregarPunto(p, forzar)
}

func (a *almacenLento) CerrarBloque(b almacen.Bloque, tiempos []int64) (int64, error) {
	a.demorar(&a.cerrar)
	return a.Almacen.CerrarBloque(b, tiempos)
}

// 52: EliminarSerie espera a una inserción que ya pasó la verificación y a
// una compactación en curso; ninguna deja datos del SerieId borrado.
func TestEliminarSerie_EsperaInsercionYCompactacion(t *testing.T) {
	for _, caso := range []string{"inserción", "compactación"} {
		t.Run(caso, func(t *testing.T) {
			g := crearGestorBordeParaTest(t)
			lento := &almacenLento{Almacen: g.db, entro: make(chan struct{}, 1)}
			g.db = lento // antes de crear la serie: todavía no hay hilos que lo usen
			require.NoError(t, g.CrearSerie(serieChica("inv/temp")))
			id := serieDe(t, g, "inv/temp").SerieId
			base := time.Now().Add(-time.Hour).UnixNano()
			for i := range int64(4) {
				require.NoError(t, g.Insertar("inv/temp", base+i, 1.0))
			}

			if caso == "inserción" {
				lento.agregar.Store(true)
			} else {
				lento.cerrar.Store(true) // la quinta medición dispara la compactación
			}
			insertado := make(chan error, 1)
			go func() { insertado <- g.Insertar("inv/temp", base+4, 1.0) }()
			<-lento.entro // la escritura o la compactación está en curso

			require.NoError(t, g.EliminarSerie("inv/temp"))
			require.NoError(t, <-insertado)
			require.ErrorIs(t, g.Insertar("inv/temp", base+5, 1.0), errSerieNoEncontrada)
			time.Sleep(150 * time.Millisecond) // por si algo quedó escribiendo

			puntos, err := g.db.PuntosEnRango(id, math.MinInt64, math.MaxInt64)
			require.NoError(t, err)
			assert.Empty(t, puntos, "puntos huérfanos")
			infos, err := g.db.InfoBloques(id)
			require.NoError(t, err)
			assert.Empty(t, infos, "bloques huérfanos")
		})
	}
}
