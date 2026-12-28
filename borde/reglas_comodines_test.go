package borde_test

// Reglas con comodines (+, #) y variables ({zona}) sobre un invernadero:
//
//	zona-norte: esp32-1, esp32-2        zona-sur: esp32-3, esp32-4
//	<nodo>/<zona>/<disp>/sensor/humedad_suelo, .../sensor/temperatura,
//	<nodo>/<zona>/<disp>/actuador/riego, <nodo>/clima/lluvia
//
// Cada caso corre con la regla creada por AgregarRegla y por CREATE RULE. Los
// números son los de la tabla de docs/manejo-reglas.md.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/borde"
	"github.com/sensorwave-dev/sensorwave/middleware/cliente_mqtt"
	"github.com/sensorwave-dev/sensorwave/middleware/servidor"
	"github.com/sensorwave-dev/sensorwave/sensorwaveql"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	nodoHuerta = "borde-huerta-0f1e"
	norte1     = "zona-norte/esp32-1"
	norte2     = "zona-norte/esp32-2"
	sur3       = "zona-sur/esp32-3"
	sur4       = "zona-sur/esp32-4"
)

type huerta struct {
	t     *testing.T
	g     *borde.GestorBorde
	db    string
	t0    time.Time
	ahora time.Time

	mu      sync.Mutex
	ordenes []string
	fallan  map[string]bool // órdenes que dan error
}

func nuevaHuerta(t *testing.T) *huerta {
	t.Helper()
	h := &huerta{t: t, db: filepath.Join(t.TempDir(), "db"), t0: time.Now().Add(-6 * time.Hour)}
	h.abrir()
	t.Cleanup(func() { h.g.Cerrar() })
	return h
}

func (h *huerta) abrir() {
	h.t.Helper()
	g, err := borde.Crear(borde.Opciones{NombreDB: h.db, Direccion: "localhost"})
	require.NoError(h.t, err)
	h.g = g
	h.minuto(0)
	borde.PonerInicioReglas(g, h.t0.Add(-time.Hour))
	require.NoError(h.t, g.RegistrarEjecutor("publicar_mqtt", func(a borde.Accion, r *borde.Regla, v map[string]any) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		o := borde.ResolverPlantilla(a.Destino, a.Parametros, r, v) + " " + a.Parametros["comando"]
		if h.fallan[o] {
			return errors.New("actuador caído")
		}
		h.ordenes = append(h.ordenes, o)
		return nil
	}))
}

// minuto pone el reloj de las reglas a esa cantidad de minutos del comienzo.
func (h *huerta) minuto(m float64) {
	h.ahora = h.t0.Add(time.Duration(m * float64(time.Minute)))
	borde.PonerRelojReglas(h.g, h.ahora)
}

func (h *huerta) insertar(path string, valor any) {
	h.t.Helper()
	if _, err := h.g.ObtenerSeries(path); err != nil {
		tipo := tipos.Real
		if _, ok := valor.(bool); ok {
			tipo = tipos.Boolean
		}
		require.NoError(h.t, h.g.CrearSerie(tipos.Serie{Path: path, TipoDatos: tipo, TamañoBloque: 100,
			CompresionBloque: tipos.SinCompresionBloque, CompresionBytes: tipos.SinCompresionBytes}))
	}
	require.NoError(h.t, h.g.Insertar(path, h.ahora.UnixNano(), valor))
	borde.EsperarReglas(h.t, h.g)
}

func (h *huerta) humedad(disp string, valor float64) {
	h.t.Helper()
	h.insertar(nodoHuerta+"/"+disp+"/sensor/humedad_suelo", valor)
}

func (h *huerta) valvula(disp string, abierta bool) {
	h.t.Helper()
	h.insertar(nodoHuerta+"/"+disp+"/actuador/riego", abierta)
}

func (h *huerta) lluvia(llueve bool) {
	h.t.Helper()
	h.insertar(nodoHuerta+"/clima/lluvia", llueve)
}

func (h *huerta) repasar() {
	h.t.Helper()
	borde.RepasarReglas(h.t, h.g)
}

func (h *huerta) falla(ordenes ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fallan = map[string]bool{}
	for _, o := range ordenes {
		h.fallan[o] = true
	}
}

func (h *huerta) reiniciar() {
	h.t.Helper()
	m := h.ahora.Sub(h.t0).Minutes()
	h.g.Cerrar()
	h.abrir()
	h.minuto(m)
	borde.PonerInicioReglas(h.g, h.ahora)
}

// recibe compara las órdenes enviadas desde la última vez, sin importar el orden.
func (h *huerta) recibe(paso string, esperadas ...string) {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	assert.ElementsMatch(h.t, esperadas, h.ordenes, paso)
	h.ordenes = nil
}

// estado devuelve el último valor de swctl/reglas/<grupo>/estado, o -1.
func (h *huerta) estado(grupo string) int64 {
	h.t.Helper()
	r, err := h.g.ConsultarUltimoPunto("swctl/reglas/"+grupo+"/estado", nil, nil)
	if err != nil || len(r.Valores) == 0 {
		return -1
	}
	return r.Valores[0].(int64)
}

// definicion es la misma regla escrita de las dos formas.
type definicion struct {
	regla borde.Regla
	ql    string
}

// porLasDosVias corre el caso con una función que crea reglas por cada vía.
func porLasDosVias(t *testing.T, caso func(t *testing.T, h *huerta, crear func(definicion) error)) {
	t.Run("AgregarRegla", func(t *testing.T) {
		t.Parallel()
		h := nuevaHuerta(t)
		caso(t, h, func(d definicion) error {
			regla := d.regla
			err := h.g.AgregarRegla(&regla)
			borde.EsperarReglas(t, h.g)
			return err
		})
	})
	t.Run("CREATE RULE", func(t *testing.T) {
		t.Parallel()
		h := nuevaHuerta(t)
		caso(t, h, func(d definicion) error {
			_, err := sensorwaveql.NuevoEjecutorBorde(h.g).Ejecutar(context.Background(), d.ql, sensorwaveql.Opciones{})
			borde.EsperarReglas(t, h.g)
			return err
		})
	})
}

func cond(path string, agg borde.TipoAgregacion, op borde.TipoOperador, valor any) borde.Condicion {
	return borde.Condicion{Path: path, VentanaT: 10 * time.Minute, Agregacion: agg, Operador: op, Valor: valor}
}

func mqtt(destino, comando string) []borde.Accion {
	return []borde.Accion{{Tipo: "publicar_mqtt", Destino: destino, Parametros: map[string]string{"comando": comando}}}
}

const (
	porDispositivo = "+/{zona}/{disp}/sensor/humedad_suelo"
	porZona        = "+/{zona}/+/sensor/humedad_suelo"
	sinVariables   = "+/+/+/sensor/humedad_suelo"
	riegoDisp      = "huerta/{zona}/{disp}/comando/riego"
	riegoZona      = "huerta/{zona}/comando/riego"
)

func abre(disp string) string   { return "huerta/" + disp + "/comando/riego encender" }
func cierra(disp string) string { return "huerta/" + disp + "/comando/riego apagar" }

// ---------------------------------------------------------------------------
// Grupo 1: lo que existía antes de la recuperación y de ON NODATA
// ---------------------------------------------------------------------------

func TestComodines_01_UnGrupoPorDispositivo(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "riego", Condiciones: []borde.Condicion{cond(porDispositivo, "", "<", 40.0)}, Acciones: mqtt(riegoDisp, "encender")},
			`CREATE RULE riego WHEN LAST(` + porDispositivo + `) < 40 WINDOW 10m THEN PUBLICAR_MQTT '` + riegoDisp + `' WITH comando=encender`,
		}))
		h.humedad(norte1, 35)
		h.humedad(norte2, 38)
		h.humedad(sur3, 60)
		h.recibe("dos secos", abre(norte1), abre(norte2))
		assert.Equal(t, int64(1), h.estado("riego/esp32-1/zona-norte"))
		assert.Equal(t, int64(1), h.estado("riego/esp32-2/zona-norte"))
		assert.Equal(t, int64(-1), h.estado("riego/esp32-3/zona-sur"))

		// 9: un ESP32 nuevo forma su grupo; los demás no repiten.
		h.minuto(1)
		h.humedad("zona-sur/esp32-5", 30)
		h.recibe("dispositivo nuevo", abre("zona-sur/esp32-5"))
	})
}

func TestComodines_02_VariableYComodinUnGrupoPorZona(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "riego", Condiciones: []borde.Condicion{cond(porZona, "", "<", 40.0)}, Acciones: mqtt(riegoZona, "encender")},
			`CREATE RULE riego WHEN LAST(` + porZona + `) < 40 WINDOW 10m THEN PUBLICAR_MQTT '` + riegoZona + `' WITH comando=encender`,
		}))
		h.humedad(norte1, 35)
		h.recibe("el primero", abre("zona-norte"))
		h.humedad(norte2, 38)
		h.recibe("el segundo de la misma zona no repite")
		h.humedad(sur3, 30)
		h.recibe("otra zona", abre("zona-sur"))
	})
}

func TestComodines_03_SinVariablesUnSoloEstado(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "bomba", Condiciones: []borde.Condicion{cond(sinVariables, "", "<", 40.0)}, Acciones: mqtt("huerta/bomba", "encender")},
			`CREATE RULE bomba WHEN LAST(` + sinVariables + `) < 40 WINDOW 10m THEN PUBLICAR_MQTT 'huerta/bomba' WITH comando=encender`,
		}))
		h.humedad(norte1, 35)
		h.humedad(sur3, 30)
		h.recibe("una sola orden para toda la regla", "huerta/bomba encender")
		assert.Equal(t, int64(1), h.estado("bomba"))
		series, err := h.g.ListarSeriesPorPath("swctl/reglas/bomba/#")
		require.NoError(t, err)
		assert.Len(t, series, 2, "un estado y un registro de acciones")
	})
}

func TestComodines_04_PromedioPorZona(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		h.humedad(norte1, 35)
		h.humedad(norte2, 38)
		h.humedad(sur3, 60)
		h.humedad(sur4, 30)
		c := cond(porZona, borde.AgregacionPromedio, "<", 40.0)
		c.AgregarSeries = true
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "riego", Condiciones: []borde.Condicion{c}, Acciones: mqtt(riegoZona, "encender")},
			`CREATE RULE riego WHEN AVG(` + porZona + `) < 40 WINDOW 10m ALL THEN PUBLICAR_MQTT '` + riegoZona + `' WITH comando=encender`,
		}))
		h.recibe("norte promedia 36,5 y sur 45", abre("zona-norte"))
	})
}

func TestComodines_05_NumeralConVariable(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		path := nodoHuerta + "/{zona}/#"
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "actividad", Condiciones: []borde.Condicion{cond(path, borde.AgregacionConteo, ">=", int64(3))}, Acciones: mqtt("huerta/{zona}/aviso", "activa")},
			`CREATE RULE actividad WHEN COUNT(` + path + `) >= 3 WINDOW 10m THEN PUBLICAR_MQTT 'huerta/{zona}/aviso' WITH comando=activa`,
		}))
		h.humedad(norte1, 50)
		h.valvula(sur3, true)
		h.minuto(1)
		h.humedad(norte1, 51)
		h.valvula(sur3, false)
		h.recibe("dos mediciones por serie")
		h.minuto(2)
		h.valvula(sur3, true)
		h.recibe("# alcanza series sí/no", "huerta/zona-sur/aviso activa")
		h.humedad(norte1, 52)
		h.recibe("y numéricas", "huerta/zona-norte/aviso activa")
	})
}

func TestComodines_06_NumeralConSerieIncompatible(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		h.humedad(norte1, 50)
		h.valvula(norte1, false)
		path := nodoHuerta + "/zona-norte/#"
		err := crear(definicion{
			borde.Regla{ID: "r", Condiciones: []borde.Condicion{cond(path, "", "<", 40.0)}, Acciones: mqtt("x", "y")},
			`CREATE RULE r WHEN LAST(` + path + `) < 40 WINDOW 10m THEN PUBLICAR_MQTT 'x' WITH comando=y`,
		})
		assert.ErrorContains(t, err, norte1+"/actuador/riego")
	})
}

func TestComodines_07_NumeralNoAlcanzaSusRegistros(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "todo", Condiciones: []borde.Condicion{cond("#", borde.AgregacionConteo, ">=", int64(2))}, Acciones: mqtt("huerta/aviso", "hay_datos")},
			`CREATE RULE todo WHEN COUNT(#) >= 2 WINDOW 10m THEN PUBLICAR_MQTT 'huerta/aviso' WITH comando=hay_datos`,
		}))
		h.humedad(norte1, 50)
		h.recibe("un dato")
		h.minuto(1)
		h.humedad(norte1, 50)
		h.recibe("dos datos", "huerta/aviso hay_datos")
		// Las mediciones salen de la ventana: si la regla viera sus propios
		// registros (escritos con la hora real), seguiría disparada.
		h.minuto(60)
		h.humedad(norte1, 50)
		h.recibe("un dato en la ventana")
		assert.Equal(t, int64(0), h.estado("todo"))
	})
}

func TestComodines_08_VariableCompartidaYCondicionGlobal(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		temperatura := "+/{zona}/+/sensor/temperatura"
		lluvia := nodoHuerta + "/clima/lluvia"
		h.lluvia(true)
		h.humedad(norte1, 35)
		h.humedad(sur3, 60)
		h.insertar(nodoHuerta+"/"+norte2+"/sensor/temperatura", 33.0)
		h.insertar(nodoHuerta+"/"+sur3+"/sensor/temperatura", 33.0)
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "riego", Logica: borde.LogicaAND, Condiciones: []borde.Condicion{
				cond(porZona, "", "<", 40.0), cond(temperatura, "", ">", 30.0), cond(lluvia, "", "==", false),
			}, Acciones: mqtt(riegoZona, "encender")},
			`CREATE RULE riego WHEN LAST(` + porZona + `) < 40 WINDOW 10m AND LAST(` + temperatura + `) > 30 WINDOW 10m AND LAST(` + lluvia + `) == false WINDOW 10m
			 THEN PUBLICAR_MQTT '` + riegoZona + `' WITH comando=encender`,
		}))
		h.recibe("llueve")
		h.minuto(1)
		h.lluvia(false)
		h.recibe("paró: solo la zona seca", abre("zona-norte"))
	})
}

func TestComodines_10_PatronesInvalidos(t *testing.T) {
	for _, path := range []string{"*/humedad", "n/zona-+/humedad", "#/humedad", "{zona}/{zona}/humedad", "n/z{ona}/humedad"} {
		t.Run(strings.ReplaceAll(path, "/", "_"), func(t *testing.T) {
			porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
				assert.Error(t, crear(definicion{
					borde.Regla{ID: "r", Condiciones: []borde.Condicion{cond(path, "", "<", 40.0)}, Acciones: mqtt("x", "y")},
					`CREATE RULE r WHEN LAST(` + path + `) < 40 WINDOW 10m THEN PUBLICAR_MQTT 'x' WITH comando=y`,
				}))
				assert.Empty(t, h.g.ListarReglas())
			})
		})
	}
}

// ---------------------------------------------------------------------------
// Grupo 2: recuperación y sin datos
// ---------------------------------------------------------------------------

// riegoB es la regla de Huerta: abre con menos de 40, cierra con más de 50 y
// cierra también sin datos. Con agg y ALL compara la agregación del grupo.
func riegoB(path, destino string, promedio, sinDatos bool) definicion {
	abrir, cerrar := cond(path, "", "<", 40.0), cond(path, "", ">", 50.0)
	funcion, all := "LAST", ""
	if promedio {
		funcion, all = "AVG", " ALL"
		abrir.Agregacion, cerrar.Agregacion = borde.AgregacionPromedio, borde.AgregacionPromedio
		abrir.AgregarSeries, cerrar.AgregarSeries = true, true
	}
	d := definicion{
		borde.Regla{ID: "riego", Condiciones: []borde.Condicion{abrir}, Recuperacion: []borde.Condicion{cerrar},
			Acciones: mqtt(destino, "encender"), AccionesRecuperacion: mqtt(destino, "apagar")},
		fmt.Sprintf(`CREATE RULE riego WHEN %[1]s(%[2]s) < 40 WINDOW 10m%[3]s RECOVER WHEN %[1]s(%[2]s) > 50 WINDOW 10m%[3]s
			THEN PUBLICAR_MQTT '%[4]s' WITH comando=encender
			ON RECOVER PUBLICAR_MQTT '%[4]s' WITH comando=apagar`, funcion, path, all, destino),
	}
	if sinDatos {
		d.regla.AccionesSinDatos = mqtt(destino, "apagar")
		d.ql += ` ON NODATA PUBLICAR_MQTT '` + destino + `' WITH comando=apagar`
	}
	return d
}

func TestComodines_11_RecuperaSoloElDispositivo(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(riegoB(porDispositivo, riegoDisp, false, true)))
		h.humedad(norte1, 35)
		h.humedad(norte2, 38)
		h.recibe("dos secos", abre(norte1), abre(norte2))
		h.minuto(1)
		h.humedad(norte1, 52)
		h.humedad(norte2, 45)
		h.recibe("se recupera uno", cierra(norte1))
		assert.Equal(t, int64(0), h.estado("riego/esp32-1/zona-norte"))
		assert.Equal(t, int64(1), h.estado("riego/esp32-2/zona-norte"))
	})
}

func TestComodines_12_RecuperaCuandoCumplenTodas(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(riegoB(porZona, riegoZona, false, true)))
		h.humedad(norte2, 60)
		h.humedad(norte1, 35)
		h.recibe("35 y 60", abre("zona-norte"))
		h.minuto(1)
		h.humedad(norte1, 45)
		h.recibe("45 y 60: el que tenía sed no llegó a 50")
		h.minuto(2)
		h.humedad(norte1, 52)
		h.recibe("52 y 60", cierra("zona-norte"))
	})
}

func TestComodines_13_RecuperaElPromedio(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(riegoB(porZona, riegoZona, true, true)))
		h.humedad(norte1, 60)
		h.humedad(norte2, 16)
		h.recibe("promedio 38", abre("zona-norte"))
		// Cada 11 minutos, para que el promedio sea solo el de estas mediciones.
		h.minuto(11)
		h.ponerJuntas(map[string]float64{norte1: 60, norte2: 34})
		h.recibe("promedio 47")
		h.minuto(22)
		h.ponerJuntas(map[string]float64{norte1: 42, norte2: 60})
		h.recibe("promedio 51", cierra("zona-norte"))
	})
}

// ponerJuntas inserta varias humedades y evalúa recién después de la última.
func (h *huerta) ponerJuntas(valores map[string]float64) {
	h.t.Helper()
	require.NoError(h.t, h.g.HabilitarMotorReglas(false))
	for disp, v := range valores {
		h.humedad(disp, v)
	}
	require.NoError(h.t, h.g.HabilitarMotorReglas(true))
	borde.EsperarReglas(h.t, h.g)
}

func TestComodines_14_SinDatosEsElGrupoEntero(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(riegoB(porZona, riegoZona, false, true)))
		h.humedad(norte1, 35)
		h.humedad(norte2, 45)
		h.recibe("abre", abre("zona-norte"))
		h.minuto(8)
		h.humedad(norte2, 45)
		h.minuto(15)
		h.repasar()
		h.recibe("esp32-1 callado, esp32-2 informa")
		h.minuto(19)
		h.repasar()
		h.repasar()
		h.recibe("los dos callados, una sola vez", cierra("zona-norte"))
		assert.Equal(t, int64(3), h.estado("riego/zona-norte"))
		assert.Equal(t, 1, h.g.ObtenerEstadoMotorReglas().GruposSinDatos)
	})
}

func TestComodines_15_SinDatosDeUnDispositivo(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		require.NoError(t, crear(riegoB(porDispositivo, riegoDisp, false, true)))
		h.humedad(norte1, 35)
		h.humedad(norte2, 35)
		h.recibe("abren", abre(norte1), abre(norte2))
		h.minuto(11)
		h.humedad(norte2, 36)
		h.repasar()
		h.recibe("solo el callado", cierra(norte1))
	})
}

func callado(path, destino string, all bool) definicion {
	c := cond(path, borde.AgregacionConteo, "==", int64(0))
	c.AgregarSeries = all
	texto := ""
	if all {
		texto = " ALL"
	}
	return definicion{
		borde.Regla{ID: "callado", Condiciones: []borde.Condicion{c}, Acciones: mqtt(destino, "sin_datos")},
		`CREATE RULE callado WHEN COUNT(` + path + `) == 0 WINDOW 10m` + texto + ` THEN PUBLICAR_MQTT '` + destino + `' WITH comando=sin_datos`,
	}
}

func TestComodines_16_17_18_ConteoCero(t *testing.T) {
	numeral := nodoHuerta + "/{zona}/#"
	for _, c := range []struct {
		nombre string
		path   string
		all    bool
		conUno []string // avisos con esp32-1 callado
		conDos []string // avisos nuevos con los dos callados
	}{
		{"16 alcanza una serie", porZona, false, []string{"alerta/zona-norte sin_datos"}, nil},
		{"17 ALL cuenta las que informan", porZona, true, nil, []string{"alerta/zona-norte sin_datos"}},
		{"18 numeral", numeral, false, []string{"alerta/zona-norte sin_datos"}, nil},
	} {
		t.Run(c.nombre, func(t *testing.T) {
			porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
				require.NoError(t, crear(callado(c.path, "alerta/{zona}", c.all)))
				h.humedad(norte1, 45)
				h.humedad(norte2, 45)
				h.recibe("los dos informan")
				h.minuto(11)
				h.humedad(norte2, 45)
				h.repasar()
				h.recibe("uno callado", c.conUno...)
				h.minuto(22)
				h.repasar()
				h.recibe("los dos callados", c.conDos...)
			})
		})
	}
}

func TestComodines_19_RecuperacionGlobal(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		lluvia := nodoHuerta + "/clima/lluvia"
		h.lluvia(false)
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "riego", Condiciones: []borde.Condicion{cond(porZona, "", "<", 40.0)},
				Recuperacion: []borde.Condicion{cond(lluvia, "", "==", true)},
				Acciones:     mqtt(riegoZona, "encender"), AccionesRecuperacion: mqtt(riegoZona, "apagar")},
			`CREATE RULE riego WHEN LAST(` + porZona + `) < 40 WINDOW 10m RECOVER WHEN LAST(` + lluvia + `) == true WINDOW 10m
			 THEN PUBLICAR_MQTT '` + riegoZona + `' WITH comando=encender ON RECOVER PUBLICAR_MQTT '` + riegoZona + `' WITH comando=apagar`,
		}))
		h.humedad(norte1, 35)
		h.humedad(sur3, 38)
		h.recibe("dos zonas secas", abre("zona-norte"), abre("zona-sur"))
		h.minuto(1)
		h.humedad(norte1, 45)
		h.recibe("45, sin lluvia")
		h.lluvia(true)
		h.recibe("llueve: sur sigue por debajo de 40", cierra("zona-norte"))
	})
}

func TestComodines_20_RecuperacionConOtrasVariables(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		for _, rec := range []string{porDispositivo, "+/{lugar}/+/sensor/humedad_suelo"} {
			d := definicion{
				borde.Regla{ID: "r", Condiciones: []borde.Condicion{cond(porZona, "", "<", 40.0)},
					Recuperacion: []borde.Condicion{cond(rec, "", ">", 50.0)}, Acciones: mqtt(riegoZona, "encender")},
				`CREATE RULE r WHEN LAST(` + porZona + `) < 40 WINDOW 10m RECOVER WHEN LAST(` + rec + `) > 50 WINDOW 10m THEN PUBLICAR_MQTT '` + riegoZona + `' WITH comando=encender`,
			}
			assert.ErrorContains(t, crear(d), "mismas variables")
		}
		d := callado(porZona, "x", false)
		d.regla.AccionesSinDatos = mqtt("x", "y")
		d.ql += ` ON NODATA PUBLICAR_MQTT 'x' WITH comando=y`
		assert.ErrorContains(t, crear(d), "nunca se ejecutarían")
	})
}

func TestComodines_21_RepetirSiLaValvulaSeCerro(t *testing.T) {
	porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
		valvula := "+/{zona}/{disp}/actuador/riego"
		for _, d := range []string{norte1, norte2} {
			h.humedad(d, 35)
			h.valvula(d, true)
		}
		require.NoError(t, crear(definicion{
			borde.Regla{ID: "riego_repetir", Condiciones: []borde.Condicion{cond(porDispositivo, "", "<", 40.0), cond(valvula, "", "==", false)},
				Acciones: mqtt(riegoDisp, "encender")},
			`CREATE RULE riego_repetir WHEN LAST(` + porDispositivo + `) < 40 WINDOW 10m AND LAST(` + valvula + `) == false WINDOW 10m
			 THEN PUBLICAR_MQTT '` + riegoDisp + `' WITH comando=encender`,
		}))
		h.recibe("abiertas")
		for m := 1.0; m <= 3; m += 2 {
			h.minuto(m)
			h.valvula(norte1, false)
			h.recibe("esp32-1 se reinició", abre(norte1))
			h.minuto(m + 1)
			h.valvula(norte1, true)
			h.recibe("abierta otra vez")
		}
	})
}

// ---------------------------------------------------------------------------
// Grupo 3: sistema completo
// ---------------------------------------------------------------------------

// 22. Sensores, regla, broker MQTT y válvulas. Se comparan las válvulas.
func TestComodines_22_RiegoPorMQTT(t *testing.T) {
	h := nuevaHuerta(t)
	direccion := borde.DireccionLibre(t)
	host, puerto, err := net.SplitHostPort(direccion)
	require.NoError(t, err)
	iniciar := func() *servidor.Servidor { // el mismo middleware que usa Huerta
		s, err := servidor.Nuevo(servidor.Config{MQTT: []servidor.Escucha{{Direccion: direccion}}})
		require.NoError(t, err)
		require.NoError(t, s.Iniciar())
		return s
	}
	cerrar := func(s *servidor.Servidor) {
		ctx, cancelar := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelar()
		assert.NoError(t, s.Cerrar(ctx))
	}
	broker := iniciar()
	conectar := func() *cliente_mqtt.ClienteMQTT {
		c, err := cliente_mqtt.Conectar(host, puerto)
		require.NoError(t, err)
		return c
	}
	nodo := conectar()
	defer nodo.Desconectar()
	require.NoError(t, h.g.RegistrarEjecutor("publicar_mqtt", borde.CrearEjecutorPublicar(nodo)))

	// Cuatro válvulas: obedecen e informan su estado.
	var mu sync.Mutex
	abiertas := map[string]bool{}
	ordenes := map[string]int{}
	escuchar := func(c *cliente_mqtt.ClienteMQTT) {
		require.NoError(t, c.Suscribir("huerta/+/+/comando/riego", func(topico string, datos []byte) {
			var p borde.PayloadActuador
			if json.Unmarshal(datos, &p) != nil {
				return
			}
			partes := strings.Split(topico, "/")
			mu.Lock()
			defer mu.Unlock()
			abiertas[partes[1]+"/"+partes[2]] = p.Comando == "encender"
			ordenes[partes[1]+"/"+partes[2]]++
		}))
	}
	valvulas := conectar()
	escuchar(valvulas)
	quedan := func(paso string, esperadas ...string) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			mu.Lock()
			defer mu.Unlock()
			var hay []string
			for d, a := range abiertas {
				if a {
					hay = append(hay, d)
				}
			}
			assert.ElementsMatch(c, esperadas, hay, paso)
		}, 10*time.Second, 5*time.Millisecond)
	}

	d := riegoB(porDispositivo, riegoDisp, false, true)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	for disp, v := range map[string]float64{norte1: 35, norte2: 45, sur3: 60, sur4: 30} {
		h.humedad(disp, v)
	}
	quedan("dos secos", norte1, sur4)
	for i, v := range []float64{41, 39, 41, 39} { // oscila
		h.minuto(1 + float64(i))
		h.humedad(norte1, v)
	}
	h.humedad(sur4, 55)
	quedan("sur4 se recuperó", norte1)
	mu.Lock()
	assert.Equal(t, map[string]int{norte1: 1, sur4: 2}, ordenes, "la oscilación no repite, y a las otras no les llega nada")
	mu.Unlock()

	// Se corta el broker: la orden para sur3 sale con el reintento.
	cerrar(broker)
	valvulas.Desconectar()
	require.Eventually(t, func() bool { return nodo.Publicar("x", "x") != nil }, 45*time.Second, 5*time.Millisecond)
	h.minuto(6)
	h.humedad(sur3, 20)
	assert.Equal(t, 1, h.g.ObtenerEstadoMotorReglas().ReintentosPendientes)
	broker = iniciar()
	defer cerrar(broker)
	valvulas = conectar()
	defer valvulas.Desconectar()
	escuchar(valvulas)
	require.Eventually(t, func() bool { return nodo.Publicar("x", "x") == nil }, 45*time.Second, 20*time.Millisecond)
	h.repasar()
	quedan("volvió el broker", norte1, sur3)

	// esp32-1 se calla: se cierra sola.
	h.minuto(15)
	h.humedad(sur3, 25)
	h.repasar()
	quedan("esp32-1 callado", sur3)
}

// 23. Al reiniciar, cada grupo conserva su estado y nadie recibe otra orden.
func TestComodines_23_Reinicio(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.humedad(sur3, 35) // quedará callado, y estaba disparado
	h.humedad(sur4, 45) // quedará callado, y estaba en reposo
	h.minuto(12)
	h.humedad(norte1, 35)
	h.humedad(norte2, 45)
	h.repasar()
	h.recibe("antes", abre(norte1), abre(sur3), cierra(sur3), cierra(sur4))

	estados := func() []int64 {
		return []int64{h.estado("riego/esp32-1/zona-norte"), h.estado("riego/esp32-2/zona-norte"),
			h.estado("riego/esp32-3/zona-sur"), h.estado("riego/esp32-4/zona-sur")}
	}
	require.Equal(t, []int64{1, -1, 3, 2}, estados())
	h.reiniciar()
	h.repasar()
	h.minuto(13)
	h.humedad(norte1, 36)
	h.humedad(norte2, 45)
	h.recibe("después")
	assert.Equal(t, []int64{1, -1, 3, 2}, estados())

	h.minuto(14)
	h.humedad(norte1, 52)
	h.humedad(norte2, 38)
	h.humedad(sur3, 52)
	h.humedad(sur4, 52)
	h.recibe("y siguen desde ahí", cierra(norte1), abre(norte2), cierra(sur3))
	assert.Equal(t, []int64{0, 1, 0, 0}, estados())
}

// 25. Muchos dispositivos a la vez: cada uno recibe exactamente su orden.
func TestComodines_25_MuchosGrupos(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, false)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	const n = 200
	esperadas := make([]string, n)
	var wg sync.WaitGroup
	for i := range n {
		disp := fmt.Sprintf("zona-%d/esp32-%d", i%5, i)
		path := nodoHuerta + "/" + disp + "/sensor/humedad_suelo"
		esperadas[i] = abre(disp)
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := h.g.CrearSerie(tipos.Serie{Path: path, TipoDatos: tipos.Real, TamañoBloque: 100,
				CompresionBloque: tipos.SinCompresionBloque, CompresionBytes: tipos.SinCompresionBytes})
			if assert.NoError(t, err) {
				assert.NoError(t, h.g.Insertar(path, h.ahora.UnixNano(), 30.0))
			}
		}()
	}
	wg.Wait()
	borde.EsperarReglas(t, h.g)
	h.recibe("200 válvulas", esperadas...)
}

// ---------------------------------------------------------------------------
// Estados de la regla
// ---------------------------------------------------------------------------

// La tabla «Un día con cada regla» de docs/manejo-reglas.md.
func TestEstados_UnDia(t *testing.T) {
	for _, sinDatos := range []bool{false, true} {
		nombre := map[bool]string{false: "A solo RECOVER", true: "B con ON NODATA"}[sinDatos]
		t.Run(nombre, func(t *testing.T) {
			porLasDosVias(t, func(t *testing.T, h *huerta, crear func(definicion) error) {
				require.NoError(t, crear(riegoB(porDispositivo, riegoDisp, false, sinDatos)))
				h.humedad(norte1, 60)
				h.recibe("60")
				h.minuto(1)
				h.humedad(norte1, 39)
				h.recibe("39", abre(norte1))
				for i, v := range []float64{41, 39, 45} {
					h.minuto(2 + float64(i))
					h.humedad(norte1, v)
					h.recibe("oscila")
				}
				h.minuto(15)
				h.repasar()
				if sinDatos {
					h.recibe("callado", cierra(norte1))
				} else {
					h.recibe("callado: conserva el estado")
				}
				h.minuto(20)
				h.humedad(norte1, 38)
				if sinDatos {
					h.recibe("vuelve con 38", abre(norte1))
				} else {
					h.recibe("vuelve con 38: sigue abierta")
				}
				h.minuto(21)
				h.humedad(norte1, 52)
				h.recibe("52", cierra(norte1))
			})
		})
	}
}

// Vuelta de los datos después de ON NODATA, según el valor y el estado previo.
func TestEstados_VueltaDeLosDatos(t *testing.T) {
	for _, c := range []struct {
		antes, vuelve float64
		orden         []string
		estado        int64
	}{
		{35, 38, []string{abre(norte1)}, 1},
		{35, 45, nil, 3},
		{35, 55, []string{cierra(norte1)}, 0},
		{45, 38, []string{abre(norte1)}, 1},
		{45, 45, nil, 0},
		{45, 55, nil, 0},
	} {
		t.Run(fmt.Sprintf("%v a %v", c.antes, c.vuelve), func(t *testing.T) {
			t.Parallel()
			h := nuevaHuerta(t)
			d := riegoB(porDispositivo, riegoDisp, false, true)
			require.NoError(t, h.g.AgregarRegla(&d.regla))
			h.humedad(norte1, c.antes)
			h.minuto(11)
			h.repasar()
			h.recibirTodo()
			h.minuto(12)
			h.humedad(norte1, c.vuelve)
			h.recibe("vuelve", c.orden...)
			assert.Equal(t, c.estado, h.estado("riego/esp32-1/zona-norte"))
			if c.estado == 3 {
				// En la banda espera; otro silencio vuelve a ejecutar ON NODATA.
				h.minuto(23)
				h.repasar()
				h.recibe("otro silencio", cierra(norte1))
				h.minuto(24)
				h.humedad(norte1, 55)
				h.recibe("55", cierra(norte1))
			}
		})
	}
}

func (h *huerta) recibirTodo() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ordenes = nil
}

// «Apagar» falla a 52 %: se insiste aunque baje a 45, hasta que sale o hasta
// que la regla vuelve a disparar.
func TestEstados_FallaLaRecuperacion(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.humedad(norte1, 35)
	h.falla(cierra(norte1))
	h.minuto(1)
	h.humedad(norte1, 52)
	h.minuto(2)
	h.humedad(norte1, 45)
	h.repasar()
	h.recibe("falla", abre(norte1))
	assert.Equal(t, 1, h.g.ObtenerEstadoMotorReglas().ReintentosPendientes)
	assert.Equal(t, int64(1), h.estado("riego/esp32-1/zona-norte"))
	h.falla()
	h.repasar()
	h.recibe("insiste en la banda", cierra(norte1))
	assert.Equal(t, int64(0), h.estado("riego/esp32-1/zona-norte"))

	h.minuto(3)
	h.humedad(norte1, 35)
	h.falla(cierra(norte1))
	h.minuto(4)
	h.humedad(norte1, 52)
	h.minuto(5)
	h.humedad(norte1, 35)
	h.falla()
	h.repasar()
	h.recibe("volvió a disparar: no llega un apagar viejo", abre(norte1), abre(norte1))
}

// La alerta falla con la válvula abierta y el nodo se reinicia en la banda: la
// regla recuerda que abrió y cierra al superar 50.
func TestEstados_ReinicioConAccionesSinTerminar(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	d.regla.Acciones = append(d.regla.Acciones, mqtt("alerta", "avisar")...)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.falla("alerta avisar")
	h.humedad(norte1, 35)
	h.recibe("solo la válvula", abre(norte1))
	require.Equal(t, int64(4), h.estado("riego/esp32-1/zona-norte"))
	h.minuto(1)
	h.humedad(norte1, 45)
	h.recibe("en la banda")

	h.reiniciar()
	h.minuto(2)
	h.humedad(norte1, 52)
	h.recibe("cierra aunque la alerta no salió", cierra(norte1))
	assert.Equal(t, int64(0), h.estado("riego/esp32-1/zona-norte"))
	h.falla()
	h.repasar()
	h.recibe("la alerta vieja se abandona")

	// Con la humedad todavía baja, el reinicio repite la regla completa.
	h.falla("alerta avisar")
	h.minuto(3)
	h.humedad(norte1, 35)
	h.reiniciar()
	h.falla()
	h.minuto(4)
	h.humedad(norte1, 36)
	h.recibe("repite", abre(norte1), abre(norte1), "alerta avisar")
	assert.Equal(t, int64(1), h.estado("riego/esp32-1/zona-norte"))
}

// Falla ON NODATA: se reintenta mientras no haya datos.
func TestEstados_FallaSinDatos(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.humedad(norte1, 35)
	h.falla(cierra(norte1))
	h.minuto(11)
	h.repasar()
	h.recibe("no salió", abre(norte1))
	h.falla()
	h.repasar()
	h.repasar()
	h.recibe("reintento", cierra(norte1))

	h.minuto(12)
	h.humedad(norte1, 35)
	h.falla(cierra(norte1))
	h.minuto(23)
	h.repasar()
	h.minuto(24)
	h.humedad(norte1, 45)
	h.falla()
	h.repasar()
	h.recibe("volvió en la banda: espera", abre(norte1))
	h.minuto(25)
	h.humedad(norte1, 52)
	h.recibe("y se recupera", cierra(norte1))
}

// Un error de lectura no cambia el estado ni ejecuta ON NODATA.
func TestEstados_ErrorDeLectura(t *testing.T) {
	h := nuevaHuerta(t)
	fallar := borde.FallarLecturas(h.g)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.humedad(norte1, 35)
	h.recibe("abre", abre(norte1))
	fallar.Store(true)
	h.minuto(11)
	h.repasar()
	h.recibe("no se pudo leer")
	fallar.Store(false)
	assert.Equal(t, int64(1), h.estado("riego/esp32-1/zona-norte"))
	h.repasar()
	h.recibe("ahora sí se sabe que no hay datos", cierra(norte1))
}

// Después de una hora apagado no se declara nada sin datos hasta que pasa una
// ventana completa. Tampoco para una serie recién creada.
func TestEstados_EsperaAlArrancar(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	c := callado(porDispositivo, "alerta/{disp}", false)
	require.NoError(t, h.g.AgregarRegla(&c.regla))
	h.humedad(norte1, 35)
	h.recibe("abre", abre(norte1))

	h.minuto(70)
	h.reiniciar()
	h.repasar()
	h.minuto(79)
	h.repasar()
	h.recibe("recién arrancó")
	h.minuto(81)
	h.repasar()
	h.recibe("pasó una ventana", cierra(norte1), "alerta/esp32-1 sin_datos")

	require.NoError(t, h.g.CrearSerie(tipos.Serie{Path: nodoHuerta + "/" + norte2 + "/sensor/humedad_suelo", TipoDatos: tipos.Real,
		TamañoBloque: 100, CompresionBloque: tipos.SinCompresionBloque, CompresionBytes: tipos.SinCompresionBytes}))
	h.repasar()
	h.recibe("recién creada")
	h.minuto(92)
	h.repasar()
	h.recibe("nunca informó", cierra(norte2), "alerta/esp32-2 sin_datos")
}

// AND y OR cuando de una de las condiciones no hay datos.
func TestEstados_LogicaSinDatos(t *testing.T) {
	temperatura := "+/{zona}/{disp}/sensor/temperatura"
	for _, c := range []struct {
		logica  borde.TipoLogica
		humedad float64
		orden   []string
	}{
		{borde.LogicaAND, 35, []string{cierra(norte1)}}, // no se sabe
		{borde.LogicaAND, 60, nil},                      // no se cumple
		{borde.LogicaOR, 35, []string{abre(norte1)}},    // se cumple
		{borde.LogicaOR, 60, []string{cierra(norte1)}},  // no se sabe
	} {
		t.Run(fmt.Sprintf("%s %v", c.logica, c.humedad), func(t *testing.T) {
			t.Parallel()
			h := nuevaHuerta(t)
			h.insertar(nodoHuerta+"/"+norte1+"/sensor/temperatura", 33.0)
			h.minuto(11)
			h.humedad(norte1, c.humedad)
			require.NoError(t, h.g.AgregarRegla(&borde.Regla{ID: "riego", Logica: c.logica,
				Condiciones: []borde.Condicion{cond(porDispositivo, "", "<", 40.0), cond(temperatura, "", ">", 30.0)},
				Acciones:    mqtt(riegoDisp, "encender"), AccionesSinDatos: mqtt(riegoDisp, "apagar")}))
			borde.EsperarReglas(t, h.g)
			h.recibe("", c.orden...)
		})
	}
}

// Por qué una regla complementaria no debe cerrar la válvula: la de riego no
// se entera, y al volver el sensor con 38 no abre.
func TestEstados_LaComplementariaNoReemplazaSinDatos(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, false)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	c := callado(porDispositivo, riegoDisp, false)
	c.regla.Acciones = mqtt(riegoDisp, "apagar")
	require.NoError(t, h.g.AgregarRegla(&c.regla))
	h.humedad(norte1, 35)
	h.minuto(15)
	h.repasar()
	h.recibe("cierra la otra regla", abre(norte1), cierra(norte1))
	h.minuto(60)
	h.humedad(norte1, 38)
	h.recibe("la zona queda sin riego")
}

// Envíos cada 15 minutos con una ventana de 10.
func TestEstados_VentanaCorta(t *testing.T) {
	for _, sinDatos := range []bool{false, true} {
		h := nuevaHuerta(t)
		d := riegoB(porDispositivo, riegoDisp, false, sinDatos)
		require.NoError(t, h.g.AgregarRegla(&d.regla))
		for m := 0.0; m < 45; m += 15 {
			h.minuto(m)
			h.humedad(norte1, 35)
			h.minuto(m + 11)
			h.repasar()
		}
		if sinDatos {
			h.recibe("abre y cierra", abre(norte1), cierra(norte1), abre(norte1), cierra(norte1), abre(norte1), cierra(norte1))
		} else {
			h.recibe("una sola vez", abre(norte1))
		}
	}
}

// Deshabilitar o eliminar la regla no ejecuta ON RECOVER.
func TestEstados_DeshabilitarNoCierra(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.humedad(norte1, 35)
	require.NoError(t, h.g.HabilitarRegla("riego", false))
	h.repasar()
	h.recibe("solo la apertura", abre(norte1))
	assert.Equal(t, int64(0), h.estado("riego/esp32-1/zona-norte"))
}

// Eliminar la serie deja el grupo en reposo, sin acciones.
func TestEstados_EliminarLaSerie(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.humedad(norte1, 35)
	require.NoError(t, h.g.EliminarSerie(nodoHuerta+"/"+norte1+"/sensor/humedad_suelo"))
	borde.EsperarReglas(t, h.g)
	h.recibe("solo la apertura", abre(norte1))
	assert.Equal(t, int64(0), h.estado("riego/esp32-1/zona-norte"))
}

// Una regla con todas las cláusulas es la misma por las dos vías, después de
// guardarla y leerla, y al volver a crearla con el texto de LIST RULES.
func TestEstados_IdaYVuelta(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porZona, riegoZona, true, true)
	d.regla.Recuperacion = append(d.regla.Recuperacion, cond(nodoHuerta+"/clima/lluvia", "", "==", true))
	d.regla.LogicaRecuperacion = borde.LogicaOR
	d.ql = strings.Replace(d.ql, "THEN", "OR LAST("+nodoHuerta+"/clima/lluvia) == true WINDOW 10m THEN", 1)
	d.regla.Nombre = "riego"
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	leer := func() tipos.Regla {
		r, err := h.g.ObtenerRegla("riego")
		require.NoError(t, err)
		return borde.ReglaATipos(r)
	}
	original := leer()
	require.Len(t, original.Recuperacion, 2)
	h.reiniciar()
	require.Equal(t, original, leer(), "guardada y leída")

	ql := sensorwaveql.NuevoEjecutorBorde(h.g)
	texto := "CREATE RULE riego WHEN " + sensorwaveql.TextoCondiciones(original) + " THEN " + sensorwaveql.TextoAcciones(original)
	for _, t2 := range []string{d.ql, texto} {
		require.NoError(t, h.g.EliminarRegla("riego"))
		_, err := ql.Ejecutar(context.Background(), t2, sensorwaveql.Opciones{})
		require.NoError(t, err, t2)
		// 40 en el texto es entero; en la regla por función, real.
		assert.Equal(t, sensorwaveql.TextoCondiciones(original), sensorwaveql.TextoCondiciones(leer()))
		assert.Equal(t, original.Acciones, leer().Acciones)
		assert.Equal(t, original.AccionesRecuperacion, leer().AccionesRecuperacion)
		assert.Equal(t, original.AccionesSinDatos, leer().AccionesSinDatos)
	}
	datos, err := json.Marshal(leer())
	require.NoError(t, err)
	var viajada tipos.Regla
	require.NoError(t, json.Unmarshal(datos, &viajada))
	r, err := borde.ReglaDesdeTipos(viajada)
	require.NoError(t, err)
	assert.Equal(t, sensorwaveql.TextoCondiciones(original), sensorwaveql.TextoCondiciones(borde.ReglaATipos(r)))
}

// Si «apagar» no sale y el nodo se reinicia, no se repite lo que faltaba de
// THEN: la regla quedó disparada y sin nada pendiente de abrir.
func TestEstados_ReinicioConLaRecuperacionPendiente(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	d.regla.Acciones = append(d.regla.Acciones, mqtt("alerta", "avisar")...)
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.falla("alerta avisar", cierra(norte1))
	h.humedad(norte1, 35)
	h.minuto(1)
	h.humedad(norte1, 52)
	h.recibe("no pudo cerrar", abre(norte1))
	assert.Equal(t, int64(1), h.estado("riego/esp32-1/zona-norte"))

	h.reiniciar()
	h.falla()
	h.minuto(2)
	h.humedad(norte1, 45)
	h.repasar()
	h.recibe("en la banda no reabre")
	h.minuto(3)
	h.humedad(norte1, 52)
	h.recibe("cierra", cierra(norte1))
}

// Sin datos no hay valores, pero {serie} se resuelve igual.
func TestEstados_SerieEnSinDatos(t *testing.T) {
	h := nuevaHuerta(t)
	d := riegoB(porDispositivo, riegoDisp, false, true)
	d.regla.AccionesSinDatos = mqtt("alerta/{serie_2}/{serie_4}", "avisar")
	require.NoError(t, h.g.AgregarRegla(&d.regla))
	h.humedad(norte1, 45)
	h.minuto(11)
	h.repasar()
	h.recibe("", "alerta/esp32-1/humedad_suelo avisar")
}
