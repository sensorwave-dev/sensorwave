package borde

// Tests de caracterización de las falencias del motor de reglas.
//
// Cada test afirma el comportamiento ACTUAL (defectuoso) y por eso pasa hoy,
// salvo los marcados como resueltos, que afirman el comportamiento correcto.
// El comentario "Esperado:" describe el comportamiento correcto. Cuando se
// corrija una falencia, su test va a fallar y hay que invertirlo.
//
// El análisis completo está en docs/analisis-motor-reglas.md. La numeración
// TestFalencia_NN coincide con la tabla de ese documento.

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sensorwave-dev/sensorwave/almacen"
	"github.com/sensorwave-dev/sensorwave/tipos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ============================================================================
// HELPERS
// ============================================================================

type llamadaAccion struct {
	tipo    string
	destino string // Destino resuelto con ResolverPlantilla
	valores map[string]interface{}
}

// registroAcciones es un ejecutor que guarda cada invocación.
type registroAcciones struct {
	mu       sync.Mutex
	llamadas []llamadaAccion
}

func (r *registroAcciones) ejecutor(accion Accion, regla *Regla, valores map[string]interface{}) error {
	copia := make(map[string]interface{}, len(valores))
	for k, v := range valores {
		copia[k] = v
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.llamadas = append(r.llamadas, llamadaAccion{
		tipo:    accion.Tipo,
		destino: ResolverPlantilla(accion.Destino, accion.Parametros, regla, valores),
		valores: copia,
	})
	return nil
}

func (r *registroAcciones) cantidad() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.llamadas)
}

func (r *registroAcciones) ultima(t *testing.T) llamadaAccion {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.llamadas, "no hubo llamadas al ejecutor")
	return r.llamadas[len(r.llamadas)-1]
}

// gestorConRegistro crea un gestor de test con el ejecutor "registrar".
func gestorConRegistro(t *testing.T) (*GestorBorde, *registroAcciones) {
	t.Helper()
	g := crearGestorBordeParaTest(t)
	reg := &registroAcciones{}
	require.NoError(t, g.RegistrarEjecutor("registrar", reg.ejecutor))
	return g, reg
}

func crearSerieFalencia(t *testing.T, g *GestorBorde, path string, tipo tipos.TipoDatos) {
	t.Helper()
	require.NoError(t, g.CrearSerie(tipos.Serie{
		Path:             path,
		TipoDatos:        tipo,
		TamañoBloque:     100,
		CompresionBloque: tipos.SinCompresionBloque,
		CompresionBytes:  tipos.SinCompresionBytes,
	}))
}

// insertarEn inserta con el reloj de las reglas en ese instante y espera a que
// el motor termine de evaluar y de ejecutar las acciones.
func insertarEn(t *testing.T, g *GestorBorde, path string, instante time.Time, valor any) {
	t.Helper()
	ponerReloj(g, instante)
	require.NoError(t, g.Insertar(path, instante.UnixNano(), valor))
	esperarReglas(t, g)
}

// ponerReloj fija el instante en que se evalúan las reglas.
func ponerReloj(g *GestorBorde, instante time.Time) {
	g.motorReglas.mu.Lock()
	defer g.motorReglas.mu.Unlock()
	g.motorReglas.ahora = func() time.Time { return instante }
}

// esperarReglas espera a que no queden reglas por evaluar ni acciones corriendo.
func esperarReglas(t *testing.T, g *GestorBorde) {
	t.Helper()
	mr := g.motorReglas
	require.Eventually(t, func() bool {
		mr.muMarcas.Lock()
		defer mr.muMarcas.Unlock()
		return len(mr.marcadas) == 0 && !mr.evaluando && mr.activas.Load() == 0
	}, time.Minute, time.Millisecond, "el motor de reglas no terminó")
}

// ponerInicio cambia desde cuándo se consideran conocidas las series que ya
// existían, para no esperar una ventana antes de declararlas sin datos.
func ponerInicio(g *GestorBorde, instante time.Time) {
	g.motorReglas.mu.Lock()
	defer g.motorReglas.mu.Unlock()
	g.motorReglas.inicio = instante
	clear(g.motorReglas.altas)
}

// evaluarCondicion indica si la condición se cumple en algún grupo.
func (mr *MotorReglas) evaluarCondicion(c *Condicion, instante time.Time) bool {
	for _, g := range mr.evaluarGrupos(&Regla{Condiciones: []Condicion{*c}}, instante) {
		if g.disparo.veredicto == cumple {
			return true
		}
	}
	return false
}

// condicion arma una condición con ventana de una hora salvo que se indique otra.
func condicion(path string, agg TipoAgregacion, op TipoOperador, valor interface{}) Condicion {
	return Condicion{Path: path, VentanaT: time.Hour, Agregacion: agg, Operador: op, Valor: valor}
}

// reglaFalencia arma una regla con una condición y acciones de los tipos dados
// (por defecto, una acción "registrar").
func reglaFalencia(id string, cond Condicion, destino string, tiposAccion ...string) *Regla {
	if len(tiposAccion) == 0 {
		tiposAccion = []string{"registrar"}
	}
	acciones := make([]Accion, 0, len(tiposAccion))
	for _, tipo := range tiposAccion {
		acciones = append(acciones, Accion{Tipo: tipo, Destino: destino})
	}
	return &Regla{
		ID:          id,
		Nombre:      id,
		Condiciones: []Condicion{cond},
		Acciones:    acciones,
		Logica:      LogicaAND,
	}
}

// ============================================================================
// 1. SIN ESTADO: LAS ACCIONES SE REPITEN
// ============================================================================

// RESUELTA (disparo único): la acción se ejecuta una vez al pasar a "cumplida"
// y no se repite mientras la condición siga cumpliéndose.
func TestFalencia_01_Resuelta_DisparoUnico(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula")))

	base := time.Now()
	for i := 0; i < 3; i++ {
		insertarEn(t, g, "nodo1/humedad", base.Add(time.Duration(i)*time.Second), 30.0)
	}

	assert.Equal(t, 1, reg.cantidad(), "una sola acción mientras la condición se sigue cumpliendo")

	// Deja de cumplir y vuelve a cumplir: dispara de nuevo, una vez.
	insertarEn(t, g, "nodo1/humedad", base.Add(10*time.Second), 55.0)
	insertarEn(t, g, "nodo1/humedad", base.Add(11*time.Second), 30.0)
	insertarEn(t, g, "nodo1/humedad", base.Add(12*time.Second), 30.0)
	assert.Equal(t, 2, reg.cantidad(), "al rearmarse vuelve a disparar una sola vez")
}

// ============================================================================
// 2. TODAS LAS REGLAS, SINCRÓNICO, ERROR DESCARTADO
// ============================================================================

// RESUELTA: solo se evalúan las reglas que usan la serie que llegó.
func TestFalencia_02_Resuelta_OtraSerieNoEvaluaLaRegla(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	crearSerieFalencia(t, g, "otra/temp", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula")))

	base := time.Now()
	insertarEn(t, g, "nodo1/humedad", base, 30.0)
	require.Equal(t, 1, reg.cantidad())
	for i := 1; i <= 5; i++ {
		insertarEn(t, g, "otra/temp", base.Add(time.Duration(i)*time.Second), 20.0)
	}

	regla, err := g.ObtenerRegla("riego")
	require.NoError(t, err)
	assert.Equal(t, base.UnixNano(), regla.UltimaEval.UnixNano(), "otra/temp no evalúa la regla de nodo1/humedad")

	// Una regla nueva o cambiada actualiza la relación serie → reglas.
	otra := reglaFalencia("riego", condicion("otra/temp", "", OperadorMenor, 40.0), "riego/valvula")
	require.NoError(t, g.ActualizarDefinicionRegla(otra))
	esperarReglas(t, g)
	insertarEn(t, g, "otra/temp", base.Add(time.Minute), 20.0)
	regla, err = g.ObtenerRegla("riego")
	require.NoError(t, err)
	assert.Equal(t, base.Add(time.Minute).UnixNano(), regla.UltimaEval.UnixNano())
}

// RESUELTA: la evaluación y las acciones ocurren fuera de Insertar.
func TestFalencia_02_Resuelta_InsertarNoEsperaLaAccion(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	llego, seguir := make(chan struct{}), make(chan struct{})
	require.NoError(t, g.RegistrarEjecutor("lento", func(Accion, *Regla, map[string]interface{}) error {
		close(llego)
		<-seguir
		return nil
	}))
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula", "lento")))

	// Con la acción todavía bloqueada, las inserciones vuelven.
	require.NoError(t, g.Insertar("nodo1/humedad", time.Now().UnixNano(), 30.0))
	<-llego
	require.NoError(t, g.Insertar("nodo1/humedad", time.Now().UnixNano(), 31.0))
	assert.Equal(t, 1, g.ObtenerEstadoMotorReglas().AccionesEnCurso)
	close(seguir)
	esperarReglas(t, g)
	assert.Equal(t, 0, g.ObtenerEstadoMotorReglas().AccionesEnCurso)
}

// RESUELTA: el error de una acción queda en el estado y en el registro.
func TestFalencia_02_Resuelta_ErrorDeAccionVisible(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	require.NoError(t, g.RegistrarEjecutor("falla", func(Accion, *Regla, map[string]interface{}) error {
		return errors.New("actuador caído")
	}))
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula", "falla")))

	insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)

	estado := g.ObtenerEstadoMotorReglas()
	assert.Equal(t, int64(1), estado.AccionesFallidas)
	assert.Equal(t, 1, estado.ReintentosPendientes)
	assert.Contains(t, estado.UltimoError, "actuador caído")
	registro, err := g.ConsultarUltimoPunto("swctl/reglas/riego/acciones", nil, nil)
	require.NoError(t, err)
	assert.Contains(t, registro.Valores[0], "actuador caído")
	assert.Equal(t, estadoDisparadaEnCurso, ultimoEstado(t, g, "swctl/reglas/riego/estado"), "figura sin terminar")
}

// ============================================================================
// 3. CON WILDCARD, _serie ES LA PRIMERA SERIE DE LA CONSULTA
// ============================================================================

// Esperado: la acción recibe la serie que cumplió la condición (nodo2).
func TestFalencia_03_SerieDeContextoEsLaPrimeraAlfabetica(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	crearSerieFalencia(t, g, "nodo2/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("+/humedad", "", OperadorMenor, 40.0), "riego/{serie_0}/valvula")))

	base := time.Now()
	insertarEn(t, g, "nodo1/humedad", base, 60.0)
	require.Equal(t, 0, reg.cantidad())
	insertarEn(t, g, "nodo2/humedad", base.Add(time.Second), 30.0)

	llamada := reg.ultima(t)
	assert.Equal(t, "nodo1/humedad", llamada.valores["_serie"], "hoy: nodo1 (60) en lugar de nodo2 (30)")
	assert.Equal(t, "riego/nodo1/valvula", llamada.destino, "hoy: se acciona la válvula del nodo equivocado")
}

// ============================================================================
// 4. AgregarSeries=true SIN AGREGACIÓN COMPARA SOLO Valores[0]
// ============================================================================

// Esperado: rechazar la combinación o agregar todas las series.
// RESUELTA: se rechaza. Los reemplazos no dependen del orden de las series.
func TestFalencia_04_Resuelta_ALLSinAgregacionSeRechaza(t *testing.T) {
	g, _ := gestorConRegistro(t)
	for _, agregacion := range []TipoAgregacion{"", "last"} {
		cond := condicion("+/humedad", agregacion, OperadorMenor, 40.0)
		cond.AgregarSeries = true
		err := g.AgregarRegla(reglaFalencia("riego", cond, "riego/valvula"))
		require.ErrorContains(t, err, "MAX(...) < 40 ALL")
		assert.Equal(t, 400, EstadoHTTPError(err))

		regla := reglaFalencia("riego", condicion("+/humedad", "", OperadorMenor, 40.0), "riego/valvula")
		regla.Recuperacion = []Condicion{cond}
		require.ErrorContains(t, g.AgregarRegla(regla), "condición de recuperación 0 inválida")
	}

	casos := []struct {
		agregacion TipoAgregacion
		all        bool
		llamadas   int
	}{
		{AgregacionMaximo, true, 0},   // todas por debajo de 40
		{AgregacionPromedio, true, 0}, // el promedio es 45
		{AgregacionMinimo, true, 1},   // alguna por debajo de 40
		{"", false, 1},                // alguna por debajo de 40
	}
	for _, c := range casos {
		for _, v := range [][2]float64{{60, 30}, {30, 60}} {
			g, reg := gestorConRegistro(t)
			base := time.Now()
			for i, path := range []string{"nodo1/humedad", "nodo2/humedad"} {
				crearSerieFalencia(t, g, path, tipos.Real)
				insertarEn(t, g, path, base, v[i])
			}
			cond := condicion("+/humedad", c.agregacion, OperadorMenor, 40.0)
			cond.AgregarSeries = c.all
			require.NoError(t, g.AgregarRegla(reglaFalencia("riego", cond, "riego/valvula")))
			esperarReglas(t, g)
			assert.Equal(t, c.llamadas, reg.cantidad(), "%q ALL=%v %v", c.agregacion, c.all, v)
		}
	}
}

// Una regla guardada antes del cambio se carga con un aviso y no dispara.
func TestFalencia_04_Resuelta_ReglaGuardadaNoDecide(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	cond := condicion("+/humedad", "", OperadorMenor, 40.0)
	cond.AgregarSeries = true
	regla := reglaFalencia("riego", cond, "riego/valvula")
	regla.Activa = true
	require.NoError(t, g.motorReglas.guardarRegla(regla))
	require.NoError(t, g.motorReglas.cargarReglasExistentes())

	insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)
	assert.Equal(t, 0, reg.cantidad())
	assert.Contains(t, strings.Join(g.AdvertenciasRegla(regla), "\n"), "condición 0: no se evalúa")
}

// ============================================================================
// 5. RECUPERACIÓN E HISTÉRESIS
// ============================================================================

// Esperado: al subir por encima del umbral de recuperación (50) se ejecuta la
// acción de recuperación ("apagar").
// RESUELTA: RECOVER WHEN y ON RECOVER.
func TestFalencia_05_Resuelta_Recuperacion(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	regla := reglaFalencia("riego", condicion("nodo1/humedad", "", OperadorMenor, 40.0), "encender")
	regla.Recuperacion = []Condicion{condicion("nodo1/humedad", "", OperadorMayor, 50.0)}
	regla.AccionesRecuperacion = []Accion{{Tipo: "registrar", Destino: "apagar"}}
	require.NoError(t, g.AgregarRegla(regla))

	base := time.Now()
	for i, v := range []float64{60, 30, 45, 55, 60} {
		insertarEn(t, g, "nodo1/humedad", base.Add(time.Duration(i)*time.Second), v)
	}
	assert.Equal(t, []string{"encender", "apagar"}, destinos(reg))
}

// ============================================================================
// 6. OSCILACIÓN ALREDEDOR DEL UMBRAL
// ============================================================================

// RESUELTA con RECOVER WHEN: la oscilación no repite la acción (N1).
func TestFalencia_06_Resuelta_OscilacionNoRepite(t *testing.T) {
	for _, conBanda := range []bool{false, true} {
		g, reg := gestorConRegistro(t)
		crearSerieFalencia(t, g, "nodo1/temp", tipos.Real)
		regla := reglaFalencia("aviso", condicion("nodo1/temp", "", OperadorMayor, 35.0), "aviso")
		if conBanda {
			regla.Recuperacion = []Condicion{condicion("nodo1/temp", "", OperadorMenor, 33.0)}
		}
		require.NoError(t, g.AgregarRegla(regla))
		base := time.Now()
		for i, v := range []float64{35.1, 34.9, 35.1, 34.9, 35.1} {
			insertarEn(t, g, "nodo1/temp", base.Add(time.Duration(i)*time.Second), v)
		}
		if conBanda {
			assert.Equal(t, 1, reg.cantidad())
		} else {
			assert.Equal(t, 3, reg.cantidad(), "sin banda, un aviso por cruce")
		}
	}
}

// ============================================================================
// 7. SIN DATOS Y ERROR NO SON "NO CUMPLE"
// ============================================================================

// lecturaFallida simula un disco que no deja leer.
type lecturaFallida struct {
	almacen.Almacen
	fallar atomic.Bool
}

func (l *lecturaFallida) BloquesEnRango(id int, desde, hasta int64) (almacen.IterBloques, error) {
	if l.fallar.Load() {
		return nil, errors.New("disco dañado")
	}
	return l.Almacen.BloquesEnRango(id, desde, hasta)
}

// RESUELTA: sin datos, error de lectura y no cumple son resultados distintos.
func TestFalencia_07_Resuelta_SinDatosNoEsNoCumple(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	fallido := &lecturaFallida{Almacen: g.db}
	g.db = fallido // antes de crear la serie: todavía no hay hilos que lo usen
	ahora := time.Now()
	ventana := func(path string) *Regla {
		c := condicion(path, "", OperadorMenor, 40.0)
		c.VentanaT = time.Minute
		return &Regla{Condiciones: []Condicion{c}}
	}
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	crearSerieFalencia(t, g, "nodo2/humedad", tipos.Real)
	insertarEn(t, g, "nodo1/humedad", ahora.Add(-10*time.Minute), 30.0)
	insertarEn(t, g, "nodo2/humedad", ahora.Add(-10*time.Minute), 60.0)
	insertarEn(t, g, "nodo2/humedad", ahora, 60.0)
	evaluar := func(path string) resultadoGrupo { return g.motorReglas.evaluarGrupos(ventana(path), ahora)[""].disparo }

	assert.Equal(t, resultadoGrupo{}, evaluar("nodo1/humedad"), "recién creada: todavía no se sabe")
	ponerInicio(g, ahora.Add(-time.Hour))
	assert.Equal(t, resultadoGrupo{callado: true}, evaluar("nodo1/humedad"), "sin datos")
	assert.Equal(t, noCumple, evaluar("nodo2/humedad").veredicto)
	assert.Empty(t, g.motorReglas.evaluarGrupos(ventana("fantasma/humedad"), ahora), "sin series no hay grupo")

	fallido.fallar.Store(true)
	assert.Equal(t, resultadoGrupo{}, evaluar("nodo1/humedad"), "un error de lectura no es falta de datos")
}

// ============================================================================
// 8. VALOR EVALUADO EN LAS ACCIONES
// ============================================================================

// RESUELTA: la acción recibe el promedio que decidió (35), además del último
// dato (10).
func TestFalencia_08_Resuelta_LaAccionRecibeElValorEvaluado(t *testing.T) {
	g, reg := gestorConRegistro(t)
	cli := &clienteCaptura{}
	require.NoError(t, g.RegistrarEjecutor("mqtt", CrearEjecutorPublicar(cli)))
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", AgregacionPromedio, OperadorMenor, 40.0), "riego/valvula", "registrar", "mqtt")))

	base := time.Now()
	insertarEn(t, g, "nodo1/humedad", base, 60.0)                  // promedio 60: no cumple
	insertarEn(t, g, "nodo1/humedad", base.Add(time.Second), 10.0) // promedio 35 < 40

	esperado := []ValorEvaluado{{Patron: "nodo1/humedad", Agregacion: "promedio", Serie: "nodo1/humedad", Valor: 35.0}}
	llamada := reg.ultima(t)
	assert.Equal(t, esperado, llamada.valores["_evaluados"])
	assert.Equal(t, 10.0, llamada.valores["nodo1/humedad"], "el contexto sigue con el último dato")
	var payload PayloadActuador
	require.Len(t, cli.publicados, 1)
	require.NoError(t, json.Unmarshal(cli.publicados[0].datos, &payload))
	assert.Equal(t, esperado, payload.Evaluado)
	assert.Equal(t, map[string]any{"nodo1/humedad": 10.0}, payload.Contexto)
}

// ============================================================================
// 9. UN ERROR EN UNA ACCIÓN CANCELA LAS SIGUIENTES
// ============================================================================

// RESUELTA: si una acción falla, o no tiene ejecutor, las demás se ejecutan
// igual y se reintenta solo esa.
func TestFalencia_09_Resuelta_LasDemasAccionesSeEjecutan(t *testing.T) {
	g, reg := gestorConRegistro(t)
	require.NoError(t, g.RegistrarEjecutor("falla", func(Accion, *Regla, map[string]interface{}) error {
		return errors.New("actuador caído")
	}))
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	regla := reglaFalencia("riego", condicion("nodo1/humedad", "", OperadorMenor, 40.0),
		"riego/valvula", "falla", "inexistente", "registrar")
	require.NoError(t, g.AgregarRegla(regla))
	avisos := g.AdvertenciasRegla(regla)
	require.Len(t, avisos, 1)
	assert.Contains(t, avisos[0], "inexistente")

	insertarEn(t, g, "nodo1/humedad", time.Now(), 30.0)

	assert.Equal(t, 1, reg.cantidad())
	assert.Equal(t, int64(2), g.ObtenerEstadoMotorReglas().AccionesFallidas)
}

// ============================================================================
// 10. VARIABLES NO RESUELTAS → TEXTO VACÍO
// ============================================================================

// Esperado: una variable que no se puede resolver es un error (no se publica).
// RESUELTA: se rechaza al crear la regla; lo que depende de la serie se descarta
// al ejecutar (ver reglas_ordenes_test.go).
func TestFalencia_10_Resuelta_NivelInexistenteSeRechaza(t *testing.T) {
	g, _ := gestorConRegistro(t)
	err := g.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/{serie_3}/valvula"))
	require.ErrorContains(t, err, "'nodo1/humedad' tiene 2 niveles, de {serie_0} a {serie_1}")
	assert.Equal(t, 400, EstadoHTTPError(err))
}

// ============================================================================
// 11. EL TIMESTAMP DE EVALUACIÓN ES EL DE LA MEDICIÓN
// ============================================================================

// RESUELTA: se evalúa el presente. Un dato atrasado se guarda, pero no dispara.
func TestFalencia_11_Resuelta_DatoAtrasadoNoDispara(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	cond := condicion("nodo1/humedad", "", OperadorMenor, 40.0)
	cond.VentanaT = 5 * time.Minute
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego", cond, "riego/valvula")))

	ahora := time.Now()
	insertarEn(t, g, "nodo1/humedad", ahora, 60.0)
	require.NoError(t, g.Insertar("nodo1/humedad", ahora.Add(-2*time.Hour).UnixNano(), 30.0))
	esperarReglas(t, g)
	require.Equal(t, 0, reg.cantidad())

	// El reloj del dispositivo adelanta 5 s: cuenta como actual.
	require.NoError(t, g.Insertar("nodo1/humedad", ahora.Add(5*time.Second).UnixNano(), 30.0))
	esperarReglas(t, g)
	require.Equal(t, 1, reg.cantidad())
	assert.Equal(t, 30.0, reg.ultima(t).valores["nodo1/humedad"])
	assert.Equal(t, ahora.UnixNano(), reg.ultima(t).valores["_timestamp"].(time.Time).UnixNano())
}

// ============================================================================
// 12. CONTEO Y AGREGACIONES ENTRE SERIES; NO HAY MEDIANA
// ============================================================================

func insertarTresYUno(t *testing.T, g *GestorBorde, base time.Time) time.Time {
	t.Helper()
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	crearSerieFalencia(t, g, "nodo2/humedad", tipos.Real)
	for i := 0; i < 3; i++ {
		insertarEn(t, g, "nodo1/humedad", base.Add(time.Duration(i)*time.Second), 10.0)
	}
	fin := base.Add(3 * time.Second)
	insertarEn(t, g, "nodo2/humedad", fin, 70.0)
	return fin
}

// Esperado: un "conteo de series" explícito, independiente de los puntos.
func TestFalencia_12_ConteoCuentaPuntosEnModoAny(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	fin := insertarTresYUno(t, g, time.Now())

	cond := condicion("+/humedad", AgregacionConteo, OperadorMayorIgual, 3.0)
	assert.True(t, g.motorReglas.evaluarCondicion(&cond, fin), "hoy: nodo1 tiene 3 puntos → cumple")
}

// Esperado: conteo de series deliberado, no un efecto de aplicar count dos veces.
func TestFalencia_12_ConteoConAgregarSeriesCuentaSeries(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	fin := insertarTresYUno(t, g, time.Now())

	cond := condicion("+/humedad", AgregacionConteo, OperadorMayorIgual, 2.0)
	cond.AgregarSeries = true
	assert.True(t, g.motorReglas.evaluarCondicion(&cond, fin))

	cond.Valor = 3.0
	assert.False(t, g.motorReglas.evaluarCondicion(&cond, fin),
		"hoy: con AgregarSeries count aplicado a [3,1] vale 2 (series), no 4 (puntos)")
}

// Esperado: promedio ponderado por puntos (25) o, mejor, promedio de los
// últimos valores por nodo, definido de forma explícita.
func TestFalencia_12_PromedioConAgregarSeriesEsPromedioDePromedios(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	fin := insertarTresYUno(t, g, time.Now())

	cond := condicion("+/humedad", AgregacionPromedio, OperadorMenor, 30.0)
	cond.AgregarSeries = true
	assert.False(t, g.motorReglas.evaluarCondicion(&cond, fin), "hoy: (10+70)/2 = 40, no (3·10+70)/4 = 25")

	cond.Valor = 40.5
	assert.True(t, g.motorReglas.evaluarCondicion(&cond, fin))
}

// Esperado: existe la mediana como agregación.
func TestFalencia_12_NoExisteMediana(t *testing.T) {
	_, err := CalcularAgregacionSimple([]float64{1, 2, 3}, TipoAgregacion("mediana"))
	assert.Error(t, err)

	mr := crearMotorReglasTest()
	cond := condicion("nodo1/humedad", TipoAgregacion("mediana"), OperadorMenor, 40.0)
	assert.Error(t, mr.validarCondicion(&cond))
}

// ============================================================================
// 13. CONCURRENCIA: LA MISMA REGLA SE EVALÚA EN PARALELO
// ============================================================================

// Esperado: las evaluaciones de una misma regla/instancia se serializan.
// RESUELTA: un único evaluador; cinco inserciones concurrentes producen una
// sola ejecución de la acción.
func TestFalencia_13_MismaReglaEvaluadaEnParalelo(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	var enVuelo, maxEnVuelo, llamadas atomic.Int64
	require.NoError(t, g.RegistrarEjecutor("medir", func(Accion, *Regla, map[string]interface{}) error {
		n := enVuelo.Add(1)
		for {
			m := maxEnVuelo.Load()
			if n <= m || maxEnVuelo.CompareAndSwap(m, n) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		enVuelo.Add(-1)
		llamadas.Add(1)
		return nil
	}))

	paths := []string{"nodo1/humedad", "nodo2/humedad", "nodo3/humedad", "nodo4/humedad", "nodo5/humedad"}
	for _, p := range paths {
		crearSerieFalencia(t, g, p, tipos.Real)
	}
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("+/humedad", "", OperadorMenor, 40.0), "riego/valvula", "medir")))

	largada := make(chan struct{})
	var wg sync.WaitGroup
	ahora := time.Now()
	for _, p := range paths {
		wg.Add(1)
		go func(path string) {
			defer wg.Done()
			<-largada
			assert.NoError(t, g.Insertar(path, ahora.UnixNano(), 30.0))
		}(p)
	}
	close(largada)
	wg.Wait()
	esperarReglas(t, g)

	assert.Equal(t, int64(1), llamadas.Load(), "disparo único aun con evaluaciones concurrentes")
	assert.Equal(t, int64(1), maxEnVuelo.Load())
}

// RESUELTA: habilitado y ejecutores se leen con mr.mu. El test detecta la
// carrera solo con -race.
func TestFalencia_13_CarrerasDeDatos(t *testing.T) {
	g, _ := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula")))

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = g.HabilitarMotorReglas(i%2 == 0)
			_ = g.RegistrarEjecutor("otro", func(Accion, *Regla, map[string]interface{}) error { return nil })
		}
	}()
	go func() {
		defer wg.Done()
		base := time.Now()
		for i := 0; i < 200; i++ {
			_ = g.Insertar("nodo1/humedad", base.Add(time.Duration(i)*time.Millisecond).UnixNano(), 30.0)
		}
	}()
	wg.Wait()
}

// ============================================================================
// 14. EliminarSerie NO ACTUALIZA LAS REGLAS
// ============================================================================

// Esperado: política explícita (restringir/cascada/huérfana) y vínculo por
// SerieId, de modo que recrear el path no reviva la regla.
// RESUELTA: borrar la serie se permite y avisa. La regla sigue: es la misma
// situación que crear la regla antes que la serie, que también avisa.
func TestFalencia_14_Resuelta_EliminarSerieAvisa(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula")))
	base := time.Now()
	insertarEn(t, g, "nodo1/humedad", base, 30.0)
	require.Equal(t, 1, reg.cantidad())

	r, err := g.AplicarComando(tipos.ComandoEliminarSerie, tipos.ArgumentosComando{Path: "nodo1/humedad"})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"la regla 'riego' usa la serie 'nodo1/humedad'; esa condición no se cumplirá hasta que se vuelva a crear",
		"la regla 'riego' estaba disparada; no se envió ninguna orden: el actuador queda como estaba",
	}, r.Advertencias)
	esperarReglas(t, g)
	assert.Equal(t, 1, reg.cantidad(), "no se envía ninguna orden")

	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	insertarEn(t, g, "nodo1/humedad", base.Add(2*time.Second), 30.0)
	assert.Equal(t, 2, reg.cantidad(), "al volver a crear la serie, la regla funciona")
}

// ============================================================================
// FALENCIAS ADICIONALES
// ============================================================================

// 15. Resuelta (2026-11-29): una regla agregada sigue activa después de
// reiniciar el nodo (antes se guardaba con Activa=false).
func TestFalencia_15_ReglaAgregadaSigueActivaTrasReiniciar(t *testing.T) {
	dir := t.TempDir() + "/reinicio.db"

	g1, err := Crear(Opciones{NombreDB: dir, Direccion: "localhost"})
	require.NoError(t, err)
	crearSerieFalencia(t, g1, "nodo1/humedad", tipos.Real)
	require.NoError(t, g1.AgregarRegla(reglaFalencia("riego",
		condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula")))
	antes, err := g1.ObtenerRegla("riego")
	require.NoError(t, err)
	require.True(t, antes.Activa)
	g1.Cerrar()

	g2, err := Crear(Opciones{NombreDB: dir, Direccion: "localhost"})
	require.NoError(t, err)
	defer g2.Cerrar()
	despues, err := g2.ObtenerRegla("riego")
	require.NoError(t, err)

	assert.True(t, despues.Activa, "la regla debe seguir activa después de reiniciar")
}

// 16. RESUELTA: AgregarRegla con un ID existente devuelve error y no toca la
// regla anterior.
func TestFalencia_16_Resuelta_AgregarReglaConIDRepetidoDaError(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)
	primera := reglaFalencia("riego", condicion("nodo1/humedad", "", OperadorMenor, 40.0), "riego/valvula")
	segunda := reglaFalencia("riego", condicion("nodo1/humedad", "", OperadorMayor, 90.0), "alarma/valvula")
	segunda.Nombre = "otra regla"

	require.NoError(t, g.AgregarRegla(primera))
	base := time.Now()
	insertarEn(t, g, "nodo1/humedad", base, 30.0)
	require.Equal(t, 1, reg.cantidad())

	assert.ErrorIs(t, g.AgregarRegla(segunda), ErrReglaExistente)

	regla, err := g.ObtenerRegla("riego")
	require.NoError(t, err)
	assert.Equal(t, "riego", regla.Nombre)
	assert.Equal(t, OperadorMenor, regla.Condiciones[0].Operador)
	insertarEn(t, g, "nodo1/humedad", base.Add(time.Second), 30.0)
	assert.Equal(t, 1, reg.cantidad(), "el intento fallido no rearma la regla original")
}

// 17. RESUELTA: count sobre series Boolean/Text cuenta los puntos.
func TestFalencia_17_Resuelta_ConteoSobreBooleanoYTexto(t *testing.T) {
	g := crearGestorBordeParaTest(t)
	crearSerieFalencia(t, g, "nodo1/bomba", tipos.Boolean)
	crearSerieFalencia(t, g, "nodo1/evento", tipos.Text)
	base := time.Now().Truncate(time.Second)
	for i := 0; i < 3; i++ {
		insertarEn(t, g, "nodo1/bomba", base.Add(time.Duration(i)*time.Second), i%2 == 0)
	}
	insertarEn(t, g, "nodo1/evento", base, "arranque")
	fin := base.Add(2 * time.Second)

	for _, c := range []struct {
		path     string
		cantidad float64
	}{{"nodo1/bomba", 3}, {"nodo1/evento", 1}} {
		cond := condicion(c.path, AgregacionConteo, OperadorIgual, c.cantidad)
		require.NoError(t, g.motorReglas.validarCondicion(&cond))
		assert.True(t, g.motorReglas.evaluarCondicion(&cond, fin), c.path)
	}

	aggs := []tipos.TipoAgregacion{AgregacionPromedio, AgregacionConteo}
	total, err := g.ConsultarAgregacion("nodo1/bomba", base, fin, aggs)
	require.NoError(t, err)
	assert.True(t, math.IsNaN(total.Valores[0][0]), "el promedio de booleanos sigue sin existir")
	assert.Equal(t, 3.0, total.Valores[1][0])

	porIntervalo, err := g.ConsultarAgregacionTemporal("nodo1/bomba", base, base.Add(6*time.Second), aggs, 2*time.Second)
	require.NoError(t, err)
	assert.Equal(t, 2.0, porIntervalo.Valores[1][0][0])
	assert.Equal(t, 1.0, porIntervalo.Valores[1][1][0])
	assert.True(t, math.IsNaN(porIntervalo.Valores[1][2][0]), "un intervalo sin datos sigue siendo NaN")
}

// capturarLog redirige el log del test a un buffer.
func capturarLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var salida bytes.Buffer
	log.SetOutput(&salida)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &salida
}

// 18. RESUELTA: la incompatibilidad de tipos se rechaza al crear la regla.
func TestFalencia_18_Resuelta_TipoIncompatibleSeRechaza(t *testing.T) {
	g, _ := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/bomba", tipos.Boolean)
	crearSerieFalencia(t, g, "nodo1/evento", tipos.Text)
	crearSerieFalencia(t, g, "nodo1/pulsos", tipos.Integer)
	crearSerieFalencia(t, g, "nodo1/temp", tipos.Real)

	casos := []struct {
		nombre string
		cond   Condicion
		error  string // "" = válida
	}{
		{"bool con número", condicion("nodo1/bomba", "", OperadorIgual, 40.0), "nodo1/bomba"},
		{"bool con número y last", condicion("nodo1/bomba", "last", OperadorIgual, 40.0), "nodo1/bomba"},
		{"texto con bool", condicion("nodo1/evento", "", OperadorIgual, true), "nodo1/evento"},
		{"real con texto", condicion("nodo1/temp", "", OperadorIgual, "40"), "nodo1/temp"},
		{"patrón con alguna incompatible", condicion("nodo1/+", "", OperadorIgual, 40.0), "nodo1/bomba"},
		{"variable con alguna incompatible", condicion("nodo1/{serie_x}", "", OperadorIgual, 40.0), "nodo1/bomba"},
		{"agregación con texto", condicion("nodo1/temp", AgregacionPromedio, OperadorIgual, "40"), "da un número"},
		{"conteo con bool", condicion("nodo1/bomba", AgregacionConteo, OperadorIgual, true), "da un número"},
		{"bool con bool", condicion("nodo1/bomba", "", OperadorIgual, true), ""},
		{"texto con texto", condicion("nodo1/evento", "", OperadorIgual, "x"), ""},
		{"entero con real", condicion("nodo1/pulsos", "", OperadorMayor, 1.5), ""},
		{"real con entero", condicion("nodo1/temp", "", OperadorMayor, int64(1)), ""},
		{"conteo de varios tipos", condicion("nodo1/+", AgregacionConteo, OperadorMayor, 1.0), ""},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			err := g.motorReglas.validarCondicion(&c.cond)
			if c.error == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, c.error)
			}
		})
	}
}

// 18. Una serie incompatible que aparece después se acepta, con un solo aviso:
// no se loguea en cada inserción y las demás series se siguen evaluando.
func TestFalencia_18_Resuelta_SerieIncompatiblePosteriorAvisaUnaVez(t *testing.T) {
	g, reg := gestorConRegistro(t)
	crearSerieFalencia(t, g, "nodo1/valor", tipos.Real)
	require.NoError(t, g.AgregarRegla(reglaFalencia("riego",
		condicion("+/valor", "", OperadorMenor, 40.0), "riego/valvula")))

	salida := capturarLog(t)
	crearSerieFalencia(t, g, "nodo0/valor", tipos.Boolean)
	crearSerieFalencia(t, g, "nodo0/valor", tipos.Boolean) // ya existe: no avisa de nuevo
	base := time.Now()
	for i := 0; i < 3; i++ {
		insertarEn(t, g, "nodo0/valor", base.Add(time.Duration(i)*time.Second), true)
	}
	assert.Equal(t, 0, reg.cantidad())
	insertarEn(t, g, "nodo1/valor", base.Add(5*time.Second), 30.0)

	assert.Equal(t, 1, reg.cantidad(), "la serie compatible sigue disparando la regla")
	assert.Equal(t, 1, strings.Count(salida.String(), "nodo0/valor"), salida.String())
	assert.NotContains(t, salida.String(), "No se puede comparar")
}

// 19 y 26. RESUELTAS: los comodines son los de MQTT (+ un nivel, # varios
// niveles al final e incluye al padre); '*', '?' y '[' no son comodines, y un
// patrón con '*' se rechaza con un error claro en consultas y reglas.
func TestComodines_SemanticaMQTT(t *testing.T) {
	assert.True(t, tipos.CoincidePath("nodo", "nodo/#"), "# incluye al padre, como en MQTT")
	assert.False(t, tipos.CoincidePath("nodo", "nodo/+"), "+ exige exactamente un nivel")
	assert.False(t, tipos.CoincidePath("lote/nodo1/humedad", "+/humedad"), "+ cubre un solo nivel")
	assert.True(t, tipos.CoincidePath("lote/nodo1/humedad", "lote/#"))

	g := crearGestorBordeParaTest(t)
	crearSerieFalencia(t, g, "nodo1/humedad", tipos.Real)

	series, err := g.ListarSeriesPorPath("nodo?/humedad")
	require.NoError(t, err)
	assert.Empty(t, series, "'?' es un carácter literal")

	_, err = g.ListarSeriesPorPath("*/humedad")
	assert.ErrorIs(t, err, tipos.ErrComodinNoSoportado)
	_, err = g.resolverSeries("*/humedad")
	assert.ErrorIs(t, err, tipos.ErrComodinNoSoportado)

	series, err = g.ListarSeriesPorPath("+/humedad")
	require.NoError(t, err)
	assert.Len(t, series, 1)

	err = g.AgregarRegla(reglaFalencia("con_asterisco",
		condicion("*/humedad", "", OperadorMenor, 40.0), "riego/valvula"))
	assert.ErrorContains(t, err, "'*' no está soportado", "una regla nueva con '*' se rechaza")
}

// 24. RESUELTA: una regla con un path exacto inexistente se acepta con un aviso
// y empieza a funcionar cuando aparece la serie.
func TestFalencia_24_Resuelta_ReglaSobrePathInexistenteAvisa(t *testing.T) {
	g, reg := gestorConRegistro(t)
	salida := capturarLog(t)
	regla := reglaFalencia("fantasma",
		condicion("fantasma/humedad", AgregacionPromedio, OperadorMenor, 40.0), "riego/valvula")
	require.NoError(t, g.AgregarRegla(regla))

	avisos := g.AdvertenciasRegla(regla)
	require.Len(t, avisos, 1)
	assert.Contains(t, avisos[0], "fantasma/humedad")
	assert.Contains(t, salida.String(), avisos[0])

	crearSerieFalencia(t, g, "fantasma/humedad", tipos.Real)
	assert.Empty(t, g.AdvertenciasRegla(regla))
	insertarEn(t, g, "fantasma/humedad", time.Now(), 30.0)
	assert.Equal(t, 1, reg.cantidad())

	assert.Empty(t, g.AdvertenciasRegla(reglaFalencia("patron",
		condicion("zona9/+/humedad", "", OperadorMenor, 40.0), "x")), "un patrón sin series no es un error de tipeo evidente")
}
